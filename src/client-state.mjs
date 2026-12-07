import { randomInt } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { renderAgentInbox } from './agent-inbox.mjs';
import { PackageBuilder, messagePayload, messageRef, validateMessageHeader } from './package-builder.mjs';
import { Catalog, packageRef } from './packages.mjs';
import { Problem, SOCKET_OPEN, array, conflict, errorBody, id, invalid, object, parseRecord, text } from './shared.mjs';
import { hostConnector } from './transport.mjs';

const protocolVersion = '0.1';
const waveProgress = 'wave-message-progress';
const registrationTimeoutMs = 5000;
const defaultHandshakeTimeoutMs = 10_000;
const defaultTermChangeTimeoutMs = 60_000;
const maxTimerDelayMs = 2_147_483_647;
const usable = session => session.state === 'open' || session.state === 'closing';
const notFound = (kind, value) => new Problem(404, kind + '_not_found', 'Unknown ' + kind + ': ' + value);

function checkProtocolVersion(version) {
  if (version !== protocolVersion) {
    throw conflict('Expected ACP protocol version ' + protocolVersion, 'unsupported_protocol_version');
  }
}

function handshakeFailure(error) {
  const code = ['unsupported_protocol_version', 'host_unavailable'].includes(error.code) ? error.code : 'desired_args_unsatisfiable';
  return { ...errorBody(error), code };
}

function inboxLimit(value, option) {
  if (value === undefined || value === '') return undefined;
  const limit = Number(value);
  if (!/^\d+$/.test(String(value)) || !Number.isSafeInteger(limit) || limit < 1) {
    throw invalid(`${option} must be a positive integer`);
  }
  return limit;
}

function deadlineOption(value, option, defaultMs) {
  if (value === undefined || value === '') return defaultMs;
  const limit = Number(value);
  if (!/^\d+$/.test(String(value)) || limit < 1 || limit > maxTimerDelayMs) {
    throw invalid('--' + option + ' must be a positive millisecond value up to ' + maxTimerDelayMs);
  }
  return limit;
}

function* pendingMessages(session) {
  for (const record of session.messages.values()) {
    if (record.incoming && !record.delivered) yield record.message;
  }
}

export class Endpoint {
  catalog = new Catalog();
  sessions = new Map();
  rejectedOpens = new Map();
  events = [];
  epoch = id();
  lookups = new Map();
  ready = false;

  constructor(settings) {
    this.settings = settings;
    this.handshakeTimeoutMs = deadlineOption(settings['handshake-timeout-ms'], 'handshake-timeout-ms', defaultHandshakeTimeoutMs);
    this.termChangeTimeoutMs = deadlineOption(settings['term-change-timeout-ms'], 'term-change-timeout-ms', defaultTermChangeTimeoutMs);
    this.inboxLimits = {
      maxCombinationCount: inboxLimit(settings['max-combination-count'], 'MaxCombinationCount'),
      maxChar: inboxLimit(settings['max-char'], 'MaxChar'),
    };
    this.token = {
      agent_id: text(settings.agent, 'agent'),
      display_name: settings.name || settings.agent,
      features: [...new Set([...settings.features.split(',').filter(Boolean), waveProgress])],
    };
    this.packageBuilder = new PackageBuilder(this.token.agent_id);
  }

  async connect() {
    const dial = await hostConnector(this.settings);
    await this.catalog.load(this.settings.packages);
    await new Promise((resolve, reject) => {
      const ws = this.socket = dial();
      const timeout = setTimeout(() => {
        fail(new Problem(504, 'registration_timeout', 'Knot did not confirm Endpoint registration'));
      }, registrationTimeoutMs);
      const fail = error => {
        clearTimeout(timeout);
        reject(error);
        ws.close();
      };
      ws.addEventListener('open', () => {
        const wake_group = this.settings['wake-group'] || undefined;
        ws.send(JSON.stringify({ type: 'register', ...this.token, wake_group }));
      });
      ws.addEventListener('error', event => {
        if (!this.ready) fail(new Error(event.message || 'Unable to connect to Knot'));
      });
      ws.addEventListener('close', () => {
        clearTimeout(timeout);
        reject(new Error('Knot connection closed before registration'));
        this.ready = false;
        for (const lookup of this.lookups.values()) lookup.reject(new Problem(503, 'host_unavailable', 'Host disconnected'));
        for (const session of this.sessions.values()) this.interrupt(session, 'host_disconnected');
      });
      ws.addEventListener('message', ({ data }) => {
        try {
          const record = parseRecord(data);
          if (record.type === 'registered') {
            if (record.agent_id !== this.token.agent_id) {
              if (!this.ready) fail(invalid('Knot registration returned a different agent_id'));
              return;
            }
            clearTimeout(timeout);
            this.ready = true;
            resolve();
          } else if (record.type === 'host_error' && !this.ready) {
            fail(new Error(`${record.error.code}: ${record.error.message}`));
          } else this.receive(record);
        } catch (error) {
          console.error('ACP receive:', error.message);
        }
      });
    });
  }

  event(type, fields) {
    this.events.push({ event_id: this.epoch + ':' + (this.events.length + 1), type, ...fields });
  }

  readEvents(cursor) {
    const bits = cursor === null ? [this.epoch, '0'] : cursor.split(':');
    const offset = Number(bits[1]);
    if (bits.length !== 2 || bits[0] !== this.epoch || !/^\d+$/.test(bits[1]) || offset > this.events.length) {
      throw conflict('Cursor is not valid for this Client instance', 'cursor_invalid');
    }
    return { events: structuredClone(this.events.slice(offset)), next_cursor: this.epoch + ':' + this.events.length };
  }

  write(record) {
    if (!this.ready || this.socket.readyState !== SOCKET_OPEN) {
      throw new Problem(503, 'host_unavailable', 'Host disconnected');
    }
    this.socket.send(JSON.stringify(record));
  }

  route(session, type, fields = {}) {
    this.write({ type: 'route', to: session.peer_id, record: { type, session_id: session.session_id, ...fields } });
  }

  notifyDeadline(session, type, fields) {
    try {
      this.route(session, type, fields);
    } catch (error) {
      if (error.code !== 'host_unavailable') console.error('ACP deadline notification:', error.message);
    }
  }

  async find(agentId) {
    const reply = await this.queryHost('find_agent', agentId);
    if (!reply) throw notFound('agent', agentId);
    return reply;
  }

  wake(agentId, group) {
    const wake_group = group === undefined ? undefined : text(group, 'wake_group');
    return this.queryHost('wake_agent', agentId, { wake_group });
  }

  async queryHost(type, agentId, fields = {}) {
    text(agentId, 'agent_id');
    const query_id = id();
    let alarm;
    try {
      return await new Promise((resolve, reject) => {
        this.lookups.set(query_id, { resolve, reject });
        alarm = setTimeout(() => reject(new Problem(504, 'host_no_response', 'Host lookup did not return')), 5000);
        this.write({ type, query_id, agent_id: agentId, ...fields });
      });
    } finally {
      clearTimeout(alarm);
      this.lookups.delete(query_id);
    }
  }

  receive(record) {
    if (record.type === 'agent_found') return this.lookups.get(record.query_id)?.resolve(record.agent);
    if (record.type === 'wake_result') {
      return this.lookups.get(record.query_id)?.resolve({ agent_id: record.agent_id, state: record.state });
    }
    if (record.type === 'host_error' && record.query_id) {
      const error = object(record.error, 'error');
      return this.lookups.get(record.query_id)?.reject(new Problem(400, error.code, error.message, error.details));
    }
    if (record.type === 'presence' && !record.online) {
      for (const session of this.sessions.values()) {
        if (session.peer_id === record.agent_id) this.interrupt(session, 'peer_offline');
      }
    } else if (record.type === 'route_error') {
      const session = this.sessions.get(record.session_id);
      if (!session || session.peer_id !== record.to || (record.attempt_id && record.attempt_id !== session.handshakeId)) return;
      this.event('route_failed', {
        session_id: session.session_id, record_type: record.record_type, attempt_id: record.attempt_id,
        import_id: record.import_id, message_id: record.message_id, wave_id: record.wave_id, error: record.error,
      });
      if (record.record_type === 'delivery_ack') {
        const message = session.messages.get(record.message_id);
        if (message?.incoming) message.ackSent = false;
      } else this.interrupt(session, record.error.code);
    } else if (record.type === 'route') this.receivePeer(record.from, object(record.record, 'record'));
  }

  makeSession(session_id, peer_id, context, state, attempt_id) {
    return { session_id, peer_id, context, state, attempt_id,
      contexts: new Map([[context.context_id, context]]), messages: new Map(),
      peerContexts: new Set([context.context_id]), sentRequests: new Map(),
      receivedImportIds: new Set(), pending: null, wave: null, endedWaves: new Set(),
      nextMessageSerial: state === 'opening' ? 1n : 2n,
      lastSentMessageId: null, lastReceivedMessageId: null };
  }

  checkToken(token, peerId, required) {
    if (token?.agent_id !== peerId) throw invalid('authtok identity does not match connection');
    const displayName = text(token.display_name, 'authtok.display_name');
    const features = array(token.features, 'authtok.features').map(feature => text(feature, 'authtok feature'));
    const missing = required.filter(feature => !features.includes(feature));
    if (missing.length) throw conflict('Missing required features: ' + missing.join(', '), 'desired_args_unsatisfiable');
    return { agent_id: peerId, display_name: displayName, features };
  }

  open(body) {
    const peer = text(body.peer_id, 'peer_id');
    if (peer === this.token.agent_id) throw invalid('Peer must differ from sender');
    const attempt_id = id();
    const refs = array(body.term_imports ?? [], 'term_imports').map(packageRef);
    const required_features = array(body.required_features ?? [], 'required_features').map(v => text(v, 'feature'));
    let context;
    try {
      context = this.catalog.resolve(refs);
    } catch (error) {
      this.event('session_open_failed', { attempt_id, error: handshakeFailure(error) });
      return { attempt_id, state: 'pending' };
    }
    const session = this.makeSession(id(), peer, context, 'opening', attempt_id);
    session.handshakeId = attempt_id;
    session.required_features = required_features;
    this.route(session, 'session_open', {
      protocol_version: protocolVersion, attempt_id, authtok: this.token, term_imports: refs,
      required_features, context_id: context.context_id,
    });
    this.trackHandshake(session);
    return { attempt_id, state: 'pending' };
  }

  receiveOpen(from, record) {
    const session_id = text(record.session_id, 'session_id');
    const attempt_id = text(record.attempt_id, 'attempt_id');
    const target = { session_id, peer_id: from };
    const key = JSON.stringify([from, session_id, attempt_id]);
    const previous = this.rejectedOpens.get(key);
    if (previous) return this.route(target, 'session_reject', { attempt_id, error: previous });
    const existing = this.sessions.get(session_id);
    if (existing) {
      if (existing.peer_id !== from || existing.handshakeId !== attempt_id) return;
      if (existing.timedOutRejection) return this.route(existing, 'session_reject', existing.timedOutRejection);
      if (existing.state === 'accepting') {
        return this.route(existing, 'session_accept', {
          attempt_id, protocol_version: protocolVersion, authtok: this.token, context_id: existing.context.context_id,
        });
      }
      return;
    }
    let session;
    try {
      checkProtocolVersion(record.protocol_version);
      const peerToken = this.checkToken(record.authtok, from, []);
      const required = array(record.required_features, 'required_features');
      const missing = required.filter(feature => !this.token.features.includes(feature));
      if (missing.length) throw conflict('Missing required features: ' + missing.join(', '));
      const context = this.catalog.resolve(array(record.term_imports, 'term_imports').map(packageRef));
      if (context.context_id !== record.context_id) throw conflict('Context digest mismatch');
      session = this.makeSession(session_id, from, context, 'accepting');
      session.handshakeId = attempt_id;
      session.peerToken = peerToken;
    } catch (error) {
      const failure = handshakeFailure(error);
      this.rejectedOpens.set(key, failure);
      return this.route(target, 'session_reject', { attempt_id, error: failure });
    }
    this.route(session, 'session_accept', {
      attempt_id, protocol_version: protocolVersion, authtok: this.token, context_id: session.context.context_id,
    });
    this.trackHandshake(session);
  }

  trackHandshake(session) {
    this.sessions.set(session.session_id, session);
    session.handshakeTimer = setTimeout(() => {
      const error = { code: 'handshake_timeout', message: 'Session handshake timed out' };
      const rejection = { attempt_id: session.handshakeId, error };
      if (session.state === 'accepting') {
        rejection.phase = 'confirm';
        session.timedOutRejection = rejection;
      }
      this.failHandshake(session, error);
      this.notifyDeadline(session, 'session_reject', rejection);
    }, this.handshakeTimeoutMs).unref();
  }

  failHandshake(session, error) {
    clearTimeout(session.handshakeTimer);
    delete session.handshakeTimer;
    session.state = 'failed';
    if (session.attempt_id) this.event('session_open_failed', { attempt_id: session.attempt_id, error });
  }

  established(session) {
    clearTimeout(session.handshakeTimer);
    delete session.handshakeTimer;
    session.state = 'open';
    this.event('session_established', {
      session_id: session.session_id, peer_id: session.peer_id, peer_authtok: session.peerToken, attempt_id: session.attempt_id,
    });
  }

  interrupt(session, reason) {
    if (session.state === 'opening' || session.state === 'accepting') {
      this.failHandshake(session, { code: reason, message: 'Session could not be established' });
    } else if (usable(session)) this.finishClose(session, 'session_interrupted', reason);
  }

  finishClose(session, type, reason) {
    if (session.pending) this.endPending(session, 'session_ended');
    if (session.retry) clearTimeout(session.retry);
    session.state = type === 'session_closed' ? 'closed' : 'interrupted';
    this.event(type, { session_id: session.session_id, reason });
  }

  receivePeer(from, record) {
    if (record.type === 'session_open') return this.receiveOpen(from, record);
    const session = this.sessions.get(record.session_id ?? record.header?.session_id);
    if (!session || session.peer_id !== from) return;
    if (['session_accept', 'session_confirm', 'session_reject'].includes(record.type) &&
        record.attempt_id !== undefined && record.attempt_id !== session.handshakeId) return;
    if (record.type === 'session_accept' && session.state === 'opening') {
      try {
        checkProtocolVersion(record.protocol_version);
        session.peerToken = this.checkToken(record.authtok, from, session.required_features);
        if (record.context_id !== session.context.context_id) throw conflict('Context digest mismatch');
        this.route(session, 'session_confirm', { attempt_id: session.handshakeId, context_id: record.context_id });
        this.established(session);
      } catch (error) {
        const failure = handshakeFailure(error);
        this.failHandshake(session, failure);
        if (error.code !== 'host_unavailable') this.route(session, 'session_reject', { attempt_id: session.handshakeId, error: failure });
      }
    } else if (record.type === 'session_confirm' && session.state === 'accepting') {
      if (record.context_id === session.context.context_id) this.established(session);
      else {
        const error = { code: 'context_mismatch', message: 'Context digest mismatch in session confirmation' };
        this.failHandshake(session, error);
        this.route(session, 'session_reject', {
          attempt_id: session.handshakeId, phase: 'confirm', error,
        });
      }
    } else if (record.type === 'session_reject') {
      const error = object(record.error, 'error');
      text(error.code, 'error.code');
      text(error.message, 'error.message');
      if (['opening', 'accepting'].includes(session.state)) {
        this.failHandshake(session, error);
      } else if (usable(session) && session.attempt_id && record.phase === 'confirm' && record.attempt_id === session.handshakeId) {
        this.interrupt(session, error.code);
      }
    } else if (record.type === 'delivery_ack') this.receiveDelivery(session, record);
    else if (usable(session)) {
      switch (record.type) {
        case 'message': this.receiveMessage(session, record); break;
        case 'term_include':
        case 'term_exclude': this.receiveImport(session, record); break;
        case 'term_ack': this.receiveImportAck(session, record); break;
        case 'term_commit': this.receiveImportCommit(session, record); break;
        case 'term_end': this.receiveImportFailure(session, record); break;
        case 'wave': this.receiveWave(session, record); break;
        case 'wave_return': this.receiveWaveReturn(session, record); break;
        case 'wave_confirm': this.receiveWaveConfirm(session, record); break;
        case 'wave_end': this.receiveWaveEnd(session, record); break;
      }
    }
  }

  session(sessionId) {
    const session = this.sessions.get(sessionId);
    if (!session) throw notFound('session', sessionId);
    return session;
  }

  live(sessionId) {
    const session = this.session(sessionId);
    if (!usable(session)) throw conflict('Session is not open');
    return session;
  }

  sendable(sessionId) {
    const session = this.live(sessionId);
    if (session.pending?.initiated && session.pending.type === 'term_include') {
      throw conflict('TermInclude confirmation is pending', 'import_pending');
    }
    if (session.wave?.peer === false) throw conflict('Waiting for the peer to respond to the close wave');
    if (session.wave?.responded) throw conflict('Reciprocal close is completing');
    return session;
  }

  sendMessage(sessionId, body, requestKey) {
    if (requestKey !== undefined) {
      const previous = this.session(sessionId).sentRequests.get(requestKey);
      if (previous) {
        if (!isDeepStrictEqual(previous.body, body)) {
          throw conflict('Idempotency key was used with a different message request', 'idempotency_conflict');
        }
        return { ...previous.result };
      }
    }
    const session = this.sendable(sessionId);
    const draft = structuredClone(body);
    let serial = session.nextMessageSerial;
    while (session.messages.has(serial.toString())) serial += 2n;
    const message_id = serial.toString();
    const { message, require_delivery_ack } = this.packageBuilder.buildMessage(session, draft, message_id);
    const entry = { message, context: session.context, incoming: false, require_delivery_ack };
    this.transmitMessage(session, entry);
    session.messages.set(message_id, entry);
    session.nextMessageSerial = serial + 2n;
    session.lastSentMessageId = message_id;
    const result = { session_id: sessionId, message_id, state: 'sent' };
    if (requestKey !== undefined) session.sentRequests.set(requestKey, { body: draft, result: { ...result } });
    this.breakWave(session);
    return result;
  }

  retryMessage(sessionId, messageId) {
    const session = this.sendable(sessionId);
    if (session.wave) throw conflict('A close wave is pending');
    const entry = session.messages.get(messageId);
    if (!entry || entry.incoming) throw notFound('outgoing_message', messageId);
    this.transmitMessage(session, entry);
    return { session_id: sessionId, message_id: messageId, state: 'sent' };
  }

  transmitMessage(session, entry) {
    this.route(session, 'message', {
      ...structuredClone(entry.message), context_id: entry.context.context_id, require_delivery_ack: entry.require_delivery_ack,
    });
  }

  receiveMessage(session, record) {
    const header = object(record.header, 'header');
    if (header.session_id !== session.session_id || header.sender !== session.peer_id ||
        header.recipient !== this.token.agent_id) return;
    const messageId = text(header.message_id, 'message_id');
    validateMessageHeader(header);
    const payload = messagePayload(record.payload);
    const contextId = text(record.context_id, 'context_id');
    if (record.require_delivery_ack !== undefined && typeof record.require_delivery_ack !== 'boolean') {
      throw invalid('require_delivery_ack must be boolean');
    }
    const requiresAck = record.require_delivery_ack === true;
    const previous = session.messages.get(messageId);
    if (previous) {
      if (!previous.incoming || previous.context.context_id !== contextId ||
          previous.require_delivery_ack !== requiresAck || !isDeepStrictEqual(previous.message, { header, payload })) {
        this.event('message_conflict', { session_id: session.session_id, message_id: messageId });
      } else if (previous.delivered && previous.require_delivery_ack) {
        this.sendDeliveryAck(session, previous);
      }
      return;
    }
    const context = session.contexts.get(contextId);
    if (!context) throw conflict('Unknown context for received message');
    if (!session.peerContexts.has(contextId)) throw conflict('Peer has already switched from this context', 'context_mismatch');
    if (contextId === session.context.context_id) session.peerContexts = new Set([contextId]);
    session.messages.set(messageId, {
      message: structuredClone({ header, payload }),
      context, incoming: true, require_delivery_ack: requiresAck, delivered: false, ackSent: false,
    });
    session.lastReceivedMessageId = messageId;
    const interruptedWave = session.wave;
    this.breakWave(session);
    if (interruptedWave?.peer === false &&
        !(this.token.features.includes(waveProgress) && session.peerToken.features.includes(waveProgress))) {
      this.route(session, 'wave_end', { wave_id: interruptedWave.wave_id, reason: 'ordinary_message' });
    }
  }

  *#inboxGroups(sessionId, excludedSessions = []) {
    const sessions = sessionId ? [this.session(sessionId)] : this.sessions.values();
    const excluded = new Set(excludedSessions);
    for (const session of sessions) {
      if (!excluded.has(session.session_id)) {
        yield { session_id: session.session_id, messages: pendingMessages(session) };
      }
    }
  }

  inbox(sessionId) {
    const groups = [];
    for (const { session_id, messages } of this.#inboxGroups(sessionId)) {
      const pending = Array.from(messages, message => structuredClone(message));
      if (pending.length) groups.push({ session_id, messages: pending });
    }
    return { groups };
  }

  agentInbox(sessionId, limitPerSession, excludedSessions) {
    return renderAgentInbox(this.#inboxGroups(sessionId, excludedSessions), limitPerSession, this.inboxLimits);
  }

  reportDelivery(refs) {
    const entries = array(refs, 'messages').map(messageRef).map(ref => {
      const session = this.session(ref.session_id);
      const record = session.messages.get(ref.message_id);
      if (!record?.incoming) throw notFound('message', ref.message_id);
      return { ref, session, record };
    });
    const delivered = new Map();
    for (const { ref, record } of entries) {
      record.delivered = true;
      delivered.set(JSON.stringify(ref), ref);
    }
    for (const { session, record } of entries) {
      if (this.ready && record.require_delivery_ack && !record.ackSent) this.sendDeliveryAck(session, record);
    }
    return { delivered: [...delivered.values()] };
  }

  sendDeliveryAck(session, record) {
    this.route(session, 'delivery_ack', { message_id: record.message.header.message_id });
    record.ackSent = true;
  }

  receiveDelivery(session, record) {
    const message = session.messages.get(record.message_id);
    if (!message || message.incoming || !message.require_delivery_ack || message.delivered) return;
    message.delivered = true;
    this.event('message_delivered', { session_id: session.session_id, message_id: record.message_id });
  }

  readMessage(sessionId, messageId) {
    text(messageId, 'message_id');
    const message = this.session(sessionId).messages.get(messageId);
    if (!message) throw notFound('message', messageId);
    return { ...structuredClone(message.message), context_id: message.context.context_id };
  }

  contextSnapshot(sessionId, messageId) {
    const session = this.session(sessionId);
    const context = messageId === null ? session.context : session.messages.get(messageId)?.context;
    if (!context) throw notFound('message', messageId);
    return context;
  }

  context(sessionId, messageId, termId) {
    const context = this.contextSnapshot(sessionId, messageId);
    return structuredClone({ session_id: sessionId, context_id: context.context_id, term_imports: context.term_imports,
      terms: termId === null ? context.terms : context.terms.filter(term => term.id === termId), missing_packages: [] });
  }

  contextBundle(sessionId, messageId) {
    const { context_id, term_imports, artifacts } = this.contextSnapshot(sessionId, messageId);
    const bundle = structuredClone({ context_id, term_imports, artifacts });
    if (messageId !== null) bundle.message = this.readMessage(sessionId, messageId);
    return bundle;
  }

  startImport(sessionId, ref, location) {
    return this.startTermChange(sessionId, 'term_include', ref, location);
  }

  startExclude(sessionId, ref) {
    return this.startTermChange(sessionId, 'term_exclude', ref);
  }

  startTermChange(sessionId, type, ref, location) {
    const session = this.live(sessionId);
    if (session.pending || session.wave) throw conflict('Another operation is pending');
    const context = this.catalog.resolve(termRoots(session.context, type, ref));
    const import_id = id();
    const proposal = {
      import_id, package_ref: ref, base_context: session.context.context_id, context_id: context.context_id,
    };
    if (type === 'term_include') {
      proposal.artifacts = location ? [] : this.catalog.resolve([ref]).artifacts;
      proposal.location = location;
    }
    this.route(session, type, proposal);
    this.trackTermChange(session, { import_id, type, ref, context, initiated: true, location });
    return { session_id: sessionId, import_id, state: 'pending' };
  }

  trackTermChange(session, pending) {
    session.pending = pending;
    pending.timer = setTimeout(() => {
      const reason = 'term_change_timeout';
      this.endPending(session, reason);
      this.notifyDeadline(session, 'term_end', { import_id: pending.import_id, reason });
    }, this.termChangeTimeoutMs).unref();
  }

  receiveImport(session, record) {
    const import_id = text(record.import_id, 'import_id');
    if (session.receivedImportIds.has(import_id)) return;
    session.receivedImportIds.add(import_id);
    if (session.pending?.initiated && !session.pending.deferredAck && record.base_context === session.context.context_id) {
      const pending = session.pending;
      this.route(session, 'term_end', { import_id: pending.import_id, reason: 'collision' });
      this.endPending(session, 'collision');
      this.backoff(session, pending);
      return;
    }
    if (session.pending || session.wave || record.base_context !== session.context.context_id) {
      return this.route(session, 'term_end', { import_id, reason: 'state_conflict' });
    }
    try {
      const ref = packageRef(record.package_ref);
      let location;
      if (record.type === 'term_include') {
        location = record.location === undefined ? undefined : text(record.location, 'location');
        for (const artifact of array(record.artifacts ?? [], 'artifacts')) {
          const release = packageRef(artifact.package_ref);
          const bytes = Buffer.from(text(artifact.bytes, 'artifact bytes'), 'base64');
          this.catalog.add(bytes, release);
        }
      }
      this.trackTermChange(session, {
        import_id, type: record.type, ref, expected_context: record.context_id, location, initiated: false,
      });
    } catch (error) {
      this.route(session, 'term_end', { import_id, reason: error.code || 'package_unavailable' });
      this.event('term_import_ended', { session_id: session.session_id, import_id, reason: error.code || 'package_unavailable' });
      return;
    }
    this.resolveIncomingImport(session);
  }

  resolveIncomingImport(session) {
    const pending = session.pending;
    if (!pending || pending.initiated || pending.context) return;
    try {
      const context = this.catalog.resolve(termRoots(session.context, pending.type, pending.ref));
      if (context.context_id !== pending.expected_context) throw conflict('Context digest mismatch', 'context_mismatch');
      this.route(session, 'term_ack', { import_id: pending.import_id, context_id: context.context_id });
      clearTimeout(pending.timer);
      delete pending.timer;
      pending.context = context;
    } catch (error) {
      if (error.code === 'missing_packages') {
        const signature = JSON.stringify(error.details);
        if (pending.missing === signature) return;
        pending.missing = signature;
        this.event('term_package_needed', { session_id: session.session_id, import_id: pending.import_id,
          location: pending.location, missing_packages: error.details });
        return;
      }
      this.route(session, 'term_end', { import_id: pending.import_id, reason: error.code || 'package_unavailable' });
      this.endPending(session, error.code || 'package_unavailable');
    }
  }

  installPackage(body) {
    const ref = packageRef(body.package_ref);
    const bytes = Buffer.from(text(body.bytes, 'bytes'), 'base64');
    const release = this.catalog.add(bytes, ref, body.filename);
    for (const session of this.sessions.values()) {
      if (usable(session)) this.resolveIncomingImport(session);
    }
    return { package_ref: release.ref };
  }

  receiveImportAck(session, record) {
    const pending = session.pending;
    if (!pending?.initiated || pending.import_id !== record.import_id) return;
    if (session.wave?.responded) {
      if (pending.context.context_id === record.context_id) {
        pending.deferredAck ??= record;
        clearTimeout(pending.timer);
        delete pending.timer;
      }
      return;
    }
    if (pending.context.context_id !== record.context_id) {
      this.route(session, 'term_end', { import_id: pending.import_id, reason: 'context_mismatch' });
      return this.endPending(session, 'context_mismatch');
    }
    this.route(session, 'term_commit', { import_id: pending.import_id, context_id: record.context_id });
    this.applyImport(session, pending);
  }

  receiveImportCommit(session, record) {
    const pending = session.pending;
    if (!pending || pending.initiated || pending.import_id !== record.import_id) return;
    if (!pending.context || pending.context.context_id !== record.context_id) {
      this.event('term_record_rejected', {
        session_id: session.session_id, import_id: pending.import_id, record_type: 'term_commit',
        reason: pending.context ? 'context_mismatch' : 'not_prepared',
      });
      return;
    }
    this.applyImport(session, pending);
  }

  applyImport(session, pending) {
    clearTimeout(pending.timer);
    session.pending = null;
    session.peerContexts = new Set([pending.context.context_id]);
    if (pending.initiated) session.peerContexts.add(session.context.context_id);
    session.context = pending.context;
    session.contexts.set(pending.context.context_id, pending.context);
    this.event('term_import_confirmed', { session_id: session.session_id, import_id: pending.import_id,
      operation: pending.type, context_id: pending.context.context_id });
  }

  receiveImportFailure(session, record) {
    const importId = text(record.import_id, 'import_id');
    if (session.pending?.import_id === importId) {
      this.endPending(session, text(record.reason, 'reason'));
    }
  }

  endPending(session, reason) {
    const pending = session.pending;
    clearTimeout(pending.timer);
    session.pending = null;
    this.event('term_import_ended', { session_id: session.session_id, import_id: pending.import_id, reason });
  }

  backoff(session, { type, ref, location, import_id: previous_import_id }) {
    if (session.retry) clearTimeout(session.retry);
    const retry = () => {
      session.retry = null;
      if (!usable(session) || session.wave) return;
      const present = session.context.term_imports.some(entry => entry.digest === ref.digest);
      if (present === (type === 'term_include')) return;
      if (session.pending) {
        session.retry = setTimeout(retry, randomInt(40, 160));
        return;
      }
      try {
        const retry = this.startTermChange(session.session_id, type, ref, location);
        this.event('term_import_retried', { session_id: session.session_id, previous_import_id, import_id: retry.import_id });
      } catch (error) {
        console.error('ACP import retry:', error.message);
      }
    };
    session.retry = setTimeout(retry, randomInt(40, 160));
  }

  close(sessionId) {
    const session = this.live(sessionId);
    if (session.wave?.peer) {
      if (!session.wave.responded) {
        this.route(session, 'wave_return', { wave_id: session.wave.wave_id });
        session.wave.responded = true;
      }
    } else if (!session.wave) {
      const wave_id = id();
      this.route(session, 'wave', { wave_id, last_received_message_id: session.lastReceivedMessageId });
      session.wave = { wave_id, peer: false };
    }
    session.state = 'closing';
    return { session_id: sessionId, state: 'closing' };
  }

  receiveWave(session, record) {
    const waveId = text(record.wave_id, 'wave_id');
    if (session.endedWaves.has(waveId) || session.wave?.wave_id === waveId) return;
    const marker = record.last_received_message_id;
    const omitted = marker === undefined;
    const missingProgress = omitted && session.peerToken.features.includes(waveProgress);
    const unknownMessage = !omitted && marker !== null && session.messages.get(marker)?.incoming !== false;
    if (missingProgress || unknownMessage) {
      session.endedWaves.add(waveId);
      return this.route(session, 'wave_end', { wave_id: waveId, reason: 'invalid_message_progress' });
    }
    if (!omitted && marker !== session.lastSentMessageId) {
      session.endedWaves.add(waveId);
      return;
    }
    if (session.wave && !session.wave.peer) {
      if (this.token.agent_id < session.peer_id) {
        session.endedWaves.add(waveId);
        return;
      }
      this.route(session, 'wave_return', { wave_id: waveId });
      session.endedWaves.add(session.wave.wave_id);
      session.wave = { wave_id: waveId, peer: true, responded: true };
    } else {
      if (session.wave) session.endedWaves.add(session.wave.wave_id);
      session.wave = { wave_id: waveId, peer: true };
    }
    session.state = 'closing';
    this.event('session_close_requested', { session_id: session.session_id, wave_id: waveId });
  }

  receiveWaveReturn(session, record) {
    const waveId = text(record.wave_id, 'wave_id');
    if (session.wave?.peer !== false || session.wave.wave_id !== waveId) {
      this.route(session, 'wave_end', { wave_id: waveId, reason: 'wave_superseded' });
      return;
    }
    this.route(session, 'wave_confirm', { wave_id: waveId });
    this.finishClose(session, 'session_closed');
  }

  receiveWaveConfirm(session, record) {
    if (session.wave?.peer && session.wave.responded && session.wave.wave_id === record.wave_id) {
      this.finishClose(session, 'session_closed');
    }
  }

  receiveWaveEnd(session, record) {
    const waveId = text(record.wave_id, 'wave_id');
    if (session.wave?.wave_id === waveId) {
      this.breakWave(session, text(record.reason, 'reason'));
    }
  }

  breakWave(session, reason = 'ordinary_message') {
    if (session.wave) {
      const waveId = session.wave.wave_id;
      session.endedWaves.add(waveId);
      session.wave = null;
      session.state = 'open';
      this.event('session_close_deferred', { session_id: session.session_id, wave_id: waveId, reason });
      const pending = session.pending;
      if (pending?.deferredAck) {
        const ack = pending.deferredAck;
        delete pending.deferredAck;
        this.receiveImportAck(session, ack);
      }
    }
  }
}

export { Endpoint as Client };

function termRoots(context, type, ref) {
  const roots = context.term_imports;
  const existing = roots.find(root => root.digest === ref.digest);
  if (type === 'term_exclude') {
    if (!existing || existing.name !== ref.name || existing.version !== ref.version) {
      throw conflict('TermPacket is not an explicitly imported root', 'root_not_imported');
    }
    return roots.filter(root => root.digest !== ref.digest);
  }
  if (existing) throw conflict('TermPacket already imported');
  return [...roots, ref];
}

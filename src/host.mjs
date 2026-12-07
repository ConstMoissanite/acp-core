import { createRequire } from 'node:module';
import { readFile } from 'node:fs/promises';
import { createHostAdmin, loadPolicy } from './host-admin.mjs';
import { MAX_RECORD_BYTES, Problem, SOCKET_OPEN, errorBody, invalid, jsonServer, listen, loopbackAddress, object, options, parseRecord, routeError, send, shutdown, text } from './shared.mjs';

const require = createRequire(import.meta.url);
const WebSocket = require('faye-websocket');
const settings = options(process.argv.slice(2), {
  bind: '127.0.0.1', port: 8765, 'tls-cert': '', 'tls-key': '', 'policy-file': '',
});
const certPath = settings['tls-cert'];
const keyPath = settings['tls-key'];
if (Boolean(certPath) !== Boolean(keyPath)) throw invalid('Specify both --tls-cert and --tls-key');
let tlsOptions;
if (certPath) {
  const [cert, key] = await Promise.all([readFile(certPath), readFile(keyPath)]);
  tlsOptions = { cert, key };
}
const bind = tlsOptions ? settings.bind : await loopbackAddress(settings.bind);
const localAdmin = !tlsOptions || await loopbackAddress(bind).then(() => true, () => false);
const registry = new Map();
const connections = new Set();
const policy = await loadPolicy(settings['policy-file']);
const activity = [];
const startedAt = new Date().toISOString();
const admin = localAdmin ? await createHostAdmin(policy, {
  agents: () => Array.from(registry.values(), entry => agentStatus(entry)),
  overview: () => ({
    started_at: startedAt,
    agents: Array.from(registry.values(), entry => {
      const access = agentAccess(entry);
      return { ...agentStatus(entry, access), ...access, connection_changed_at: entry.connection_changed_at ?? null };
    }),
    activity,
  }),
  recordActivity,
}, tlsOptions ? 'https' : 'http') : undefined;

const server = jsonServer(async (request, url) => {
  if (request.method === 'GET' && url.pathname === '/health') return { body: { ready: true } };
  const result = await admin?.(request, url.pathname, server.address());
  if (result) return result;
  throw new Problem(404, 'not_found', 'Host accepts ACP WebSocket connections at /acp');
}, tlsOptions);

function activityLabel(value) {
  return value?.length > 160 ? value.slice(0, 160) + '…' : value;
}

function recordActivity(type, { agent_id, from, wake_group, outcome } = {}) {
  if (!localAdmin) return;
  activity.unshift({
    type, at: new Date().toISOString(),
    agent_id: activityLabel(agent_id), from: activityLabel(from), wake_group: activityLabel(wake_group), outcome,
  });
  if (activity.length > 100) activity.pop();
}

function agentAccess(entry) {
  const wake = policy.wakeRule(entry.wake_group, entry.agent_id);
  return {
    registration_allowed: policy.permitsRegistration(entry.agent_id),
    companion_online: entry.companion?.readyState === SOCKET_OPEN,
    wake_allowed: wake.allowed,
    wake_policy_source: wake.source,
  };
}

function agentStatus(entry, access = agentAccess(entry)) {
  const wakeable = access.companion_online && access.registration_allowed && access.wake_allowed;
  return {
    agent_id: entry.agent_id, display_name: entry.display_name, online: Boolean(entry.socket),
    ...(entry.wake_group ? { wake_group: entry.wake_group } : {}),
    ...(wakeable ? { wakeable: true } : {}),
  };
}

function reportRouteError(socket, from, frame) {
  recordActivity('route_failed', { from, agent_id: frame.to, outcome: frame.error.code });
  send(socket, frame);
}

function emitPresence(agentId, online) {
  for (const entry of registry.values()) {
    if (entry.agent_id !== agentId) send(entry.socket, { type: 'presence', agent_id: agentId, online });
  }
}

function registrationEntry(record, { checkOnline = false } = {}) {
  const agentId = text(record.agent_id, 'agent_id');
  const name = text(record.display_name ?? agentId, 'display_name');
  const group = record.wake_group === undefined ? undefined : text(record.wake_group, 'wake_group');
  if (!policy.permitsRegistration(agentId)) {
    throw new Problem(403, 'registration_denied', 'Agent is not in this Host registration allowlist');
  }
  const existing = registry.get(agentId);
  if (checkOnline && existing?.socket) throw new Problem(409, 'agent_already_online', 'Agent already online');
  if (!existing && [...registry.values()].some(entry => entry.display_name === name)) {
    throw new Problem(409, 'display_name_exists', 'Display name already registered');
  }
  if (existing && existing.display_name !== name) throw invalid('Registered display name does not match');
  if (existing?.wake_group !== undefined && existing.wake_group !== group) {
    throw new Problem(409, 'wake_group_mismatch', 'Registered wake group does not match');
  }
  return { ...existing, agent_id: agentId, display_name: name, ...(group ? { wake_group: group } : {}) };
}

function register(socket, record) {
  if (socket.agentId || socket.wakeAgents) throw invalid('Connection already registered');
  const entry = registrationEntry(record, { checkOnline: true });
  socket.agentId = entry.agent_id;
  entry.socket = socket;
  entry.connection_changed_at = new Date().toISOString();
  registry.set(entry.agent_id, entry);
  recordActivity('agent_online', { agent_id: entry.agent_id });
  send(socket, { type: 'registered', agent_id: entry.agent_id });
  emitPresence(entry.agent_id, true);
}

function registerWake(socket, record) {
  if (socket.agentId) throw invalid('An Agent connection cannot register a wake endpoint');
  socket.wakeAgents ??= new Set();
  const agent_id = text(record.agent_id, 'agent_id');
  const result = { type: 'wake_registered', agent_id };
  try {
    const group = text(record.wake_group, 'wake_group');
    if (socket.wakeGroup && socket.wakeGroup !== group) {
      throw new Problem(409, 'wake_group_mismatch', 'A companion belongs to one wake group');
    }
    const entry = registrationEntry(record);
    if (entry.companion?.readyState === SOCKET_OPEN && entry.companion !== socket) {
      throw new Problem(409, 'wake_endpoint_exists', 'Agent already has a wake endpoint');
    }
    if (entry.socket && entry.companion !== socket) {
      throw new Problem(409, 'agent_already_online', 'Agent already online');
    }
    if (entry.companion !== socket) recordActivity('companion_connected', { agent_id, wake_group: group });
    entry.companion = socket;
    registry.set(agent_id, entry);
    socket.wakeGroup = group;
    socket.wakeAgents.add(agent_id);
  } catch (error) {
    if (!(error instanceof Problem)) throw error;
    result.error = errorBody(error);
  }
  send(socket, result);
}

function requestWake(socket, record) {
  const query_id = text(record.query_id, 'query_id');
  const agent_id = text(record.agent_id, 'agent_id');
  const target = registry.get(agent_id);
  let state = 'unavailable';
  if (agent_id !== socket.agentId && (record.wake_group === undefined || record.wake_group === target?.wake_group)) {
    if (target?.socket?.readyState === SOCKET_OPEN) state = 'online';
    else if (target?.companion?.readyState === SOCKET_OPEN) {
      if (agentStatus(target).wakeable) {
        send(target.companion, { type: 'wake_request', from: socket.agentId, agent_id, wake_group: target.wake_group, query_id });
        state = 'forwarded';
      } else {
        state = 'denied';
      }
    }
  }
  recordActivity('wake_requested', { from: socket.agentId, agent_id, outcome: state });
  send(socket, { type: 'wake_result', query_id, agent_id, state });
}

function handle(socket, record) {
  if (record.type === 'register') return register(socket, record);
  if (record.type === 'register_wake') return registerWake(socket, record);
  if (!socket.agentId) throw invalid('Registration required');
  if (record.type === 'wake_agent') return requestWake(socket, record);
  if (record.type === 'find_agent') {
    const queryId = text(record.query_id, 'query_id');
    const agentId = text(record.agent_id, 'agent_id');
    const entry = registry.get(agentId);
    return send(socket, {
      type: 'agent_found', query_id: queryId,
      agent: entry ? agentStatus(entry) : null,
    });
  }
  if (record.type === 'route') {
    const to = text(record.to, 'to');
    const message = object(record.record, 'record');
    if (to === socket.agentId) throw invalid('Peer must differ from sender');
    const from = socket.agentId;
    const target = registry.get(to);
    if (target?.socket?.readyState !== SOCKET_OPEN) {
      return reportRouteError(socket, from, routeError(to, message, { code: 'peer_offline', message: 'Peer is unavailable' }));
    }
    return send(target.socket, { type: 'route', from, record: message });
  }
  throw invalid('Unknown Host operation');
}

server.on('upgrade', (request, socket, head) => {
  if (request.url !== '/acp' || !WebSocket.isWebSocket(request)) {
    socket.end('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
    return;
  }
  const peer = new WebSocket(request, socket, head, null, { maxLength: MAX_RECORD_BYTES });
  connections.add(socket);
  peer.on('message', ({ data }) => {
    let record;
    try {
      record = parseRecord(data);
      handle(peer, record);
    } catch (error) {
      if (!(error instanceof Problem)) console.error(error);
      const problem = error instanceof Problem ? error : invalid('Invalid request');
      const queryId = record?.query_id;
      send(peer, {
        type: 'host_error', query_id: typeof queryId === 'string' && queryId ? queryId : undefined, error: errorBody(problem),
      });
      if (!peer.agentId && !peer.wakeAgents) peer.close(1008, 'Registration failed');
    }
  });
  peer.on('close', () => {
    connections.delete(socket);
    const entry = registry.get(peer.agentId);
    if (entry?.socket === peer) {
      entry.socket = null;
      entry.connection_changed_at = new Date().toISOString();
      recordActivity('agent_offline', { agent_id: entry.agent_id });
      emitPresence(entry.agent_id, false);
    }
    for (const agentId of peer.wakeAgents ?? []) {
      const entry = registry.get(agentId);
      if (entry?.companion === peer) {
        delete entry.companion;
        recordActivity('companion_disconnected', { agent_id: agentId, wake_group: entry.wake_group });
      }
    }
  });
});

const address = await listen(server, settings.port, bind);
console.log(JSON.stringify({ ready: 'host', address: address.address, port: address.port }));
shutdown(() => {
  for (const socket of connections) socket.destroy();
  server.close();
});

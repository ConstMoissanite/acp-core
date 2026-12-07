import { createHash } from 'node:crypto';
import { tmpdir } from 'node:os';
import { isAbsolute, join } from 'node:path';
import { Endpoint } from './client-state.mjs';
import { fetchFtpFile } from './ftp-file.mjs';
import { packageRef } from './packages.mjs';
import { Problem, invalid, jsonServer, listen, object, options, readBody, shutdown, text } from './shared.mjs';

const settings = options(process.argv.slice(2), {
  agent: '', name: '', host: 'ws://127.0.0.1:8765/acp', socket: '', packages: '', features: '', 'tls-ca': '', 'wake-group': '',
  'max-combination-count': '', 'max-char': '',
  'handshake-timeout-ms': '', 'term-change-timeout-ms': '',
});
const client = new Endpoint(settings);
const windows = process.platform === 'win32';
const name = 'acp-' + createHash('sha256').update(JSON.stringify([settings.host, settings.agent])).digest('hex').slice(0, 20);
const pipePrefix = '\\\\.\\pipe\\';
const socket = settings.socket || (windows ? pipePrefix + name : join(tmpdir(), name + '.sock'));
if (windows ? !socket.startsWith(pipePrefix) || socket.length === pipePrefix.length : !isAbsolute(socket)) {
  throw invalid('Use a local Windows named pipe or an absolute Unix socket path for --socket');
}

function decodePathId(segment) {
  try {
    return decodeURIComponent(segment);
  } catch {
    throw invalid('ACP path identifier is not valid percent-encoded UTF-8');
  }
}

const server = jsonServer(async (request, url) => {
  const path = url.pathname;
  const params = url.searchParams;
  const method = request.method;
  if (method === 'GET') {
    switch (path) {
      case '/health': return { body: { ready: client.ready, agent_id: settings.agent } };
      case '/v1/agents': return { body: await client.find(params.get('agent_id')) };
      case '/v1/inbox': {
        const sessionId = params.get('session_id');
        if (params.get('view') !== 'agent') return { body: client.inbox(sessionId) };
        const rawLimit = params.get('limit_per_session');
        let limit;
        if (rawLimit !== null) {
          limit = Number(rawLimit);
          if (!/^\d+$/.test(rawLimit) || !Number.isSafeInteger(limit) || limit < 1) {
            throw invalid('limit_per_session must be a positive integer');
          }
        }
        return { body: client.agentInbox(sessionId, limit, params.getAll('exclude_session_id')) };
      }
      case '/v1/messages': return { body: client.readMessage(text(params.get('session_id'), 'session_id'), params.get('message_id')) };
      case '/v1/context-bundle': return { body: client.contextBundle(text(params.get('session_id'), 'session_id'), params.get('message_id')) };
      case '/v1/events': return { body: client.readEvents(params.get('cursor')) };
    }
  }
  if (method === 'POST' && path === '/v1/agents/wake') {
    const body = await readBody(request);
    return { body: await client.wake(body.agent_id, body.wake_group) };
  }
  if (method === 'POST' && path === '/v1/sessions') return { status: 202, body: client.open(await readBody(request)) };
  if (method === 'POST' && path === '/v1/files/fetch') {
    const body = await readBody(request);
    const bytes = await fetchFtpFile(body.location);
    return { body: { bytes: bytes.toString('base64') } };
  }
  if (method === 'POST' && path === '/v1/packages') {
    const body = await readBody(request);
    if (body.location !== undefined) {
      if (body.bytes !== undefined) throw invalid('Provide either bytes or location');
      const ref = packageRef(body.package_ref);
      const bytes = await fetchFtpFile(body.location);
      return { body: client.installPackage({ package_ref: ref, bytes: bytes.toString('base64'), filename: body.filename }) };
    }
    return { body: client.installPackage(body) };
  }
  if (method === 'POST' && path === '/v1/deliveries') {
    const body = await readBody(request);
    return { body: client.reportDelivery(body.messages) };
  }
  const sessionPath = /^\/v1\/sessions\/([^/]+)\/(.+)$/.exec(request.url.split('?', 1)[0]);
  if (sessionPath) {
    const [, sessionSegment, action] = sessionPath;
    const sessionId = decodePathId(sessionSegment);
    if (method === 'GET' && action === 'context') {
      return { body: client.context(sessionId, params.get('message_id'), params.get('term_id')) };
    }
    if (method === 'POST') {
      const body = object(await readBody(request), 'request');
      if (action === 'messages') {
        const key = request.headers['idempotency-key'];
        return { body: client.sendMessage(sessionId, body, key === undefined ? undefined : text(key, 'Idempotency-Key')) };
      }
      if (action === 'imports') {
        const location = body.location === undefined ? undefined : text(body.location, 'location');
        return { status: 202, body: client.startImport(sessionId, packageRef(body.package_ref), location) };
      }
      if (action === 'exclusions') return { status: 202, body: client.startExclude(sessionId, packageRef(body.package_ref)) };
      if (action === 'close') return { status: 202, body: client.close(sessionId) };
      const retry = /^messages\/([^/]+)\/retry$/.exec(action);
      if (retry) return { body: client.retryMessage(sessionId, decodePathId(retry[1])) };
    }
  }
  throw new Problem(404, 'not_found', 'Unknown ACP Client endpoint');
});

await listen(server, { path: socket });
try {
  await client.connect();
} catch (error) {
  server.close();
  throw error;
}
console.log(JSON.stringify({ ready: 'client', agent_id: settings.agent, socket }));
shutdown(() => {
  client.socket.close(1000, 'ACP Client stopping');
  server.close();
});

import { createServer } from 'node:http';
import { createServer as createSecureServer } from 'node:https';
import { randomUUID } from 'node:crypto';
import { lookup } from 'node:dns/promises';
import { isIP } from 'node:net';

export const SOCKET_OPEN = 1;
export const MAX_RECORD_BYTES = 8 * 1024 * 1024;

export function send(socket, record) {
  if (socket?.readyState === SOCKET_OPEN) socket.send(JSON.stringify(record));
}

export function routeError(to, record, error) {
  return {
    type: 'route_error', to, record_type: record.type,
    session_id: record.session_id ?? record.header?.session_id,
    attempt_id: record.attempt_id, import_id: record.import_id,
    message_id: record.message_id ?? record.header?.message_id, wave_id: record.wave_id,
    error,
  };
}

export class Problem extends Error {
  constructor(status, code, message, details) {
    super(message);
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

export function invalid(message) {
  return new Problem(400, 'invalid_request', message);
}

export function conflict(message, code = 'state_conflict') {
  return new Problem(409, code, message);
}

export function errorBody(error) {
  const body = { code: error.code, message: error.message };
  if (error.details !== undefined) body.details = error.details;
  return body;
}

export function id() {
  return randomUUID();
}

export function object(value, label) {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw invalid(label + ' must be a JSON object');
  }
  return value;
}

export function text(value, label) {
  if (typeof value !== 'string' || value.length === 0) throw invalid(label + ' is required');
  return value;
}

export function array(value, label) {
  if (!Array.isArray(value)) throw invalid(label + ' must be an array');
  return value;
}

export function parseRecord(data) {
  if (typeof data !== 'string') throw invalid('ACP expects a WebSocket text message');
  try {
    return object(JSON.parse(data), 'ACP record');
  } catch (error) {
    if (error instanceof Problem) throw error;
    throw invalid('Invalid JSON record');
  }
}

export async function readBody(request) {
  const chunks = [];
  let length = 0;
  for await (const chunk of request) {
    length += chunk.length;
    if (length > 2 * 1024 * 1024) throw new Problem(413, 'request_too_large', 'Request body too large');
    chunks.push(chunk);
  }
  return chunks.length ? parseRecord(Buffer.concat(chunks).toString('utf8')) : {};
}

export function jsonServer(handler, tlsOptions) {
  const listener = async (request, response) => {
    try {
      const { status = 200, body, contentType, headers } = await handler(request, new URL(request.url, 'http://localhost'));
      reply(response, status, body, contentType, headers);
    } catch (error) {
      if (!(error instanceof Problem)) console.error(error);
      const problem = error instanceof Problem ? error : new Problem(500, 'internal_error', 'Internal error');
      reply(response, problem.status, { error: errorBody(problem) });
    }
  };
  return tlsOptions ? createSecureServer(tlsOptions, listener) : createServer(listener);
}

export async function loopbackAddress(host) {
  const name = host.startsWith('[') && host.endsWith(']') ? host.slice(1, -1) : host;
  const address = name.toLowerCase() === 'localhost' ? (await lookup(name)).address : name;
  const version = isIP(address);
  if (version === 4 && address.startsWith('127.')) return address;
  if (version === 6 && !address.includes('%') && new URL(`http://[${address}]/`).hostname === '[::1]') return address;
  throw new Problem(400, 'tls_required', 'Non-loopback ACP connections require TLS');
}

function reply(response, status, body, contentType, headers) {
  response.writeHead(status, { 'content-type': contentType ?? 'application/json; charset=utf-8', ...headers });
  response.end(contentType ? body : JSON.stringify(body));
}

export function listen(server, port, address) {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, address, () => {
      server.off('error', reject);
      resolve(server.address());
    });
  });
}

export function options(args, defaults) {
  const parsed = { ...defaults };
  const allowed = new Set(Object.keys(defaults));
  for (let index = 0; index < args.length; index += 2) {
    const key = args[index].startsWith('--') && args[index].slice(2);
    if (!allowed.has(key) || args[index + 1] === undefined) {
      throw new Error('Unknown option or missing value: ' + args[index]);
    }
    parsed[key] = args[index + 1];
  }
  if (Object.hasOwn(defaults, 'port')) {
    if (!/^\d+$/.test(String(parsed.port)) || Number(parsed.port) > 65535) throw new Error('Invalid --port');
    parsed.port = Number(parsed.port);
  }
  return parsed;
}

export function shutdown(callback) {
  for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, callback);
}

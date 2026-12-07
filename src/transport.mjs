import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { invalid, loopbackAddress } from './shared.mjs';

const WebSocket = createRequire(import.meta.url)('faye-websocket');

export async function hostConnector(settings) {
  const url = new URL(settings.host);
  if (url.protocol !== 'ws:' && url.protocol !== 'wss:') throw invalid('ACP Host URL must use ws or wss');
  if (url.protocol === 'ws:') {
    const address = await loopbackAddress(url.hostname);
    url.hostname = address.includes(':') ? '[' + address + ']' : address;
  }
  const caPath = url.protocol === 'wss:' ? settings['tls-ca'] : undefined;
  const ca = caPath ? await readFile(caPath) : undefined;
  return () => new WebSocket.Client(url.href, undefined, { tls: { rejectUnauthorized: true, ca } });
}

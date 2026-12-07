import { request } from 'node:http';

export function requestLocal(socketPath, path, { method, headers, body, signal } = {}) {
  return new Promise((resolve, reject) => {
    const outgoing = request({ socketPath, path, method, headers, signal }, async incoming => {
      try {
        const chunks = [];
        for await (const chunk of incoming) chunks.push(chunk);
        const payload = chunks.length ? Buffer.concat(chunks) : null;
        resolve(new Response(payload, { status: incoming.statusCode, headers: incoming.headers }));
      } catch (error) {
        reject(error);
      }
    });
    outgoing.once('error', reject);
    outgoing.end(body);
  });
}

import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, rm, rmdir, writeFile } from 'node:fs/promises';
import { createServer as createHttpServer } from 'node:http';
import { createRequire } from 'node:module';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import test from 'node:test';
import { renderAgentInbox } from '../src/agent-inbox.mjs';
import { Endpoint } from '../src/client-state.mjs';
import { Catalog, hash, parseManifest } from '../src/packages.mjs';
import { requestLocal } from '../src/endpoint-ipc.mjs';
import { listen } from '../src/shared.mjs';

const root = fileURLToPath(new URL('../', import.meta.url));
const fixture = new URL('../fixtures/benchmark-2.0.0.yaml', import.meta.url);
const benchmark = { name: 'benchmark', version: '2.0.0', digest: hash(await readFile(fixture)) };
const bodyText = data => ({ media_type: 'text/plain', data });
const digest = bytes => 'sha256:' + createHash('sha256').update(bytes).digest('hex');
const run = promisify(execFile);

function termRelease(name, version, definition, dependencies = []) {
  const manifest = { metadata: { name, version }, dependencies, terms: [{ id: 'value', definition }] };
  return Buffer.from(JSON.stringify(manifest) + '\n');
}

function start(t, entry, flags = []) {
  const entryOptions = entry === 'src/host.mjs' ? ['--port', '0'] : [];
  const child = spawn(process.execPath, [entry, ...entryOptions, ...flags], {
    cwd: root, stdio: ['ignore', 'pipe', 'pipe'],
  });
  t.after(() => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exit = new Promise(resolve => child.once('exit', resolve));
    child.kill();
    return exit;
  });
  return new Promise((resolve, reject) => {
    let stdout = '';
    let stderr = '';
    const timeout = setTimeout(() => reject(new Error('Did not start ' + entry + ': ' + stderr)), 8000);
    child.stderr.on('data', data => { stderr += data; });
    child.on('error', error => {
      clearTimeout(timeout);
      reject(error);
    });
    child.on('exit', code => {
      clearTimeout(timeout);
      reject(new Error(entry + ' exited at startup (' + code + '): ' + stderr));
    });
    child.stdout.on('data', data => {
      stdout += data;
      const line = stdout.split(/\r?\n/)[0];
      if (stdout.includes('\n')) {
        clearTimeout(timeout);
        resolve({ ...JSON.parse(line), child });
      }
    });
  });
}

async function api(client, path, body, status = 200, headers = {}) {
  const options = {
    ...(body !== undefined ? {
      method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body: JSON.stringify(body),
    } : {}),
    signal: AbortSignal.timeout(4000),
  };
  const response = await (client.socket ? requestLocal(client.socket, path, options) : fetch('http://127.0.0.1:' + client.port + path, options));
  const data = await response.json();
  assert.equal(response.status, status, JSON.stringify(data));
  return data;
}

async function until(label, predicate) {
  const untilTime = Date.now() + 5000;
  do {
    const result = await predicate();
    if (result) return result;
    await delay(20);
  } while (Date.now() < untilTime);
  assert.fail('Timed out waiting for ' + label);
}

function event(client, type, filter = () => true) {
  return until(type, async () => (await api(client, '/v1/events')).events.find(item => item.type === type && filter(item)));
}

function inbox(client, count) {
  return until('inbox size ' + count, async () => {
    const { groups } = await api(client, '/v1/inbox');
    return groups.reduce((n, item) => n + item.messages.length, 0) === count ? groups : null;
  });
}

async function establish(from, to) {
  const opened = await api(from, '/v1/sessions', { peer_id: to.agent_id }, 202);
  const { session_id } = await event(from, 'session_established', value => value.attempt_id === opened.attempt_id);
  await event(to, 'session_established', value => value.session_id === session_id);
  return session_id;
}

async function ftpFixture(t, files) {
  const sockets = new Set();
  const dataServers = new Set();
  const server = createServer(control => {
    sockets.add(control);
    control.once('close', () => sockets.delete(control));
    control.write('220 ACP fixture\r\n');
    let dataSocket;
    let dataServer;
    const commands = createInterface({ input: control, crlfDelay: Infinity });
    void (async () => {
      for await (const line of commands) {
        const space = line.indexOf(' ');
        const command = space < 0 ? line : line.slice(0, space);
        const argument = space < 0 ? '' : line.slice(space + 1);
        const respond = message => control.write(message + '\r\n');
        switch (command) {
          case 'USER': respond('331 Password required'); break;
          case 'PASS': respond('230 Logged in'); break;
          case 'PWD': respond('257 "/"'); break;
          case 'TYPE': respond('200 Type set'); break;
          case 'EPSV': {
            dataServer = createServer(socket => {
              sockets.add(socket);
              socket.once('close', () => sockets.delete(socket));
            });
            dataServers.add(dataServer);
            dataServer.once('close', () => dataServers.delete(dataServer));
            dataSocket = new Promise(resolve => dataServer.once('connection', resolve));
            const { port } = await listen(dataServer, 0, '127.0.0.1');
            respond(`229 Entering Extended Passive Mode (|||${port}|)`);
            break;
          }
          case 'SIZE': respond(files.has(argument) ? `213 ${files.get(argument).length}` : '550 No such file'); break;
          case 'RETR': {
            const file = files.get(argument);
            if (!file) {
              (await dataSocket).end();
              dataServer.close();
              respond('550 No such file');
              break;
            }
            respond('150 Opening data connection');
            (await dataSocket).end(file, () => respond('226 File transferred'));
            dataServer.close();
            break;
          }
          case 'QUIT': control.end('221 Goodbye\r\n'); break;
          default: respond('502 Unsupported fixture command');
        }
      }
    })().catch(error => control.destroy(error));
    control.on('error', () => {});
  });
  t.after(() => {
    for (const socket of sockets) socket.destroy();
    for (const dataServer of dataServers) dataServer.close();
    return new Promise(resolve => server.close(resolve));
  });
  const { port } = await listen(server, 0, '127.0.0.1');
  return name => `ftp://127.0.0.1:${port}/${name}`;
}

test('FTP fetch preserves file bytes and installs only the verified TermPacket', { timeout: 25000 }, async t => {
  try {
    const { stdout } = await run('curl', ['--version']);
    if (!/^Protocols:.*\bftp\b/m.test(stdout)) return t.skip('curl has no FTP support');
  } catch (error) {
    if (error.code === 'ENOENT') return t.skip('curl is unavailable');
    throw error;
  }

  const release = await readFile(fixture);
  const binary = Buffer.from([0, 10, 13, 128, 255]);
  const url = await ftpFixture(t, new Map([
    ['benchmark-2.0.0.yaml', release], ['attachment.bin', binary], ['corrupt.yaml', Buffer.from('wrong bytes')],
  ]));
  const host = await start(t, 'src/host.mjs');
  const hostUrl = `ws://127.0.0.1:${host.port}/acp`;
  const [a, b] = await Promise.all([
    start(t, 'src/client.mjs', ['--host', hostUrl, '--agent', 'ftp-a', '--packages', 'fixtures']),
    start(t, 'src/client.mjs', ['--host', hostUrl, '--agent', 'ftp-b']),
  ]);
  const attachment = await api(b, '/v1/files/fetch', { location: url('attachment.bin') });
  assert.deepEqual(Buffer.from(attachment.bytes, 'base64'), binary);
  assert.equal((await api(b, '/v1/files/fetch', { location: url('absent.bin') }, 502)).error.code, 'ftp_fetch_failed');

  const sessionId = await establish(a, b);
  const contextPath = `/v1/sessions/${sessionId}/context`;
  const location = url('benchmark-2.0.0.yaml');
  const pending = await api(a, `/v1/sessions/${sessionId}/imports`, { package_ref: benchmark, location }, 202);
  const needed = await event(b, 'term_package_needed', item => item.import_id === pending.import_id);
  assert.equal(needed.location, location);
  const wrong = await api(b, '/v1/packages', { package_ref: benchmark, location: url('corrupt.yaml') }, 409);
  assert.equal(wrong.error.code, 'digest_mismatch');
  assert.deepEqual((await api(b, contextPath)).term_imports, []);
  assert.deepEqual((await api(b, '/v1/packages', { package_ref: benchmark, location })).package_ref, benchmark);
  await event(a, 'term_import_confirmed', item => item.import_id === pending.import_id);
  await event(b, 'term_import_confirmed', item => item.import_id === pending.import_id);
  assert.deepEqual((await api(b, contextPath)).term_imports, [benchmark]);
});

test('RouterHost Panel manages registrations without a Client listener port', { timeout: 30000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'acp-host-policy-'));
  const file = join(directory, 'policy.json');
  t.after(async () => {
    await rm(file, { force: true });
    await rmdir(directory);
  });
  const host = await start(t, 'src/host.mjs', ['--policy-file', file]);
  const base = 'http://127.0.0.1:' + host.port;
  const hostUrl = 'ws://127.0.0.1:' + host.port + '/acp';
  const [a, b] = await Promise.all([
    start(t, 'src/client.mjs', ['--agent', 'observer-a', '--host', hostUrl]),
    start(t, 'src/client.mjs', ['--agent', 'observer-b', '--host', hostUrl]),
  ]);
  for (const client of [a, b]) {
    assert.equal(client.port, undefined);
    assert.equal((await api(client, '/health')).agent_id, client.agent_id);
  }
  const html = await fetch(base + '/panel');
  assert.equal(html.status, 200);
  assert.match(await html.text(), /<title>ACP Panel<\/title>/);
  assert.equal((await fetch(base + '/panel/panel.js')).status, 200);
  const registry = () => api(host, '/v1/admin/agents');
  assert.deepEqual((await registry()).agents.map(agent => agent.agent_id).sort(), [a.agent_id, b.agent_id]);
  const initial = await api(host, '/v1/admin/policy');
  assert.equal(initial.persistent, true);
  const policy = {
    registration: { mode: 'allowlist', agent_ids: [a.agent_id] },
    groups: [{ name: 'review', agent_ids: [a.agent_id, b.agent_id] }],
  };
  const update = (revision, options = {}) => fetch(base + '/v1/admin/policy', {
    method: 'PUT', headers: { 'content-type': 'application/json', ...options }, body: JSON.stringify({ revision, policy }),
  });
  assert.equal((await update(initial.revision, { origin: 'https://example.invalid' })).status, 403);
  const response = await update(initial.revision);
  assert.equal(response.status, 200);
  assert.deepEqual((await response.json()).policy, policy);
  assert.equal((await update(initial.revision)).status, 409);
  assert.deepEqual(JSON.parse(await readFile(file, 'utf8')), policy);
  assert.ok((await registry()).agents.every(agent => agent.online));
  await establish(a, b);

  const denied = await wirePeer(t, hostUrl);
  denied.send({ type: 'register', agent_id: 'new-agent' });
  assert.equal((await denied.receive('host_error')).error.code, 'registration_denied');

  const next = await start(t, 'src/host.mjs', ['--policy-file', file]);
  assert.deepEqual((await api(next, '/v1/admin/policy')).policy, policy);
  const reloaded = await wirePeer(t, 'ws://127.0.0.1:' + next.port + '/acp');
  reloaded.send({ type: 'register', agent_id: b.agent_id });
  assert.equal((await reloaded.receive('host_error')).error.code, 'registration_denied');
});

async function wirePeer(t, url) {
  const socket = new WebSocket(url);
  const received = [];
  t.after(() => socket.close());
  socket.addEventListener('message', event => received.push(JSON.parse(event.data)));
  await until('wire peer connection', () => socket.readyState === WebSocket.OPEN);
  return {
    send: frame => socket.send(JSON.stringify(frame)),
    receive(type, match = () => true) {
      return until(type, () => {
        const at = received.findIndex(frame => frame.type === type && match(frame));
        return at >= 0 ? received.splice(at, 1)[0] : null;
      });
    },
    close: () => socket.close(),
  };
}

test('Knot Panel explains effective access and keeps bounded routing diagnostics', { timeout: 30000 }, async t => {
  const host = await start(t, 'src/host.mjs');
  const base = 'http://127.0.0.1:' + host.port;
  const wireUrl = 'ws://127.0.0.1:' + host.port + '/acp';
  const [sender, companion, endpoint] = await Promise.all([
    wirePeer(t, wireUrl), wirePeer(t, wireUrl), wirePeer(t, wireUrl),
  ]);
  sender.send({ type: 'register', agent_id: 'sender' });
  await sender.receive('registered');
  companion.send({ type: 'register_wake', agent_id: 'sleeper', wake_group: 'workers' });
  const registered = await companion.receive('wake_registered');
  assert.equal(registered.error, undefined);
  endpoint.send({ type: 'register', agent_id: 'sleeper', wake_group: 'workers' });
  await endpoint.receive('registered');
  endpoint.close();
  const overview = () => api(host, '/v1/admin/overview');
  const initial = await until('Endpoint disconnect', async () => {
    const data = await overview();
    return data.agents.find(agent => agent.agent_id === 'sleeper' && !agent.online) && data;
  });
  const agent = data => data.agents.find(agent => agent.agent_id === 'sleeper');
  assert.deepEqual(initial.knot, { address: '127.0.0.1', port: host.port, scheme: 'http' });
  assert.ok(Date.parse(initial.started_at));
  assert.ok(Date.parse(agent(initial).connection_changed_at));
  assert.equal(agent(initial).companion_online, true);
  assert.equal(agent(initial).wakeable, true);
  assert.equal(agent(initial).wake_policy_source, 'default');
  assert.deepEqual(initial.activity.filter(item => item.agent_id === 'sleeper').map(item => item.type), [
    'agent_offline', 'agent_online', 'companion_connected',
  ]);
  assert.equal((await fetch(base + '/v1/admin/overview', { headers: { origin: 'https://example.invalid' } })).status, 403);

  const update = async (revision, policy) => {
    const response = await fetch(base + '/v1/admin/policy', {
      method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ revision, policy }),
    });
    assert.equal(response.status, 200);
    return response.json();
  };
  const groups = [{ name: 'workers', agent_ids: [], wake_allowed: false }];
  const registration = { mode: 'allowlist', agent_ids: ['sender', 'sleeper'] };
  const groupRule = await update(initial.policy.revision, { registration, groups });
  const blocked = await overview();
  assert.equal(blocked.policy.revision, groupRule.revision);
  assert.equal(agent(blocked).registration_allowed, true);
  assert.equal(agent(blocked).wake_allowed, false);
  assert.equal(agent(blocked).wake_policy_source, 'group');
  assert.equal(agent(blocked).wakeable, undefined);
  sender.send({ type: 'wake_agent', agent_id: 'sleeper', query_id: 'group-blocked' });
  assert.equal((await sender.receive('wake_result')).state, 'denied');

  await update(groupRule.revision, { registration, groups, wake_overrides: [{ agent_id: 'sleeper', wake_allowed: true }] });
  sender.send({ type: 'wake_agent', agent_id: 'sleeper', query_id: 'override' });
  assert.equal((await sender.receive('wake_result')).state, 'forwarded');
  await companion.receive('wake_request');
  sender.send({ type: 'route', to: 'sleeper', record: { type: 'message', payload: 'private Agent payload' } });
  await sender.receive('route_error');
  const latest = await overview();
  assert.equal(agent(latest).wake_policy_source, 'agent');
  assert.equal(agent(latest).wakeable, true);
  assert.deepEqual(latest.activity.slice(0, 4).map(({ type, outcome }) => [type, outcome]), [
    ['route_failed', 'peer_offline'], ['wake_requested', 'forwarded'], ['policy_updated', undefined], ['wake_requested', 'denied'],
  ]);
  assert.ok(!JSON.stringify(latest).includes('private Agent payload'));

  for (let index = 0; index <= 100; index++) {
    sender.send({ type: 'wake_agent', agent_id: 'missing-' + index, query_id: String(index) });
  }
  await sender.receive('wake_result', result => result.query_id === '100');
  const { activity } = await overview();
  assert.equal(activity.length, 100);
  assert.equal(activity[0].agent_id, 'missing-100');
  assert.equal(activity.at(-1).agent_id, 'missing-1');
});

test('reads the YAML release and its literal definition', async () => {
  const parsed = parseManifest(await readFile(fixture, 'utf8'));
  assert.equal(parsed.metadata.version, '2.0.0');
  assert.equal(parsed.terms[0].id, 'cpu_time');
  assert.match(parsed.terms[0].definition, /内核态 CPU 时间之和。\n/);
  assert.throws(() => parseManifest('{"metadata":{"version":"2","vers\\u0069on":"3"}}'), /Duplicate JSON manifest key/);
  assert.throws(() => parseManifest('metadata: {"version":"2","version":"3"}\n'), /Duplicate JSON manifest key/);
});

test('context digests bind ordered roots and share exact dependency nodes', () => {
  const catalog = new Catalog();
  const sharedBytes = termRelease('shared', '1', 'common');
  const shared = catalog.add(sharedBytes).ref;
  assert.throws(() => catalog.add(sharedBytes, shared, 'wrong-name-1.yaml'), { code: 'invalid_request' });
  const left = catalog.add(termRelease('left', '2', 'old value', [shared])).ref;
  const right = catalog.add(termRelease('right', '1', 'other value', [shared])).ref;
  assert.equal(catalog.resolve([]).context_id,
    'sha256:4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945');
  const forward = catalog.resolve([left, right]);
  assert.equal(forward.context_id, 'sha256:511a5ad4715362f2d9435cfb59e0e5a0a4089161b18aad2e2103b81e76c9f5d7');
  assert.equal(catalog.resolve([right, left]).context_id,
    'sha256:0403a502857f41421fd02430c8f3d4b99373ab7a2112342aafc9ff6d96bb910f');
  assert.equal(catalog.resolve([right]).context_id,
    'sha256:6f60d25940e7b010126f376bcbf2a657b25c9966c9fcce13d7982d0e57fdc610');
  assert.deepEqual(forward.artifacts.map(artifact => artifact.package_ref), [shared, left, right]);
  assert.throws(() => catalog.resolve([left, { ...shared, name: 'wrong-name' }]), { code: 'package_identity_mismatch' });
  assert.throws(() => catalog.resolve([left, left]), { code: 'duplicate_import' });
  assert.throws(() => catalog.add(termRelease('left', '2', 'different', [shared])), error => {
    assert.equal(error.code, 'package_version_conflict');
    assert.deepEqual(error.details.existing, left);
    assert.notEqual(error.details.proposed.digest, left.digest);
    return true;
  });

  const peerCatalog = new Catalog();
  peerCatalog.add(termRelease('left', '2', 'old value', [shared]), left);
  assert.throws(() => peerCatalog.resolve([left]), { code: 'missing_packages', details: [shared] });
  peerCatalog.add(termRelease('shared', '1', 'common'), shared);
  assert.equal(peerCatalog.resolve([left]).context_id, catalog.resolve([left]).context_id);
});

test('the TermPacket digest vectors in the specification match Catalog', () => {
  const catalog = new Catalog();
  const p = catalog.add(Buffer.from('{"metadata":{"name":"p","version":"1"},"terms":[{"id":"t","definition":"x"}]}')).ref;
  assert.equal(p.digest, 'sha256:19095b922e8687c0ff462f52cd5b0b8420dca8f3266f8aed941040240b164d5f');
  const q = catalog.add(Buffer.from(JSON.stringify({
    metadata: { name: 'q', version: '1' },
    dependencies: [p],
    terms: [{ id: 't', definition: 'y' }],
  }))).ref;
  assert.equal(q.digest, 'sha256:cf87c09afadd8de903cde362dc21cf482c5511cdbd1e18c036ebdb4492ef8a76');
  const contexts = [
    [[p], 'sha256:c0da301da81785efeff1a5a6fd1e8d849d8985868a6abc00f97a24b4f1addc18'],
    [[q], 'sha256:2f5e71395b6a0b4406f03300c0e996b91e0356ec9979bb029e9a6987784ad21a'],
    [[p, q], 'sha256:ee25cdc7be286f56912a1b1733ef7fee54fbd87bdf9c358dba22546d4db70000'],
    [[q, p], 'sha256:00f0776f3cca08ccd8cbcdeca9e9ed6455ace438af8e3d8efbb383a39463da2d'],
  ];
  for (const [roots, contextId] of contexts) {
    assert.equal(catalog.resolve(roots).context_id, contextId);
  }
});

test('the package tool exports a locked closure and replays it in a fresh process', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'acp-termpacket-'));
  const rootFile = join(directory, 'root-1.yaml');
  const middleFile = join(directory, 'middle-1.yaml');
  const leafFile = join(directory, 'leaf-1.yaml');
  const snapshot = join(directory, 'context.json');
  const incomplete = join(directory, 'incomplete.json');
  const wrongContext = join(directory, 'wrong-context.json');
  t.after(async () => {
    await Promise.all([rootFile, middleFile, leafFile, snapshot, incomplete, wrongContext].map(file => rm(file, { force: true })));
    await rmdir(directory);
  });
  const leaf = termRelease('leaf', '1', 'leaf definition');
  const leafRef = { name: 'leaf', version: '1', digest: digest(leaf) };
  const middle = termRelease('middle', '1', 'middle definition', [leafRef]);
  const middleRef = { name: 'middle', version: '1', digest: digest(middle) };
  const manifest = JSON.parse(termRelease('root', '1', 'root definition', [middleRef]).toString('utf8'));
  manifest.metadata.author = 'Package author';
  await Promise.all([
    writeFile(rootFile, JSON.stringify(manifest) + '\n'), writeFile(middleFile, middle), writeFile(leafFile, leaf),
  ]);
  const cli = (...args) => run(process.execPath, ['src/termpacket.mjs', ...args], { cwd: root, timeout: 8000 });
  const packed = JSON.parse((await cli('pack', rootFile, '--packages', directory)).stdout);
  assert.deepEqual(packed.artifacts.map(artifact => artifact.package_ref.name), ['leaf', 'middle', 'root']);
  assert.deepEqual(Buffer.from(packed.artifacts[0].bytes, 'base64'), leaf);
  const historical = {
    header: { session_id: 'closed-session', message_id: 'original-message' },
    payload: bodyText('Originally sent using the root definition'),
    context_id: packed.context_id,
  };
  await writeFile(snapshot, JSON.stringify({ ...packed, message: historical }));
  const replayed = JSON.parse((await cli('replay', snapshot)).stdout);
  assert.equal(replayed.context_id, packed.context_id);
  assert.deepEqual(replayed.message, historical);
  assert.deepEqual(replayed.terms.map(term => term.definition), ['leaf definition', 'middle definition', 'root definition']);
  assert.equal(replayed.releases.find(release => release.package_ref.name === 'root').metadata.author, 'Package author');

  await writeFile(incomplete, JSON.stringify({ ...packed, artifacts: packed.artifacts.slice(1) }));
  await assert.rejects(cli('replay', incomplete), error => {
    const failure = JSON.parse(error.stderr).error;
    assert.equal(failure.code, 'missing_packages');
    assert.deepEqual(failure.details, [leafRef]);
    return true;
  });
  await writeFile(wrongContext, JSON.stringify({ ...packed, context_id: digest('[]') }));
  await assert.rejects(cli('replay', wrongContext), error => JSON.parse(error.stderr).error.code === 'context_mismatch');
  await writeFile(wrongContext, JSON.stringify({ ...packed, message: { ...historical, context_id: digest('[]') } }));
  await assert.rejects(cli('replay', wrongContext), error => JSON.parse(error.stderr).error.code === 'context_mismatch');
});

test('RouterHost reports registration conflicts, presence and failed forwarding on the wire', { timeout: 20000 }, async t => {
  const host = await start(t, 'src/host.mjs');
  const url = 'ws://127.0.0.1:' + host.port + '/acp';
  const a = await wirePeer(t, url);
  const b = await wirePeer(t, url);
  a.send({ type: 'register', agent_id: 'a' });
  assert.equal((await a.receive('registered')).agent_id, 'a');
  b.send({ type: 'register', agent_id: 'b', display_name: 'Peer B' });
  assert.equal((await b.receive('registered')).agent_id, 'b');
  assert.equal((await a.receive('presence', record => record.agent_id === 'b')).online, true);

  for (const [agent_id, display_name, code] of [
    ['b', 'Other name', 'agent_already_online'], ['c', 'Peer B', 'display_name_exists'],
  ]) {
    const newcomer = await wirePeer(t, url);
    newcomer.send({ type: 'register', agent_id, display_name });
    assert.equal((await newcomer.receive('host_error')).error.code, code);
  }
  a.send({ type: 'unknown_host_record' });
  assert.equal((await a.receive('host_error')).error.code, 'invalid_request');
  a.send({ type: 'find_agent', agent_id: '', query_id: 'invalid-lookup' });
  assert.equal((await a.receive('host_error')).query_id, 'invalid-lookup');

  b.close();
  assert.equal((await a.receive('presence', record => record.agent_id === 'b')).online, false);
  a.send({ type: 'find_agent', agent_id: 'b', query_id: 'lookup-b' });
  assert.deepEqual(await a.receive('agent_found'), {
    type: 'agent_found', query_id: 'lookup-b', agent: { agent_id: 'b', display_name: 'Peer B', online: false },
  });
  a.send({ type: 'route', to: 'b', record: { type: 'session_open', session_id: 'offline-session', attempt_id: 'attempt' } });
  const failure = await a.receive('route_error');
  assert.equal(failure.error.code, 'peer_offline');
  assert.equal(failure.record_type, 'session_open');
  assert.equal(failure.session_id, 'offline-session');
  assert.equal(failure.attempt_id, 'attempt');
  a.send({ type: 'route', to: 'b', record: { type: 'delivery_ack', session_id: 'old-session', message_id: 'old-message' } });
  assert.equal((await a.receive('route_error')).message_id, 'old-message');

  const reconnected = await wirePeer(t, url);
  reconnected.send({ type: 'register', agent_id: 'b', display_name: 'Peer B' });
  assert.equal((await reconnected.receive('registered')).agent_id, 'b');
  assert.equal((await a.receive('presence', record => record.agent_id === 'b')).online, true);
});

test('plaintext ACP listeners and dial targets are limited to loopback', async () => {
  const launch = (...args) => run(process.execPath, args, { cwd: root, timeout: 5000 });
  const tlsRequired = error => error.stderr.includes('tls_required');
  await assert.rejects(launch('src/host.mjs', '--bind', '0.0.0.0', '--port', '0'), tlsRequired);
  await assert.rejects(launch('src/client.mjs', '--agent', 'a', '--host', 'ws://example.invalid/acp'), tlsRequired);
});

test('a connected Knot that never confirms registration fails the Endpoint startup', { timeout: 10000 }, async t => {
  const WebSocket = createRequire(import.meta.url)('faye-websocket');
  const knot = createHttpServer();
  let connection;
  let request;
  knot.on('upgrade', (incoming, socket, head) => {
    connection = new WebSocket(incoming, socket, head);
    connection.on('message', event => { request = JSON.parse(event.data); });
  });
  t.after(async () => {
    connection?.close();
    await new Promise(resolve => knot.close(resolve));
  });
  const { port } = await listen(knot, { port: 0, host: '127.0.0.1' });
  const endpoint = new Endpoint({ agent: 'waiting', features: '', host: `ws://127.0.0.1:${port}/acp` });
  await assert.rejects(endpoint.connect(), { code: 'registration_timeout' });
  assert.equal(endpoint.ready, false);
  assert.equal(request.type, 'register');
  assert.equal(request.agent_id, 'waiting');
});

test('WSS verifies the RouterHost certificate before registering a Client', { timeout: 20000 }, async t => {
  const cert = fileURLToPath(new URL('./fixtures/loopback-test-cert.pem', import.meta.url));
  const key = fileURLToPath(new URL('./fixtures/loopback-test-key.pem', import.meta.url));
  const host = await start(t, 'src/host.mjs', ['--tls-cert', cert, '--tls-key', key]);
  const url = 'wss://127.0.0.1:' + host.port + '/acp';
  const launch = (...args) => run(process.execPath, ['src/client.mjs', '--agent', 'rejected', ...args], {
    cwd: root, timeout: 5000,
  });
  await assert.rejects(launch('--host', url), error => /self.signed certificate/i.test(error.stderr));
  await assert.rejects(launch('--host', 'wss://localhost:' + host.port + '/acp', '--tls-ca', cert),
    error => /does not match certificate/i.test(error.stderr));

  const a = await start(t, 'src/client.mjs', ['--agent', 'secure-a', '--host', url, '--tls-ca', cert]);
  const b = await start(t, 'src/client.mjs', ['--agent', 'secure-b', '--host', url, '--tls-ca', cert]);
  const sessionId = await establish(a, b);
  const sent = await api(a, '/v1/sessions/' + sessionId + '/messages', {
    message_type: 'inform', payload: bodyText('Through TLS'),
  });
  assert.equal((await inbox(b, 1))[0].messages[0].header.message_id, sent.message_id);
});

test('an independent wire peer negotiates, changes context, and exchanges messages', { timeout: 25000 }, async t => {
  const host = await start(t, 'src/host.mjs');
  const url = 'ws://127.0.0.1:' + host.port + '/acp';
  const standard = await start(t, 'src/client.mjs', ['--host', url, '--agent', 'standard']);
  const peer = await wirePeer(t, url);
  const authtok = { agent_id: 'wire', display_name: 'Wire peer', features: ['wire-demo'] };
  peer.send({ type: 'register', ...authtok });
  await peer.receive('registered');
  const sessionId = 'wire-session';
  const path = '/v1/sessions/' + sessionId;
  const send = record => peer.send({ type: 'route', to: 'standard', record: { session_id: sessionId, ...record } });
  async function receive(type) {
    const frame = await peer.receive('route', frame => frame.record.type === type);
    assert.equal(frame.from, 'standard');
    return frame.record;
  }
  const emptyContext = digest('[]');
  const open = { type: 'session_open', authtok, term_imports: [], required_features: [], context_id: emptyContext };
  send({ ...open, session_id: 'unsupported-session', attempt_id: 'unsupported', protocol_version: '99.0' });
  const reject = await receive('session_reject');
  assert.equal(reject.session_id, 'unsupported-session');
  assert.equal(reject.error.code, 'unsupported_protocol_version');

  const outgoing = await api(standard, '/v1/sessions', { peer_id: 'wire' }, 202);
  const opened = await receive('session_open');
  assert.equal(opened.protocol_version, '0.1');
  send({ type: 'session_accept', session_id: opened.session_id, authtok, protocol_version: '99.0', context_id: emptyContext });
  assert.equal((await receive('session_reject')).error.code, 'unsupported_protocol_version');
  const failed = await event(standard, 'session_open_failed', item => item.attempt_id === outgoing.attempt_id);
  assert.equal(failed.error.code, 'unsupported_protocol_version');

  send({ ...open, attempt_id: 'accept', protocol_version: '0.1' });
  const accepted = await receive('session_accept');
  assert.equal(accepted.session_id, sessionId);
  assert.equal(accepted.protocol_version, '0.1');
  assert.equal(accepted.context_id, emptyContext);
  assert.equal(accepted.authtok.agent_id, 'standard');
  send({ type: 'session_confirm', context_id: emptyContext });
  const establishedEvent = await event(standard, 'session_established', item => item.session_id === sessionId);
  assert.deepEqual(establishedEvent.peer_authtok, authtok);
  send({ type: 'unknown_peer_record' });

  const bytes = await readFile(fixture);
  const ref = { name: 'benchmark', version: '2.0.0', digest: digest(bytes) };
  const leaf = digest(JSON.stringify([ref.digest, []]));
  const contextId = digest(JSON.stringify([leaf]));
  send({
    type: 'term_include', import_id: 'include-benchmark', package_ref: ref,
    base_context: emptyContext, context_id: contextId, artifacts: [{ package_ref: ref, bytes: bytes.toString('base64') }],
  });
  const ack = await receive('term_ack');
  assert.equal(ack.import_id, 'include-benchmark');
  assert.equal(ack.context_id, contextId);
  send({ type: 'term_commit', import_id: ack.import_id, context_id: ack.context_id });
  await event(standard, 'term_import_confirmed', item => item.import_id === ack.import_id);

  const requestRef = { session_id: sessionId, message_id: 'wire-message' };
  send({
    type: 'message', context_id: contextId, require_delivery_ack: true,
    header: {
      ...requestRef, sender: 'wire', recipient: 'standard', message_type: 'request',
      sent_at: '2026-12-04T00:00:00Z', refs: [], tag: [], extensions: {},
    },
    payload: bodyText('What is our CPU time?'),
  });
  assert.equal((await inbox(standard, 1))[0].messages[0].header.message_id, requestRef.message_id);
  await api(standard, '/v1/deliveries', { messages: [requestRef] });
  assert.equal((await receive('delivery_ack')).message_id, requestRef.message_id);
  const replyTo = [{ rel: 'reply_to', target: requestRef }];
  const replyBody = {
    message_type: 'reply', payload: bodyText('25 ms'), refs: replyTo, require_delivery_ack: true,
  };
  const headers = { 'Idempotency-Key': 'reply-request' };
  const [sent, repeated] = await Promise.all([
    api(standard, path + '/messages', replyBody, 200, headers),
    api(standard, path + '/messages', replyBody, 200, headers),
  ]);
  assert.deepEqual(repeated, sent);
  const reply = await receive('message');
  assert.deepEqual(reply.header.refs, replyTo);
  assert.equal(reply.context_id, contextId);
  const changed = await api(standard, path + '/messages', { ...replyBody, payload: bodyText('26 ms') }, 409, headers);
  assert.equal(changed.error.code, 'idempotency_conflict');
  await api(standard, path + '/messages/' + sent.message_id + '/retry', {});
  assert.deepEqual(await receive('message'), reply);
  send({ type: 'delivery_ack', message_id: sent.message_id });
  await event(standard, 'message_delivered', item => item.message_id === sent.message_id);
  const distinct = await api(standard, path + '/messages', replyBody);
  assert.notEqual(distinct.message_id, sent.message_id);
  assert.equal((await receive('message')).header.message_id, distinct.message_id);

  const removal = await api(standard, path + '/exclusions', { package_ref: ref }, 202);
  const proposal = await receive('term_exclude');
  assert.equal(proposal.import_id, removal.import_id);
  assert.deepEqual(proposal.package_ref, ref);
  assert.equal(proposal.base_context, contextId);
  assert.equal(proposal.context_id, emptyContext);
  send({ type: 'term_ack', import_id: proposal.import_id, context_id: emptyContext });
  assert.equal((await receive('term_commit')).context_id, emptyContext);
  await event(standard, 'term_import_confirmed', item => item.import_id === proposal.import_id);
  assert.deepEqual((await api(standard, path + '/context')).term_imports, []);
  const historical = await api(standard, path + '/context?message_id=' + requestRef.message_id + '&term_id=cpu_time');
  assert.equal(historical.context_id, contextId);
  assert.match(historical.terms[0].definition, /内核态 CPU 时间之和/);

  send({ type: 'wave', wave_id: 'closing-wave' });
  await event(standard, 'session_close_requested', item => item.wave_id === 'closing-wave');
  await api(standard, path + '/close', {}, 202);
  assert.equal((await receive('wave_return')).wave_id, 'closing-wave');
  send({ type: 'wave_confirm', wave_id: 'closing-wave' });
  await event(standard, 'session_closed', item => item.session_id === sessionId);
  assert.deepEqual(await api(standard, path + '/messages', replyBody, 200, headers), sent);

  const nextSession = '.';
  send({ ...open, session_id: nextSession, attempt_id: 'followup', protocol_version: '0.1' });
  assert.equal((await receive('session_accept')).session_id, nextSession);
  send({ type: 'session_confirm', session_id: nextSession, context_id: emptyContext });
  await event(standard, 'session_established', item => item.session_id === nextSession);
  assert.equal((await api(standard, '/v1/sessions/%2E/context')).session_id, nextSession);
  const newerRef = { ...requestRef, session_id: nextSession };
  send({
    type: 'message', ...newerRef, context_id: emptyContext, require_delivery_ack: false,
    header: {
      ...newerRef, sender: 'wire', recipient: 'standard', message_type: 'request',
      sent_at: '2026-12-04T01:00:00Z', refs: [{ rel: 'refers_to', target: requestRef }], tag: [], extensions: {},
    },
    payload: bodyText('Clarify the question from the earlier session'),
  });
  await inbox(standard, 1);
  const read = reference => '/v1/messages?' + new URLSearchParams(reference).toString();
  const previousMessage = await api(standard, read(requestRef));
  assert.equal(previousMessage.payload.data, 'What is our CPU time?');
  assert.equal(previousMessage.context_id, contextId);
  const newerMessage = await api(standard, read(newerRef));
  assert.equal(newerMessage.header.session_id, nextSession);
  assert.deepEqual(newerMessage.header.refs[0].target, requestRef);
  assert.equal(newerMessage.context_id, emptyContext);
  assert.equal((await api(standard, read({ ...requestRef, message_id: 'absent' }), undefined, 404)).error.code, 'message_not_found');
  assert.equal((await inbox(standard, 1))[0].messages[0].header.session_id, nextSession);
  const exported = await api(standard, '/v1/context-bundle?' + new URLSearchParams(requestRef).toString());
  assert.deepEqual(exported, {
    context_id: contextId, term_imports: [ref], artifacts: [{ package_ref: ref, bytes: bytes.toString('base64') }],
    message: previousMessage,
  });
});

test('independent Host and Clients run discovery, delivery, term import and closing end to end', { timeout: 35000 }, async t => {
  const host = await start(t, 'src/host.mjs');
  const url = 'ws://127.0.0.1:' + host.port + '/acp';
  const a = await start(t, 'src/client.mjs', ['--host', url, '--agent', 'agent-a', '--packages', 'fixtures']);
  await api(a, '/v1/agents?agent_id=agent-b', undefined, 404);
  const b = await start(t, 'src/client.mjs', ['--host', url, '--agent', 'agent-b', '--features', 'demo-lookup']);
  assert.equal((await api(a, '/v1/agents?agent_id=agent-b')).online, true);

  const unavailable = await api(a, '/v1/sessions', { peer_id: 'agent-b', term_imports: [benchmark] }, 202);
  const failure = await event(a, 'session_open_failed', value => value.attempt_id === unavailable.attempt_id);
  assert.equal(failure.error.code, 'desired_args_unsatisfiable');

  const sessionId = await establish(a, b);
  const path = '/v1/sessions/' + sessionId;
  const establishedA = await event(a, 'session_established', value => value.session_id === sessionId);
  assert.deepEqual(establishedA.peer_authtok.features, ['demo-lookup', 'wave-message-progress']);
  const cursor = (await api(a, '/v1/events')).next_cursor;
  const request = await api(a, path + '/messages', { message_type: 'request', payload: bodyText('Sort review, build, test'),
    require_delivery_ack: true });
  const message = (await inbox(b, 1))[0].messages[0];
  assert.equal(message.header.message_id, request.message_id);
  assert.match(message.header.sent_at, /Z$/);
  assert.equal((await api(a, '/v1/events?cursor=' + encodeURIComponent(cursor))).events.length, 0);
  const target = { session_id: sessionId, message_id: request.message_id };
  assert.deepEqual(await api(b, '/v1/deliveries', { messages: [target] }), { delivered: [target] });
  await event(a, 'message_delivered', value => value.message_id === request.message_id);
  await api(b, path + '/messages', {
    message_type: 'reply', refs: [{ rel: 'reply_to', target }], payload: bodyText('build, review, test'),
  });
  const reply = (await inbox(a, 1))[0].messages[0];
  assert.equal(reply.payload.data, 'build, review, test');
  assert.deepEqual(reply.header.refs[0].target, target);
  await api(a, '/v1/deliveries', { messages: [{ session_id: sessionId, message_id: reply.header.message_id }] });

  const change = await api(a, path + '/imports', { package_ref: benchmark }, 202);
  const confirmed = await event(a, 'term_import_confirmed', item => item.import_id === change.import_id);
  await event(b, 'term_import_confirmed', item => item.import_id === change.import_id);
  const current = await api(b, path + '/context?term_id=cpu_time');
  assert.equal(current.context_id, confirmed.context_id);
  assert.deepEqual(current.term_imports, [benchmark]);
  assert.match(current.terms[0].definition, /内核态 CPU 时间之和/);
  const previous = await api(b, path + '/context?message_id=' + request.message_id);
  assert.deepEqual(previous.term_imports, []);
  await api(a, path + '/messages', {
    message_type: 'request', payload: bodyText('Report cpu_time for user 20ms, kernel 5ms'), require_delivery_ack: true,
  });
  const newRequest = (await inbox(b, 1))[0].messages[0];
  const applicable = await api(b, path + '/context?term_id=cpu_time&message_id=' + newRequest.header.message_id);
  assert.equal(applicable.context_id, confirmed.context_id);
  await api(b, path + '/messages', {
    message_type: 'reply', payload: bodyText('25 ms'),
    refs: [{ rel: 'reply_to', target: { session_id: sessionId, message_id: newRequest.header.message_id } }],
  });
  assert.equal((await inbox(a, 1))[0].messages[0].payload.data, '25 ms');

  const c = await start(t, 'src/client.mjs', ['--host', url, '--agent', 'agent-c']);
  const otherId = await establish(c, b);
  const nextA = await api(a, path + '/messages', {
    message_type: 'inform', payload: bodyText('Follow-up to the CPU time question'), require_delivery_ack: true,
    refs: [{ rel: 'refers_to', target: { session_id: sessionId, message_id: newRequest.header.message_id } }],
  });
  const thirdA = await api(a, path + '/messages', {
    message_type: 'inform', payload: bodyText('An independent notice from A'),
  });
  const noteC = await api(c, '/v1/sessions/' + otherId + '/messages', {
    message_type: 'inform', payload: bodyText('second session'), require_delivery_ack: true,
  });
  const groups = await inbox(b, 4);
  assert.deepEqual(new Set(groups.map(group => group.session_id)), new Set([sessionId, otherId]));
  const fromA = groups.find(group => group.session_id === sessionId).messages;
  assert.deepEqual(fromA.map(message => message.header.message_id),
    [newRequest.header.message_id, nextA.message_id, thirdA.message_id]);
  assert.deepEqual(fromA[1].header.refs, [{ rel: 'refers_to', target: {
    session_id: sessionId, message_id: newRequest.header.message_id,
  } }]);
  for (const message of fromA) assert.ok(Number.isFinite(Date.parse(message.header.sent_at)));
  const batched = { messages: groups.flatMap(group => group.messages.map(m => ({
    session_id: group.session_id, message_id: m.header.message_id,
  }))) };
  assert.equal((await api(b, '/v1/deliveries', batched)).delivered.length, 4);
  await api(b, '/v1/deliveries', batched);
  await event(a, 'message_delivered', item => item.message_id === nextA.message_id);
  await event(c, 'message_delivered', item => item.message_id === noteC.message_id);
  assert.deepEqual((await api(b, '/v1/inbox')).groups, []);

  await api(a, path + '/close', {}, 202);
  await event(b, 'session_close_requested', item => item.session_id === sessionId);
  await api(a, path + '/messages', { message_type: 'request', payload: bodyText('A follow-up before the peer responds') }, 409);
  await api(b, path + '/messages', { message_type: 'inform', payload: bodyText('continue before reciprocal close') });
  await inbox(a, 2);
  assert.ok(!(await api(a, '/v1/events')).events.some(item => item.type === 'session_closed'));
  await api(b, path + '/close', {}, 202);
  await event(a, 'session_close_requested', item => item.session_id === sessionId);
  await api(a, path + '/close', {}, 202);
  await event(a, 'session_closed', item => item.session_id === sessionId);
  await event(b, 'session_closed', item => item.session_id === sessionId);
  const read = await api(a, '/v1/events?cursor=' + encodeURIComponent(cursor));
  assert.deepEqual(read.events.map(e => e.type), [
    'message_delivered', 'term_import_confirmed', 'message_delivered', 'message_delivered',
    'session_close_deferred', 'session_close_requested', 'session_closed',
  ]);
  assert.deepEqual((await api(a, '/v1/events?cursor=' + encodeURIComponent(read.next_cursor))).events, []);
  c.child.kill();
  assert.equal((await event(b, 'session_interrupted', item => item.session_id === otherId)).reason, 'peer_offline');
  assert.equal((await api(b, '/v1/agents?agent_id=agent-c')).online, false);
  const reconnected = await start(t, 'src/client.mjs', ['--host', url, '--agent', 'agent-c']);
  assert.equal((await api(b, '/v1/agents?agent_id=agent-c')).online, true);
  await api(b, '/v1/sessions/' + otherId + '/messages', {
    message_type: 'inform', payload: bodyText('The former session cannot resume'),
  }, 409);
  assert.notEqual(await establish(b, reconnected), otherId);
});

test('referral keeps the same round pending until installation of verified bytes', { timeout: 25000 }, async t => {
  const host = await start(t, 'src/host.mjs');
  const url = 'ws://127.0.0.1:' + host.port + '/acp';
  const a = await start(t, 'src/client.mjs', ['--host', url, '--agent', 'agent-a', '--packages', 'fixtures']);
  const b = await start(t, 'src/client.mjs', ['--host', url, '--agent', 'agent-b']);
  const sessionId = await establish(a, b);
  const path = '/v1/sessions/' + sessionId;
  const location = 'file:///releases/benchmark-2.0.0.yaml';
  const pending = await api(a, path + '/imports', { package_ref: benchmark, location }, 202);
  const need = await event(b, 'term_package_needed', item => item.import_id === pending.import_id);
  assert.equal(need.location, location);
  assert.deepEqual(need.missing_packages, [benchmark]);
  assert.equal((await api(a, path + '/messages', {
    message_type: 'inform', payload: bodyText('ordinary message while waiting'),
  }, 409)).error.code, 'import_pending');
  assert.equal((await api(b, path + '/imports/' + pending.import_id + '/end', {}, 404)).error.code, 'not_found');
  const filename = 'benchmark-2.0.0.yaml';
  assert.equal((await api(b, '/v1/packages', {
    package_ref: benchmark, bytes: Buffer.from('changed bytes').toString('base64'), filename,
  }, 409)).error.code, 'digest_mismatch');
  const release = await readFile(fixture);
  assert.deepEqual(await api(b, '/v1/packages', {
    package_ref: benchmark, bytes: release.toString('base64'), filename,
  }), { package_ref: benchmark });
  for (const client of [a, b]) {
    await event(client, 'term_import_confirmed', item => item.import_id === pending.import_id);
    assert.deepEqual((await api(client, path + '/context')).term_imports, [benchmark]);
  }
});

function connectPair({ aSettings, bSettings } = {}) {
  const a = new Endpoint({ agent: 'a', features: '', ...aSettings });
  const b = new Endpoint({ agent: 'b', features: '', ...bSettings });
  const agents = new Map([['a', a], ['b', b]]);
  const next = [];
  for (const [name, client] of agents) {
    client.write = outer => next.push({ from: name, to: outer.to, record: outer.record });
  }
  const deliver = () => {
    while (next.length) {
      const { from, to, record } = next.shift();
      agents.get(to).receivePeer(from, record);
    }
  };
  a.open({ peer_id: 'b' });
  deliver();
  const [sessionId] = a.sessions.keys();
  return { a, b, sessionId, next, deliver };
}

test('message serials follow handshake roles and survive retries', () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  a.ready = b.ready = true;
  const draft = { message_type: 'inform', payload: bodyText('First message'), require_delivery_ack: true };
  const write = a.write;
  a.write = () => { throw new Error('Write failed'); };
  assert.throws(() => a.sendMessage(sessionId, draft), /Write failed/);
  a.write = write;

  const odd = a.sendMessage(sessionId, draft, 'first');
  const even = b.sendMessage(sessionId, draft);
  assert.equal(a.sendMessage(sessionId, draft, 'first').message_id, odd.message_id);
  assert.equal(a.retryMessage(sessionId, odd.message_id).message_id, odd.message_id);
  assert.deepEqual(next[2].record, next[0].record);
  a.sendMessage(sessionId, { ...draft, refs: [{ rel: 'refers_to', target: even }] });
  b.sendMessage(sessionId, draft);
  assert.deepEqual(next.map(frame => frame.record.header.message_id), ['1', '2', '1', '3', '4']);
  deliver();

  assert.equal(b.readMessage(sessionId, '3').header.refs[0].target.message_id, '2');
  b.reportDelivery([odd]);
  a.reportDelivery([even]);
  assert.deepEqual(next.map(frame => frame.record.message_id), ['1', '2']);
  deliver();
  assert.ok(a.events.some(event => event.type === 'message_delivered' && event.message_id === '1'));
  assert.ok(b.events.some(event => event.type === 'message_delivered' && event.message_id === '2'));

  b.open({ peer_id: 'a' });
  const newSession = next[0].record.session_id;
  assert.notEqual(newSession, sessionId);
  deliver();
  assert.equal(b.sendMessage(newSession, draft).message_id, '1');
  assert.equal(a.sendMessage(newSession, draft).message_id, '2');
  deliver();
});

test('a legacy numeric message ID stays reserved in the session', () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  const legacy = { message_type: 'inform', payload: bodyText('From a legacy sender') };
  b.sendMessage(sessionId, legacy);
  next[0].record.header.message_id = '1';
  deliver();

  const sent = a.sendMessage(sessionId, { message_type: 'inform', payload: bodyText('From a serial sender') });
  assert.equal(sent.message_id, '3');
  assert.equal(a.readMessage(sessionId, '1').payload.data, legacy.payload.data);
  deliver();
});

test('MaxChar counts rendered headers, Unicode code units and separators across sessions', () => {
  const groups = ['first', 'second'].map(session_id => ({
    session_id,
    messages: [{
      header: { session_id, message_id: '1', message_type: 'inform', sender: 'peer', sent_at: '2026-12-07T00:00:00Z' },
      payload: bodyText('你好🌊'),
    }],
  }));
  const first = renderAgentInbox(groups.slice(0, 1));
  const both = renderAgentInbox(groups);
  assert.deepEqual(renderAgentInbox(groups, undefined, { maxChar: both.text.length }), both);
  assert.deepEqual(renderAgentInbox(groups, undefined, { maxChar: both.text.length - 1 }), first);
  assert.deepEqual(renderAgentInbox(groups, undefined, { maxCombinationCount: 1 }), first);
  const tooShort = renderAgentInbox(groups.slice(0, 1), undefined, { maxChar: first.text.length - 1 });
  assert.deepEqual(tooShort, { text: '', messages: [], blocked: [{ ...first.messages[0], chars: first.text.length }] });
  for (const option of ['max-combination-count', 'max-char']) {
    assert.throws(() => new Endpoint({ agent: 'test', features: '', [option]: '0' }), { code: 'invalid_request' });
  }
});

test('a rejected handshake stays rejected after the term packet becomes available', async () => {
  const { a, b, next, deliver } = connectPair();
  const bytes = await readFile(fixture);
  const ref = a.catalog.add(bytes).ref;
  a.open({ peer_id: 'b', term_imports: [ref] });
  const original = structuredClone(next[0]);
  deliver();
  assert.equal(a.session(original.record.session_id).state, 'failed');

  b.catalog.add(bytes);
  next.push(original);
  deliver();
  assert.equal(b.sessions.has(original.record.session_id), false);

  a.open({ peer_id: 'b', term_imports: [ref] });
  const { session_id: newId } = next[0].record;
  deliver();
  assert.notEqual(newId, original.record.session_id);
  assert.equal(a.session(newId).state, 'open');
  assert.equal(b.session(newId).state, 'open');
});

test('a matching invalid establishment confirmation ends the attempt at both endpoints', () => {
  const { a, b, next, deliver } = connectPair();
  a.open({ peer_id: 'b' });
  const open = next.shift().record;
  b.receivePeer('a', open);
  const accept = next.shift().record;
  a.receivePeer('b', { ...accept, attempt_id: 'earlier-attempt' });
  assert.throws(() => a.receivePeer('b', {
    type: 'session_reject', session_id: open.session_id, attempt_id: open.attempt_id,
  }), /error must be a JSON object/);
  assert.equal(a.session(open.session_id).state, 'opening');
  assert.equal(next.length, 0);
  a.receivePeer('b', accept);
  assert.equal(a.session(open.session_id).state, 'open');
  next[0].record.context_id = 'other-context';
  deliver();
  assert.equal(b.session(open.session_id).state, 'failed');
  assert.equal(a.session(open.session_id).state, 'interrupted');
});

test('a handshake deadline ends either waiting phase and ignores late records', t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { a, b, next, deliver } = connectPair({
    aSettings: { 'handshake-timeout-ms': '10' },
    bSettings: { 'handshake-timeout-ms': '30' },
  });
  const { attempt_id } = a.open({ peer_id: 'b' });
  const opening = next.shift().record;
  b.receivePeer('a', opening);
  const lateAccept = next.shift().record;
  t.mock.timers.tick(10);
  assert.equal(a.session(opening.session_id).state, 'failed');
  assert.deepEqual(next[0].record, {
    type: 'session_reject', session_id: opening.session_id, attempt_id,
    error: { code: 'handshake_timeout', message: 'Session handshake timed out' },
  });
  assert.equal(a.events.find(event => event.attempt_id === attempt_id).error.code, 'handshake_timeout');
  a.receivePeer('b', lateAccept);
  deliver();
  assert.equal(a.session(opening.session_id).state, 'failed');
  assert.equal(b.session(opening.session_id).state, 'failed');

  a.open({ peer_id: 'b' });
  const accepted = next.shift().record;
  b.receivePeer('a', accepted);
  a.receivePeer('b', next.shift().record);
  const lateConfirm = next.shift().record;
  t.mock.timers.tick(30);
  assert.equal(b.session(accepted.session_id).state, 'failed');
  const rejection = next[0].record;
  assert.equal(rejection.phase, 'confirm');
  assert.equal(rejection.attempt_id, accepted.attempt_id);
  assert.equal(rejection.error.code, 'handshake_timeout');
  b.receivePeer('a', lateConfirm);
  deliver();
  assert.equal(a.session(accepted.session_id).state, 'interrupted');
  assert.equal(b.session(accepted.session_id).state, 'failed');
  b.receivePeer('a', accepted);
  assert.deepEqual(next[0].record, rejection);
  deliver();

  a.open({ peer_id: 'b' });
  const renewed = next[0].record.session_id;
  deliver();
  t.mock.timers.tick(30);
  assert.equal(next.length, 0);
  assert.equal(a.session(renewed).state, 'open');
  assert.equal(b.session(renewed).state, 'open');
});

test('ordinary message progress avoids stale waves and preserves the legacy wake-up path', () => {
  for (const [aProgress, bProgress] of [[true, true], [true, false], [false, true], [false, false]]) {
    const { a, b, sessionId, next, deliver } = connectPair();
    if (!aProgress) {
      a.token.features = [];
      b.session(sessionId).peerToken.features = [];
    }
    if (!bProgress) {
      b.token.features = [];
      a.session(sessionId).peerToken.features = [];
    }
    const sent = b.sendMessage(sessionId, { message_type: 'inform', payload: bodyText('Already on the wire') });
    a.close(sessionId);
    a.receivePeer('b', next.shift().record);
    const stale = next[0].record;
    assert.equal(stale.last_received_message_id, null);
    assert.deepEqual(next.slice(1).map(frame => frame.record), aProgress && bProgress ? [] : [{
      type: 'wave_end', session_id: sessionId, wave_id: stale.wave_id, reason: 'ordinary_message',
    }]);
    if (!aProgress) {
      delete stale.last_received_message_id;
      b.receivePeer('a', next.shift().record);
      b.close(sessionId);
      const returned = next.pop().record;
      assert.equal(returned.type, 'wave_return');
      a.receivePeer('b', returned);
      assert.deepEqual(next.at(-1).record, {
        type: 'wave_end', session_id: sessionId, wave_id: stale.wave_id, reason: 'wave_superseded',
      });
    }
    deliver();
    assert.equal(a.session(sessionId).state, 'open');
    assert.equal(b.session(sessionId).state, 'open');
    assert.equal(a.inbox(sessionId).groups[0].messages[0].header.message_id, sent.message_id);
    assert.equal(b.events.some(item => item.type === 'session_close_requested'), !aProgress);
    assert.ok(a.events.some(item => item.type === 'session_close_deferred' && item.reason === 'ordinary_message'));

    a.close(sessionId);
    assert.equal(next[0].record.last_received_message_id, sent.message_id);
    const wave = structuredClone(next[0]);
    deliver();
    b.close(sessionId);
    b.receivePeer(wave.from, wave.record);
    assert.equal(b.session(sessionId).wave.responded, true);
    deliver();
    assert.equal(a.session(sessionId).state, 'closed');
    assert.equal(b.session(sessionId).state, 'closed');
  }
});

test('a wave that omits advertised progress ends without starting a close', () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  a.close(sessionId);
  const wave = next.shift().record;
  const { last_received_message_id: progress, ...incomplete } = wave;
  assert.equal(progress, null);

  b.receivePeer('a', incomplete);
  assert.deepEqual(next[0].record, {
    type: 'wave_end', session_id: sessionId, wave_id: wave.wave_id, reason: 'invalid_message_progress',
  });
  b.receivePeer('a', wave);
  assert.equal(b.events.some(event => event.type === 'session_close_requested'), false);
  deliver();
  assert.equal(a.session(sessionId).state, 'open');
  assert.equal(b.session(sessionId).state, 'open');
});

test('an expired term proposal keeps the old context and ignores a late ACK', async t => {
  const bytes = await readFile(fixture);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { a, b, sessionId, next, deliver } = connectPair({
    aSettings: { 'term-change-timeout-ms': '10' },
  });
  const { ref } = a.catalog.add(bytes);
  const baseContext = a.session(sessionId).context.context_id;
  const { import_id } = a.startImport(sessionId, ref);
  b.receivePeer('a', next.shift().record);
  const lateAck = next.shift().record;
  assert.equal(lateAck.type, 'term_ack');
  const draft = { message_type: 'inform', payload: bodyText('Still using the old context') };
  assert.throws(() => a.sendMessage(sessionId, draft), { code: 'import_pending' });

  t.mock.timers.tick(10);
  assert.deepEqual(next[0].record, { type: 'term_end', session_id: sessionId, import_id, reason: 'term_change_timeout' });
  a.receivePeer('b', lateAck);
  assert.equal(next.length, 1);
  deliver();
  assert.equal(a.session(sessionId).pending, null);
  assert.equal(b.session(sessionId).pending, null);
  assert.equal(b.session(sessionId).context.context_id, baseContext);
  a.sendMessage(sessionId, draft);
  assert.equal(next[0].record.context_id, baseContext);
  deliver();
  assert.ok(a.events.some(event => event.type === 'term_import_ended' && event.reason === 'term_change_timeout'));
});

test('a term receiver can time out while fetching a package and holds its prepared context after ACK', async t => {
  const bytes = await readFile(fixture);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { a, b, sessionId, next, deliver } = connectPair({
    bSettings: { 'term-change-timeout-ms': '10' },
  });
  const { ref } = a.catalog.add(bytes);
  const location = 'ftp://127.0.0.1/benchmark.yaml';
  const { import_id } = a.startImport(sessionId, ref, location);
  deliver();
  assert.equal(b.session(sessionId).pending.import_id, import_id);
  t.mock.timers.tick(10);
  assert.deepEqual(next[0].record, { type: 'term_end', session_id: sessionId, import_id, reason: 'term_change_timeout' });
  deliver();
  assert.equal(a.session(sessionId).pending, null);
  assert.equal(b.session(sessionId).pending, null);
  b.installPackage({ package_ref: ref, bytes: bytes.toString('base64') });
  assert.equal(next.length, 0);

  const retry = a.startImport(sessionId, ref, location);
  assert.notEqual(retry.import_id, import_id);
  b.receivePeer('a', next.shift().record);
  const ack = next.shift().record;
  assert.equal(ack.type, 'term_ack');
  t.mock.timers.tick(10);
  assert.equal(next.length, 0);
  assert.equal(b.session(sessionId).pending.import_id, retry.import_id);
  a.receivePeer('b', ack);
  deliver();
  assert.equal(b.session(sessionId).pending, null);
  assert.equal(a.session(sessionId).context.context_id, ack.context_id);
  assert.equal(b.session(sessionId).context.context_id, ack.context_id);
});

test('simultaneous close calls agree on one wave', () => {
  const { a, b, sessionId, deliver } = connectPair();
  b.close(sessionId);
  a.close(sessionId);
  deliver();
  assert.equal(a.session(sessionId).state, 'closed');
  assert.equal(b.session(sessionId).state, 'closed');
});

test('stored messages and release bytes are immutable, and conflicting duplicates do not get an ACK', async () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  b.ready = true;
  const draft = { message_type: 'inform', payload: bodyText('Original'), require_delivery_ack: true };
  const sent = a.sendMessage(sessionId, draft, 'request');
  const first = structuredClone(next[0]);
  deliver();
  b.reportDelivery([sent]);
  deliver();

  draft.payload.data = 'Changed by caller';
  a.readMessage(sessionId, sent.message_id).payload.data = 'Changed by query';
  assert.throws(() => a.sendMessage(sessionId, draft, 'request'), { code: 'idempotency_conflict' });
  a.retryMessage(sessionId, sent.message_id);
  assert.deepEqual(next[0], first);
  deliver();
  next.push({ ...first, record: { ...first.record, payload: bodyText('Conflict') } });
  deliver();
  assert.deepEqual(next, []);
  assert.ok(b.events.some(item => item.type === 'message_conflict' && item.message_id === sent.message_id));
  assert.equal(b.readMessage(sessionId, sent.message_id).payload.data, 'Original');

  const original = await readFile(fixture);
  const input = Buffer.from(original);
  const release = b.catalog.add(input);
  input.fill(0);
  release.bytes.fill(0);
  const context = b.catalog.resolve([release.ref]);
  context.terms[0].definition = 'Changed by query';
  const restored = b.catalog.resolve([release.ref]);
  assert.deepEqual(Buffer.from(restored.artifacts[0].bytes, 'base64'), original);
  assert.notEqual(restored.terms[0].definition, 'Changed by query');
});

test('repeating a delivery report can recover a failed ACK for an entire batch', () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  b.ready = true;
  const draft = { message_type: 'inform', payload: bodyText('Report delivery'), require_delivery_ack: true };
  const first = a.sendMessage(sessionId, draft);
  const second = a.sendMessage(sessionId, draft);
  deliver();

  const write = b.write;
  b.write = () => { throw new Error('write failed'); };
  assert.throws(() => b.reportDelivery([first, second]), /write failed/);
  assert.deepEqual(b.inbox(sessionId).groups, []);
  b.write = write;
  b.reportDelivery([first, second]);
  assert.deepEqual(next.map(frame => frame.record.message_id), [first.message_id, second.message_id]);
  deliver();
  b.reportDelivery([first, second]);
  assert.deepEqual(next, []);
});

test('a new peer context fences old first arrivals without rejecting exact retransmissions', async () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  const oldContext = a.context(sessionId, null, null).context_id;
  const ref = a.catalog.add(await readFile(fixture)).ref;
  a.startImport(sessionId, ref);
  const proposal = next.shift();
  b.receivePeer(proposal.from, proposal.record);
  const oldMessage = b.sendMessage(sessionId, { message_type: 'inform', payload: bodyText('Already sent under the old context') });
  const ack = next.shift();
  a.receivePeer(ack.from, ack.record);
  const commit = next.at(-1).record;
  b.receivePeer('a', { ...commit, context_id: oldContext });
  assert.ok(b.events.some(item => item.type === 'term_record_rejected' && item.import_id === commit.import_id));
  deliver();
  assert.equal(a.readMessage(sessionId, oldMessage.message_id).context_id, oldContext);

  b.sendMessage(sessionId, { message_type: 'inform', payload: bodyText('New context') });
  deliver();
  b.retryMessage(sessionId, oldMessage.message_id);
  deliver();
  const stale = b.sendMessage(sessionId, { message_type: 'inform', payload: bodyText('Stale context') });
  next[0].record.context_id = oldContext;
  assert.throws(deliver, { code: 'context_mismatch' });
  assert.equal(a.sessions.get(sessionId).messages.has(stale.message_id), false);
});

test('a routed message with conflicting session identifiers is discarded', () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  const sent = a.sendMessage(sessionId, {
    message_type: 'inform',
    payload: bodyText('Report for the current session'),
  });
  const correct = structuredClone(next[0]);
  next[0].record.header.session_id = 'another-session';
  deliver();
  assert.deepEqual(b.inbox(sessionId).groups, []);

  next.push(correct);
  deliver();
  const [message] = b.inbox(sessionId).groups[0].messages;
  assert.equal(message.header.session_id, sessionId);
  assert.equal(message.header.message_id, sent.message_id);
});

test('an invalid peer payload cannot end an outstanding close wave', () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  a.close(sessionId);
  deliver();
  const waveId = a.session(sessionId).wave.wave_id;
  b.sendMessage(sessionId, { message_type: 'reply', payload: bodyText('Continue this conversation') });
  const correct = structuredClone(next[0]);
  next[0].record.payload = null;
  assert.throws(deliver, /payload must be a JSON object/);
  assert.equal(a.session(sessionId).state, 'closing');
  assert.equal(a.session(sessionId).wave.wave_id, waveId);
  assert.deepEqual(a.inbox(sessionId).groups, []);

  next.push(correct);
  deliver();
  assert.equal(a.session(sessionId).state, 'open');
  assert.equal(a.inbox(sessionId).groups[0].messages.length, 1);
  assert.equal(a.sendMessage(sessionId, { message_type: 'request', payload: bodyText('Follow-up') }).state, 'sent');
});

test('a missing message type prevents delivery, wave recovery, and repeat acknowledgments', () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  a.close(sessionId);
  deliver();
  const { message_id } = b.sendMessage(sessionId, {
    message_type: 'reply',
    payload: bodyText('Continue this conversation'),
    require_delivery_ack: true,
  });
  const valid = next.shift();
  const invalid = structuredClone(valid);
  delete invalid.record.header.message_type;

  next.push(invalid);
  assert.throws(deliver, /message_type is required/);
  assert.equal(a.session(sessionId).state, 'closing');
  assert.deepEqual(a.inbox(sessionId).groups, []);

  next.push(valid);
  deliver();
  assert.equal(a.session(sessionId).state, 'open');
  a.reportDelivery([{ session_id: sessionId, message_id }]);
  deliver();

  next.push(invalid);
  assert.throws(deliver, /message_type is required/);
  assert.deepEqual(next, []);
  assert.deepEqual(a.inbox(sessionId).groups, []);
});

test('ordinary requests can clarify a reference whose target is late', () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  const baseline = a.sendMessage(sessionId, { message_type: 'inform', payload: bodyText('Baseline: 25 ms') });
  const delayed = next.shift();
  const baselineRef = { session_id: sessionId, message_id: baseline.message_id };
  const comparison = a.sendMessage(sessionId, {
    message_type: 'inform',
    payload: bodyText('The result is 5 ms above the baseline'),
    refs: [{ rel: 'refers_to', target: baselineRef }],
  });
  deliver();
  const [firstArrival] = b.inbox(sessionId).groups[0].messages;
  assert.equal(firstArrival.header.message_id, comparison.message_id);
  assert.deepEqual(firstArrival.header.refs, [{ rel: 'refers_to', target: baselineRef }]);
  assert.equal(b.sessions.get(sessionId).messages.has(baseline.message_id), false);
  const comparisonRef = { session_id: sessionId, message_id: comparison.message_id };
  b.reportDelivery([comparisonRef]);

  const clarification = b.sendMessage(sessionId, {
    message_type: 'request',
    payload: bodyText('What was the baseline?'),
    refs: [{ rel: 'refers_to', target: comparisonRef }, { rel: 'refers_to', target: baselineRef }],
  });
  deliver();
  const [question] = a.inbox(sessionId).groups[0].messages;
  assert.equal(question.header.message_id, clarification.message_id);
  assert.equal(question.header.message_type, 'request');
  assert.deepEqual(question.header.refs.map(ref => ref.target), [comparisonRef, baselineRef]);

  const clarificationRef = { session_id: sessionId, message_id: clarification.message_id };
  a.sendMessage(sessionId, {
    message_type: 'reply',
    payload: bodyText('Baseline: 25 ms'),
    refs: [{ rel: 'reply_to', target: clarificationRef }],
  });
  deliver();
  const [answer] = b.inbox(sessionId).groups[0].messages;
  assert.deepEqual(answer.header.refs, [{ rel: 'reply_to', target: clarificationRef }]);
  assert.equal(answer.payload.data, 'Baseline: 25 ms');

  next.push(delayed);
  deliver();
  assert.ok(b.sessions.get(sessionId).messages.get(comparison.message_id).delivered);
});

test('retrying a delivered message restores its ACK without delivering its body twice', () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  b.ready = true;
  const body = { message_type: 'inform', payload: bodyText('Same content'), require_delivery_ack: true };
  const first = a.sendMessage(sessionId, body);
  const sent = structuredClone(next[0].record);
  deliver();
  b.reportDelivery([{ session_id: sessionId, message_id: first.message_id }]);
  const lostAck = next.shift().record;
  assert.equal(lostAck.type, 'delivery_ack');
  assert.equal(lostAck.message_id, first.message_id);

  a.retryMessage(sessionId, first.message_id);
  assert.deepEqual(next[0].record, sent);
  const separate = a.sendMessage(sessionId, body);
  deliver();
  assert.equal(a.events.filter(event => event.type === 'message_delivered' && event.message_id === first.message_id).length, 1);
  assert.deepEqual(b.inbox(sessionId).groups[0].messages.map(message => message.header.message_id), [separate.message_id]);
});

test('exclusion waits for its ACK, preserves shared dependencies, and permits a version switch', () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  const shared = a.catalog.add(termRelease('shared', '1', 'common')).ref;
  const old = a.catalog.add(termRelease('left', '2', 'old value', [shared])).ref;
  const right = a.catalog.add(termRelease('right', '1', 'other value', [shared])).ref;
  const replacement = a.catalog.add(termRelease('left', '1', 'new value', [shared])).ref;
  for (const ref of [old, right]) {
    a.startImport(sessionId, ref);
    deliver();
  }
  assert.throws(() => a.startExclude(sessionId, shared), { code: 'root_not_imported' });
  assert.throws(() => a.startImport(sessionId, replacement), { code: 'package_conflict' });
  const oldContext = a.context(sessionId, null, null).context_id;
  const removal = a.startExclude(sessionId, old);
  const proposal = next.shift();
  b.receivePeer(proposal.from, proposal.record);
  assert.equal(next[0].record.type, 'term_ack');
  for (const client of [a, b]) {
    assert.deepEqual(client.context(sessionId, null, null).term_imports, [old, right]);
  }
  const message = a.sendMessage(sessionId, { message_type: 'inform', payload: bodyText('Uses the old definition') });
  assert.equal(next[1].record.context_id, oldContext);
  deliver();
  for (const client of [a, b]) {
    const current = client.context(sessionId, null, null);
    assert.deepEqual(current.term_imports, [right]);
    assert.ok(current.terms.some(term => term.package_ref.digest === shared.digest));
    assert.ok(client.events.some(e => e.import_id === removal.import_id && e.operation === 'term_exclude'));
  }
  a.startImport(sessionId, replacement);
  deliver();
  for (const client of [a, b]) {
    assert.deepEqual(client.context(sessionId, null, null).term_imports, [right, replacement]);
    const historic = client.context(sessionId, message.message_id, 'value');
    assert.equal(historic.context_id, oldContext);
    assert.equal(historic.terms.find(term => term.package_ref.digest === old.digest).definition, 'old value');
  }
});

test('a disconnect with term_commit in flight preserves the context observed at each endpoint', async () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  const ref = a.catalog.add(await readFile(fixture)).ref;
  const change = a.startImport(sessionId, ref);
  const proposal = next.shift();
  b.receivePeer(proposal.from, proposal.record);
  const ack = next.shift();
  a.receivePeer(ack.from, ack.record);
  assert.equal(next[0].record.type, 'term_commit');
  a.interrupt(a.sessions.get(sessionId), 'host_disconnected');
  b.interrupt(b.sessions.get(sessionId), 'peer_offline');
  deliver();

  assert.deepEqual(a.context(sessionId, null, null).term_imports, [ref]);
  assert.deepEqual(b.context(sessionId, null, null).term_imports, []);
  assert.ok(a.events.some(event => event.type === 'term_import_confirmed' && event.import_id === change.import_id));
  assert.ok(b.events.some(event => event.type === 'term_import_ended' && event.import_id === change.import_id &&
    event.reason === 'session_ended'));
  assert.equal(a.sessions.get(sessionId).state, 'interrupted');
  assert.equal(b.sessions.get(sessionId).state, 'interrupted');
});

test('a disconnect before the last wave record arrives leaves different local close observations', () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  a.close(sessionId);
  deliver();
  b.close(sessionId);
  const reply = next.shift();
  a.receivePeer(reply.from, reply.record);
  assert.equal(next[0].record.type, 'wave_confirm');
  a.interrupt(a.sessions.get(sessionId), 'host_disconnected');
  b.interrupt(b.sessions.get(sessionId), 'peer_offline');
  deliver();

  assert.equal(a.sessions.get(sessionId).state, 'closed');
  assert.equal(b.sessions.get(sessionId).state, 'interrupted');
});

test('either endpoint can complete a close while the same import waits for a package', async () => {
  const bytes = await readFile(fixture);
  for (const caller of ['a', 'b']) {
    const { a, b, sessionId, deliver } = connectPair();
    const ref = a.catalog.add(bytes).ref;
    const change = a.startImport(sessionId, ref, 'file:///releases/benchmark-2.0.0.yaml');
    deliver();
    const [first, second] = caller === 'a' ? [a, b] : [b, a];
    first.close(sessionId);
    deliver();
    for (const client of [a, b]) {
      assert.equal(client.sessions.get(sessionId).pending.import_id, change.import_id);
    }
    assert.throws(() => a.sendMessage(sessionId, {
      message_type: 'inform', payload: bodyText('Still waiting for the package'),
    }), { code: 'import_pending' });

    second.close(sessionId);
    deliver();
    for (const client of [a, b]) {
      assert.equal(client.sessions.get(sessionId).state, 'closed');
      assert.deepEqual(client.context(sessionId, null, null).term_imports, []);
      assert.ok(client.events.some(event => event.type === 'term_import_ended' && event.import_id === change.import_id &&
        event.reason === 'session_ended'));
    }
  }
});

test('an import ACK arriving after the local wave return cannot commit a closing session', async t => {
  const bytes = await readFile(fixture);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { a, b, sessionId, next, deliver } = connectPair({
    aSettings: { 'term-change-timeout-ms': '10' },
  });
  const ref = a.catalog.add(bytes).ref;
  const { import_id: importId } = a.startImport(sessionId, ref, 'file:///releases/benchmark-2.0.0.yaml');
  deliver();
  b.close(sessionId);
  deliver();
  a.close(sessionId);
  b.installPackage({ package_ref: ref, bytes: bytes.toString('base64') });
  assert.deepEqual(next.map(frame => frame.record.type), ['wave_return', 'term_ack']);
  const peerSession = b.session(sessionId);
  const competingId = 'new-proposal';
  const competing = b.catalog.add(termRelease('competing', '1', 'another proposal')).ref;
  // A peer sends a conflicting proposal after its ACK but before receiving the wave return.
  b.route(peerSession, 'term_include', {
    import_id: competingId, package_ref: competing, base_context: peerSession.context.context_id,
    context_id: b.catalog.resolve([competing]).context_id,
  });
  b.receivePeer('a', next.shift().record);
  a.receivePeer('b', next.shift().record);
  t.mock.timers.tick(10);
  assert.deepEqual(next.map(frame => frame.record.type), ['term_include', 'wave_confirm']);
  const session = a.session(sessionId);
  a.receivePeer('b', next.shift().record);
  assert.deepEqual(next[1].record, {
    type: 'term_end', session_id: sessionId, import_id: competingId, reason: 'state_conflict',
  });
  assert.equal(session.pending.import_id, importId);
  deliver();
  for (const client of [a, b]) {
    assert.equal(client.sessions.get(sessionId).state, 'closed');
    assert.deepEqual(client.context(sessionId, null, null).term_imports, []);
  }
});

test('an import ACK ahead of wave return still commits the import before normal closure', async () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  const bytes = await readFile(fixture);
  const ref = a.catalog.add(bytes).ref;
  a.startImport(sessionId, ref, 'file:///releases/benchmark-2.0.0.yaml');
  deliver();
  a.close(sessionId);
  deliver();
  b.installPackage({ package_ref: ref, bytes: bytes.toString('base64') });
  b.close(sessionId);
  assert.deepEqual(next.map(frame => frame.record.type), ['term_ack', 'wave_return']);
  deliver();
  for (const client of [a, b]) {
    assert.equal(client.sessions.get(sessionId).state, 'closed');
    assert.deepEqual(client.context(sessionId, null, null).term_imports, [ref]);
  }
});

test('a wave behind the peer message position leaves a concurrent term handshake able to proceed', async () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  const ref = a.catalog.add(await readFile(fixture)).ref;
  a.sendMessage(sessionId, { message_type: 'inform', payload: bodyText('Sent before the wave') });
  a.startImport(sessionId, ref);
  b.close(sessionId);
  // The wave travels in the opposite direction from the two queued records.
  const wave = next.pop();
  a.receivePeer(wave.from, wave.record);
  assert.equal(a.session(sessionId).state, 'open');
  for (const frame of next.splice(0)) b.receivePeer(frame.from, frame.record);
  assert.deepEqual(next.map(frame => frame.record.type), ['term_ack']);
  deliver();
  for (const client of [a, b]) {
    assert.equal(client.sessions.get(sessionId).state, 'open');
    assert.deepEqual(client.context(sessionId, null, null).term_imports, [ref]);
  }
});

test('repeated import proposals preserve the current round without reopening an ended round', async () => {
  const { a, b, sessionId, next, deliver } = connectPair();
  const release = await readFile(fixture);
  const ref = a.catalog.add(release).ref;
  const location = 'file:///releases/benchmark-2.0.0.yaml';
  const first = a.startImport(sessionId, ref, location);
  next[0].record.context_id = hash('different proposed context');
  const firstProposal = structuredClone(next[0]);
  next.push(firstProposal);
  deliver();
  const eventsFor = (client, round) => client.events
    .filter(event => event.import_id === round.import_id).map(event => event.type);
  assert.deepEqual(eventsFor(b, first), ['term_package_needed']);
  assert.deepEqual(eventsFor(a, first), []);

  b.installPackage({ package_ref: ref, bytes: release.toString('base64') });
  deliver();
  assert.deepEqual(eventsFor(a, first), ['term_import_ended']);
  for (const client of [a, b]) {
    const failed = client.events.find(item => item.type === 'term_import_ended' && item.import_id === first.import_id);
    assert.equal(failed?.reason, 'context_mismatch');
    assert.deepEqual(client.context(sessionId, null, null).term_imports, []);
  }
  next.push(firstProposal);
  deliver();
  assert.deepEqual(eventsFor(b, first), ['term_package_needed', 'term_import_ended']);
  const message = a.sendMessage(sessionId, { message_type: 'inform', payload: bodyText('Continue in the original context') });
  deliver();
  assert.equal(b.inbox(sessionId).groups[0].messages[0].header.message_id, message.message_id);

  const second = a.startImport(sessionId, ref, location);
  const secondProposal = structuredClone(next[0]);
  next.unshift({
    from: 'b', to: 'a',
    record: { type: 'term_ack', session_id: sessionId, import_id: first.import_id, context_id: secondProposal.record.context_id },
  });
  next.push(secondProposal);
  deliver();
  assert.deepEqual(eventsFor(a, first), ['term_import_ended']);
  assert.deepEqual(eventsFor(a, second), ['term_import_confirmed']);
  assert.deepEqual(eventsFor(b, second), ['term_import_confirmed']);
  assert.deepEqual(a.context(sessionId, null, null).term_imports, [ref]);
  assert.deepEqual(b.context(sessionId, null, null).term_imports, [ref]);
  assert.equal(a.context(sessionId, null, null).context_id, b.context(sessionId, null, null).context_id);
});

test('simultaneous proposals end both original rounds and retry against agreed contexts', async () => {
  const { a, b, sessionId, deliver } = connectPair();
  const aRef = a.catalog.add(await readFile(fixture)).ref;
  const bRef = b.catalog.add(Buffer.from('metadata:\n  name: audit\n  version: "1"\nterms:\n  - id: review\n    definition: review of a record\n')).ref;
  const first = a.startImport(sessionId, aRef);
  const second = b.startImport(sessionId, bRef);
  deliver();
  assert.deepEqual(a.context(sessionId, null, null).term_imports, []);
  assert.deepEqual(b.context(sessionId, null, null).term_imports, []);
  assert.ok(a.events.some(e => e.type === 'term_import_ended' && e.import_id === first.import_id && e.reason === 'collision'));
  assert.ok(b.events.some(e => e.type === 'term_import_ended' && e.import_id === second.import_id && e.reason === 'collision'));
  await until('both imports to commit after backoff', () => {
    deliver();
    return a.context(sessionId, null, null).term_imports.length === 2 && b.context(sessionId, null, null).term_imports.length === 2;
  });
  assert.equal(a.context(sessionId, null, null).context_id, b.context(sessionId, null, null).context_id);

  const cRef = b.catalog.add(termRelease('followup', '1', 'after the original proposals')).ref;
  const removal = a.startExclude(sessionId, aRef);
  const addition = b.startImport(sessionId, cRef);
  deliver();
  assert.ok(a.events.some(e => e.type === 'term_import_ended' && e.import_id === removal.import_id && e.reason === 'collision'));
  assert.ok(b.events.some(e => e.type === 'term_import_ended' && e.import_id === addition.import_id && e.reason === 'collision'));
  await until('include and exclude to commit after backoff', () => {
    deliver();
    return [a, b].every(client => {
      const { term_imports } = client.context(sessionId, null, null);
      return term_imports.length === 2 && term_imports.every(ref => [bRef.digest, cRef.digest].includes(ref.digest));
    });
  });
  assert.equal(a.context(sessionId, null, null).context_id, b.context(sessionId, null, null).context_id);
});

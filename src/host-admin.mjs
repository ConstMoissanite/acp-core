import { open, readFile, rename, unlink } from 'node:fs/promises';
import { Problem, array, conflict, id, invalid, object, readBody, text } from './shared.mjs';

function agentIds(value) {
  return [...new Set(array(value, 'agent_ids').map(agent => text(agent, 'agent_id')))];
}

function wakeAllowed(value) {
  if (typeof value !== 'boolean') throw invalid('wake_allowed must be boolean');
  return value;
}

function normalizePolicy(value) {
  const policy = object(value, 'policy');
  const registration = object(policy.registration, 'registration');
  if (registration.mode !== 'open' && registration.mode !== 'allowlist') throw invalid('Unknown registration mode');
  const groups = array(policy.groups, 'groups').map(item => {
    const group = object(item, 'group');
    return {
      name: text(group.name, 'group name'), agent_ids: agentIds(group.agent_ids),
      ...(group.wake_allowed === undefined ? {} : { wake_allowed: wakeAllowed(group.wake_allowed) }),
    };
  });
  if (new Set(groups.map(group => group.name)).size !== groups.length) throw invalid('Group names must be unique');
  const wakeOverrides = array(policy.wake_overrides ?? [], 'wake_overrides').map(item => {
    const override = object(item, 'wake override');
    return { agent_id: text(override.agent_id, 'agent_id'), wake_allowed: wakeAllowed(override.wake_allowed) };
  });
  if (new Set(wakeOverrides.map(item => item.agent_id)).size !== wakeOverrides.length) throw invalid('Wake override Agent IDs must be unique');
  return {
    registration: { mode: registration.mode, agent_ids: agentIds(registration.agent_ids) }, groups,
    ...(wakeOverrides.length ? { wake_overrides: wakeOverrides } : {}),
  };
}

export async function loadPolicy(file) {
  let policy = { registration: { mode: 'open', agent_ids: [] }, groups: [] };
  if (file) {
    const source = await readFile(file, 'utf8').catch(error => {
      if (error.code === 'ENOENT') return null;
      throw error;
    });
    if (source !== null) policy = normalizePolicy(JSON.parse(source.replace(/^\uFEFF/, '')));
  }
  let revision = id();
  let busy = false;
  const snapshot = () => ({ revision, policy, persistent: Boolean(file) });

  return {
    snapshot,
    permitsRegistration(agentId) {
      return policy.registration.mode === 'open' || policy.registration.agent_ids.includes(agentId);
    },
    wakeRule(group, agentId) {
      const override = policy.wake_overrides?.find(item => item.agent_id === agentId);
      if (override) return { allowed: override.wake_allowed, source: 'agent' };
      const rule = policy.groups.find(item => item.name === group)?.wake_allowed;
      return rule === undefined ? { allowed: true, source: 'default' } : { allowed: rule, source: 'group' };
    },
    async update(value) {
      const input = object(value, 'request');
      if (busy || input.revision !== revision) throw conflict('Policy changed. Reload the current policy.', 'policy_conflict');
      const next = normalizePolicy(input.policy);
      if (file) {
        busy = true;
        const temp = file + '.' + id();
        let created = false;
        try {
          const handle = await open(temp, 'wx');
          created = true;
          try {
            await handle.writeFile(JSON.stringify(next, null, 2) + '\n');
          } finally {
            await handle.close();
          }
          await rename(temp, file);
        } finally {
          if (created) await unlink(temp).catch(() => {});
          busy = false;
        }
      }
      policy = next;
      revision = id();
      return snapshot();
    },
  };
}

export async function createHostAdmin(policy, { agents, overview, recordActivity }, scheme) {
  const assets = new Map(await Promise.all([
    ['/panel', 'index.html', 'text/html; charset=utf-8'],
    ['/panel/panel.css', 'panel.css', 'text/css; charset=utf-8'],
    ['/panel/panel.js', 'panel.js', 'text/javascript; charset=utf-8'],
  ].map(async ([path, file, contentType]) => [path, {
    contentType, body: await readFile(new URL('../panel/' + file, import.meta.url)),
    headers: { 'content-security-policy': "default-src 'self'; frame-ancestors 'none'", 'cache-control': 'no-cache' },
  }])));

  return async (request, path, address) => {
    const asset = assets.get(path);
    if (!asset && !['/v1/admin/agents', '/v1/admin/policy', '/v1/admin/overview'].includes(path)) return undefined;
    const ip = address.address.includes(':') ? `[${address.address}]` : address.address;
    const authorities = [ip, 'localhost'].map(host => new URL(`${scheme}://${host}:${address.port}`).host);
    const authority = request.headers.host;
    if (!authorities.includes(authority)) throw new Problem(421, 'invalid_admin_address', 'Use the local RouterHost address');
    const origin = request.headers.origin;
    if (origin && origin !== `${scheme}://${authority}`) throw new Problem(403, 'invalid_admin_origin', 'Use the RouterHost Panel origin');

    if (request.method === 'GET') {
      if (asset) return asset;
      const body = path === '/v1/admin/overview' ? {
        knot: { address: address.address, port: address.port, scheme },
        policy: policy.snapshot(),
        ...overview(),
      } : path === '/v1/admin/agents' ? { agents: agents() } : policy.snapshot();
      return { body, headers: { 'cache-control': 'no-store' } };
    }
    if (path === '/v1/admin/policy' && request.method === 'PUT') {
      if (request.headers['content-type']?.split(';')[0] !== 'application/json') {
        throw new Problem(415, 'expected_json', 'Policy updates use application/json');
      }
      const body = await policy.update(await readBody(request));
      recordActivity('policy_updated');
      return { body, headers: { 'cache-control': 'no-store' } };
    }
    throw new Problem(405, 'method_not_allowed', 'Unsupported Host management operation');
  };
}

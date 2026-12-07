const byId = id => document.getElementById(id);
const fields = byId('policy-fields');
const groupEditor = byId('groups');
const groupFilter = byId('group-filter');
let snapshot;
let overview;
let selectedAgent;
let agentRowsSignature;
let detailSignature;
let activitySignature;
let cleanDraft;
let updating = false;
let refreshing = false;

const timeFormat = new Intl.DateTimeFormat('zh-CN', {
  month: 'numeric', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
});
const formatTime = value => timeFormat.format(new Date(value));
const lines = value => value.split(/\r?\n/).filter(line => line.length > 0);
const agentStates = { online: '在线', wakeable: '离线可唤起', offline: '离线不可唤起' };
const agentState = agent => agent.online ? 'online' : agent.wakeable ? 'wakeable' : 'offline';
const wakeSources = { agent: 'Agent 覆盖', group: '所属组', default: '默认策略' };
const eventTypes = {
  agent_online: ['connection', 'Agent 上线'],
  agent_offline: ['connection', 'Agent 离线'],
  companion_connected: ['connection', '协端登记'],
  companion_disconnected: ['connection', '协端断开'],
  wake_requested: ['wake', '唤起请求'],
  route_failed: ['route', '转发失败'],
  policy_updated: ['policy', '策略已保存'],
};
const outcomes = {
  online: '目标已在线', forwarded: '已转交协端', denied: '策略拒绝',
  unavailable: '目标不可唤起', peer_offline: '对端不可用',
  agent_not_found: '目标未登记', route_denied: '转发被拒绝',
  path_unreachable: 'Knot 路径不可达', record_too_large: '记录超过链路大小上限',
};

function node(tag, value, className) {
  const element = document.createElement(tag);
  if (value !== undefined) element.textContent = value;
  if (className) element.className = className;
  return element;
}

async function api(path, options) {
  const response = await fetch('/v1/admin/' + path, { signal: AbortSignal.timeout(5000), ...options });
  const data = await response.json();
  if (!response.ok) {
    throw Object.assign(new Error(data.error?.message ?? String(response.status)), { code: data.error?.code });
  }
  return data;
}

function renderAgentDetail(agent, groups) {
  const signature = JSON.stringify([agent, groups]);
  if (detailSignature === signature) return;
  detailSignature = signature;
  const detail = byId('agent-detail');
  detail.hidden = !agent;
  detail.replaceChildren();
  if (!agent) return;

  const facts = node('dl', undefined, 'facts');
  for (const [label, value] of [
    ['管理分组', groups.join('、') || '未分组'],
    ['唤起组', agent.wake_group ?? '未登记'],
    ['新注册', agent.registration_allowed ? '允许' : '策略拒绝'],
    ['唤起协端', agent.companion_online ? '已连接' : '未连接'],
    ['唤起策略', (agent.wake_allowed ? '允许' : '禁止') + ' · ' + wakeSources[agent.wake_policy_source]],
    ['最近接入变化', agent.connection_changed_at ? formatTime(agent.connection_changed_at) : '尚无 Endpoint 接入记录'],
  ]) facts.append(node('dt', label), node('dd', value));

  detail.append(node('h3', agent.display_name), facts);
  if (!agent.registration_allowed && !/[\r\n]/.test(agent.agent_id)) {
    const add = node('button', '加入草稿允许名单');
    add.type = 'button';
    add.addEventListener('click', () => {
      if (!snapshot || updating) return;
      if (byId('mode').value !== 'allowlist') {
        byId('mode').focus();
        showStatus('当前草稿已允许显式注册。');
        return;
      }
      const allowed = byId('allowed');
      allowed.value = [...new Set([...lines(allowed.value), agent.agent_id])].join('\n');
      updateDraft();
      allowed.focus();
    });
    detail.append(add);
  }
}

function renderAgents() {
  if (!overview) return;
  const { agents, policy: { policy: { groups } } } = overview;
  const query = byId('agent-search').value.trim().toLocaleLowerCase();
  const state = byId('status-filter').value;
  const group = groups.find(group => group.name === groupFilter.value);
  const matches = agents.filter(agent =>
    (!state || agentState(agent) === state) &&
    (!groupFilter.value || agent.wake_group === groupFilter.value || group?.agent_ids.includes(agent.agent_id)) &&
    (!query || [agent.agent_id, agent.display_name].some(value => value.toLocaleLowerCase().includes(query))));
  const selection = matches.find(agent => agent.agent_id === selectedAgent);
  const signature = JSON.stringify([selectedAgent, matches]);
  byId('agent-count').textContent = matches.length + ' / ' + agents.length;
  renderAgentDetail(selection, selection ? groups.filter(group => group.agent_ids.includes(selectedAgent)).map(group => group.name) : []);
  if (agentRowsSignature === signature) return;
  agentRowsSignature = signature;

  const focusedId = byId('agents').contains(document.activeElement) ? document.activeElement.dataset.agentId : undefined;
  const rows = matches.map(agent => {
    const row = node('li');
    const button = node('button', undefined, 'agent-row');
    const name = node('span', undefined, 'row-name');
    const status = agentState(agent);
    name.append(node('strong', agent.display_name), node('code', agent.agent_id, 'muted'));
    button.type = 'button';
    button.dataset.agentId = agent.agent_id;
    button.setAttribute('aria-pressed', String(agent.agent_id === selectedAgent));
    button.setAttribute('aria-controls', 'agent-detail');
    button.append(name, node('span', agentStates[status], 'status ' + status));
    button.addEventListener('click', () => {
      selectedAgent = selectedAgent === agent.agent_id ? undefined : agent.agent_id;
      renderAgents();
    });
    row.append(button);
    return row;
  });
  byId('agents').replaceChildren(...(rows.length ? rows : [node('li', agents.length ? '没有匹配的 Agent。' : '暂无注册记录。', 'empty')]));
  if (focusedId) rows.find(row => row.firstChild.dataset.agentId === focusedId)?.firstChild.focus({ preventScroll: true });
}

function renderActivity() {
  if (!overview) return;
  const category = byId('activity-filter').value;
  const events = overview.activity.filter(event => {
    const item = eventTypes[event.type];
    return item && (!category || item[0] === category);
  });
  const signature = JSON.stringify(events);
  if (activitySignature === signature) return;
  activitySignature = signature;
  const rows = events.map(event => {
    const row = node('li', undefined, 'event');
    const time = node('time', formatTime(event.at), 'muted');
    time.dateTime = event.at;
    const description = node('div', undefined, 'event-description');
    description.append(node('strong', eventTypes[event.type][1]));
    if (event.agent_id) {
      description.append(node('code', event.from ? event.from + ' → ' + event.agent_id : event.agent_id));
    }
    if (event.outcome || event.wake_group) description.append(node('span', outcomes[event.outcome] ?? event.wake_group, 'muted'));
    row.append(time, description);
    return row;
  });
  byId('activity').replaceChildren(...(rows.length ? rows : [node('li', '暂无此类事件。', 'empty')]));
}

function renderOverview() {
  const { agents, knot, started_at: startedAt, policy: { policy: { groups } } } = overview;
  const counts = { online: 0, wakeable: 0, offline: 0 };
  for (const agent of agents) counts[agentState(agent)]++;
  const address = knot.address.includes(':') ? '[' + knot.address + ']' : knot.address;
  byId('knot-address').textContent = knot.scheme + '://' + address + ':' + knot.port;
  byId('knot-started').textContent = '启动于 ' + formatTime(startedAt);
  byId('count-registered').textContent = agents.length;
  byId('count-online').textContent = counts.online;
  byId('count-wakeable').textContent = counts.wakeable;
  byId('count-unavailable').textContent = counts.offline;
  const groupNames = [...new Set([...groups.map(group => group.name), ...agents.flatMap(agent => agent.wake_group ?? [])])].sort();
  const current = Array.from(groupFilter.options).slice(1).map(option => option.value);
  if (JSON.stringify(current) !== JSON.stringify(groupNames)) {
    const selection = groupFilter.value;
    groupFilter.replaceChildren(new Option('所有分组', ''), ...groupNames.map(name => new Option(name, name)));
    if (groupNames.includes(selection)) groupFilter.value = selection;
  }
  renderAgents();
  renderActivity();
}

async function refreshOverview() {
  if (refreshing) return;
  refreshing = true;
  const status = byId('connection');
  try {
    overview = await api('overview');
    renderOverview();
    if (status.textContent !== '已连接') status.textContent = '已连接';
    status.dataset.state = 'online';
    status.title = '最近刷新 ' + formatTime(new Date());
  } catch (error) {
    status.textContent = overview ? '刷新失败，显示上次状态' : '连接失败';
    status.dataset.state = 'error';
    status.title = error.message;
  } finally {
    refreshing = false;
  }
}

function showStatus(message, error = false) {
  const status = byId('policy-status');
  status.textContent = message;
  status.className = error ? 'error' : '';
}

function labeled(label, field) {
  const wrapper = node('label', undefined, 'field');
  wrapper.append(node('span', label), field);
  return wrapper;
}

function addGroup(group = { name: '', agent_ids: [] }) {
  const row = node('div', undefined, 'group');
  const name = node('input', undefined, 'group-name');
  name.required = true;
  name.value = group.name;
  const members = node('textarea', undefined, 'group-ids');
  members.rows = 3;
  members.spellcheck = false;
  members.value = group.agent_ids.join('\n');
  const wake = node('select', undefined, 'group-wake');
  wake.append(new Option('默认允许', ''), new Option('允许', 'true'), new Option('禁止', 'false'));
  wake.value = group.wake_allowed === undefined ? '' : String(group.wake_allowed);
  const remove = node('button', '移除分组');
  remove.type = 'button';
  remove.addEventListener('click', () => {
    row.remove();
    updateDraft();
  });
  row.append(labeled('分组名称', name), labeled('成员 Agent ID（每行一个）', members), labeled('组唤起策略', wake), remove);
  groupEditor.append(row);
  return name;
}

function toggleAllowlist() {
  byId('allowed-field').hidden = byId('mode').value !== 'allowlist';
}

function showPolicy(data) {
  snapshot = data;
  const { registration, groups, wake_overrides = [] } = data.policy;
  byId('mode').value = registration.mode;
  byId('allowed').value = registration.agent_ids.join('\n');
  byId('wake-allow').value = wake_overrides.filter(item => item.wake_allowed).map(item => item.agent_id).join('\n');
  byId('wake-deny').value = wake_overrides.filter(item => !item.wake_allowed).map(item => item.agent_id).join('\n');
  toggleAllowlist();
  groupEditor.replaceChildren();
  for (const group of groups) addGroup(group);
  byId('persistence').textContent = data.persistent ? '保存到策略文件' : '仅保存到当前进程';
  cleanDraft = JSON.stringify(readDraft());
  updateDraft();
}

async function loadPolicy() {
  if (updating) return;
  if (draftChanged() && !window.confirm('放弃尚未保存的策略修改？')) return;
  updating = true;
  fields.disabled = true;
  try {
    showPolicy(await api('policy'));
    showStatus('');
  } catch (error) {
    showStatus(error.message, true);
  } finally {
    fields.disabled = !snapshot;
    updating = false;
  }
}

function readDraft() {
  return {
    registration: { mode: byId('mode').value, agent_ids: lines(byId('allowed').value) },
    groups: Array.from(groupEditor.children, row => {
      const wake = row.querySelector('.group-wake').value;
      return {
        name: row.querySelector('.group-name').value.trim(), agent_ids: lines(row.querySelector('.group-ids').value),
        ...(wake ? { wake_allowed: wake === 'true' } : {}),
      };
    }),
    wake_overrides: [
      ...lines(byId('wake-allow').value).map(agent_id => ({ agent_id, wake_allowed: true })),
      ...lines(byId('wake-deny').value).map(agent_id => ({ agent_id, wake_allowed: false })),
    ],
  };
}

function draftChanged() {
  return Boolean(snapshot) && JSON.stringify(readDraft()) !== cleanDraft;
}

function updateDraft() {
  const changed = draftChanged();
  byId('save-policy').disabled = !changed;
  byId('draft-status').textContent = changed ? '有未保存的策略修改' : '';
}

byId('policy').addEventListener('submit', async event => {
  event.preventDefault();
  if (!snapshot || updating || !draftChanged()) return;
  const policy = readDraft();
  updating = true;
  fields.disabled = true;
  try {
    showPolicy(await api('policy', {
      method: 'PUT', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ revision: snapshot.revision, policy }),
    }));
    showStatus('Knot 策略已保存。');
    refreshOverview();
  } catch (error) {
    showStatus(error.code === 'policy_conflict' ? 'Knot 策略已更新。草稿仍在，请先保留修改再重读策略。' : error.message, true);
  } finally {
    fields.disabled = false;
    updating = false;
  }
});

byId('refresh').addEventListener('click', refreshOverview);
byId('reload-policy').addEventListener('click', loadPolicy);
byId('mode').addEventListener('change', toggleAllowlist);
byId('policy').addEventListener('input', updateDraft);
byId('add-group').addEventListener('click', () => {
  addGroup().focus();
  updateDraft();
});
byId('agent-search').addEventListener('input', renderAgents);
byId('status-filter').addEventListener('change', renderAgents);
groupFilter.addEventListener('change', renderAgents);
byId('activity-filter').addEventListener('change', renderActivity);
window.addEventListener('beforeunload', event => {
  if (draftChanged()) {
    event.preventDefault();
    event.returnValue = '';
  }
});
refreshOverview();
loadPolicy();
setInterval(refreshOverview, 3000);

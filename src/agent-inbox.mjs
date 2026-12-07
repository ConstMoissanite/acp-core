const boundary = '<ACP MSG>';
const lineBreak = /[\r\n\u2028\u2029]/u;
const tokenDelimiters = /[\s,:()[\]"\\]/u;

function quoted(value) {
  return JSON.stringify(value).replace(/[\u2028\u2029]/g, char => char === '\u2028' ? '\\u2028' : '\\u2029');
}

function field(value, delimiters = lineBreak) {
  if (typeof value !== 'string' || value.length === 0) return '?';
  return delimiters.test(value) ? quoted(value) : value;
}

function targetText({ session_id, message_id }) {
  return `${field(session_id, tokenDelimiters)}::${field(message_id, tokenDelimiters)}`;
}

function renderMessage({ header, payload }) {
  const refs = Array.isArray(header.refs) ? header.refs : [];
  const references = refs.filter(ref => typeof ref?.target?.session_id === 'string' &&
    typeof ref.target.message_id === 'string').map(({ rel, target }) => {
    const mark = targetText(target);
    return rel === 'refers_to' ? mark : `${field(rel, tokenDelimiters)}(${mark})`;
  });
  const tags = Array.isArray(header.tag) ? header.tag.filter(label => typeof label === 'string') : [];
  const lines = [
    `${boundary}${field(header.session_id, tokenDelimiters)} ${field(header.message_id, tokenDelimiters)}`,
    `Type:${field(header.message_type)}`,
    `From:${field(header.sender)}`,
    `Time:${field(header.sent_at)}`,
    `Refs:[${references.join(', ')}]`,
  ];
  if (tags.length) lines.push(`Tags:[${tags.map(tag => field(tag, tokenDelimiters)).join(', ')}]`);
  const body = payload.media_type === 'text/plain' && typeof payload.data === 'string'
    ? payload.data
    : `[${field(payload.media_type)}] ${JSON.stringify(payload.data ?? null)}`;
  lines.push('', body.replace(/^\\*<ACP MSG>/gm, start => '\\' + start));
  return lines.join('\n');
}

export function renderAgentInbox(groups, limitPerSession = Infinity, { maxCombinationCount = Infinity, maxChar = Infinity } = {}) {
  const messages = [];
  const rendered = [];
  const blocked = [];
  let chars = 0;
  batch: for (const { session_id, messages: pending } of groups) {
    let count = 0;
    for (const message of pending) {
      if (count >= limitPerSession) break;
      const ref = { session_id, message_id: message.header.message_id };
      const block = renderMessage(message);
      if (block.length > maxChar) {
        blocked.push({ ...ref, chars: block.length });
        break;
      }
      const addedChars = block.length + (rendered.length === 0 ? 0 : 2);
      if (chars + addedChars > maxChar) break batch;
      messages.push(ref);
      rendered.push(block);
      chars += addedChars;
      count += 1;
      if (messages.length >= maxCombinationCount) break batch;
    }
  }
  const batchView = { text: rendered.join('\n\n'), messages };
  if (blocked.length > 0) batchView.blocked = blocked;
  return batchView;
}

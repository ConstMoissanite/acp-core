import { array, invalid, object, text } from './shared.mjs';

const supportedMessageTypes = new Set(['request', 'reply', 'assign', 'inform']);
const timestampPattern = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/;

export function messageRef(value) {
  object(value, 'message reference');
  return {
    session_id: text(value.session_id, 'session_id'),
    message_id: text(value.message_id, 'message_id'),
  };
}

export function messagePayload(value) {
  const payload = object(value, 'payload');
  text(payload.media_type, 'payload.media_type');
  if (!Object.hasOwn(payload, 'data')) throw invalid('payload.data is required');
  if (payload.media_type === 'text/plain' && typeof payload.data !== 'string') {
    throw invalid('text/plain payload.data must be a string');
  }
  return payload;
}

function messageReferences(value) {
  return array(value, 'refs').map(ref => {
    object(ref, 'reference');
    return { rel: text(ref.rel, 'refs.rel'), target: messageRef(ref.target) };
  });
}

function messageTags(value) {
  return array(value, 'tag').map(label => text(label, 'tag item'));
}

export function validateMessageHeader(header) {
  text(header.message_type, 'message_type');
  const sentAt = text(header.sent_at, 'sent_at');
  const calendarDate = sentAt.slice(0, 10);
  const day = new Date(calendarDate + 'T00:00:00Z');
  if (!timestampPattern.test(sentAt) || !Number.isFinite(Date.parse(sentAt)) ||
      !Number.isFinite(day.valueOf()) || day.toISOString().slice(0, 10) !== calendarDate) {
    throw invalid('sent_at must be an ISO timestamp with a time offset');
  }
  if (header.refs !== undefined) messageReferences(header.refs);
  if (header.tag !== undefined) messageTags(header.tag);
  if (header.extensions !== undefined) object(header.extensions, 'extensions');
}

export class PackageBuilder {
  constructor(agentId) {
    this.agentId = agentId;
  }

  buildMessage(session, draft, message_id) {
    const message_type = text(draft.message_type, 'message_type');
    if (!supportedMessageTypes.has(message_type)) throw invalid('Unsupported message_type');
    const payload = messagePayload(draft.payload);
    const refs = messageReferences(draft.refs ?? []);
    const tag = messageTags(draft.tag ?? []);
    const extensions = object(draft.extensions ?? {}, 'extensions');
    const require_delivery_ack = draft.require_delivery_ack ?? false;
    if (typeof require_delivery_ack !== 'boolean') throw invalid('require_delivery_ack must be boolean');

    const header = {
      session_id: session.session_id,
      message_id,
      sender: this.agentId,
      recipient: session.peer_id,
      message_type,
      sent_at: new Date().toISOString(),
      refs,
      tag,
      extensions,
    };
    return { message: { header, payload }, require_delivery_ack };
  }
}

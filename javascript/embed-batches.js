// An embed@1 batch of any size: the inputs are split into calls whose
// encoding fits one IPC frame, sent in order, and their vectors joined.
import {encodeEmbedRequest} from './js/abstraction/inference/api/index.mjs';
import {frameBytes} from './message-lists.js';

function fits(request, inputs, frame) {
  try { return encodeEmbedRequest({...request, inputs}).length <= frame; }
  catch (error) { if (error?.word === 'encoded_size' || error?.word === 'bad_value') return false; throw error; }
}

/** The inputs of request in groups, each a call within one frame. */
export function embedGroups(request, frame = frameBytes) {
  const groups = [];
  let group = [];
  for (const input of request.inputs) {
    if (group.length && !fits(request, [...group, input], frame)) { groups.push(group); group = []; }
    group.push(input);
  }
  if (group.length) groups.push(group);
  return groups;
}

/** Embeddings for every input of request through client.embed, one call per
 * frame-sized group. A group that does not complete ends the batch with its
 * reply; completed replies join their vectors in input order and sum usage
 * and cost. */
export async function embedAll(client, request, frame = frameBytes) {
  const groups = embedGroups(request, frame);
  if (groups.length < 2) return client.embed(request);
  let joined = null;
  for (const inputs of groups) {
    const reply = await client.embed({...request, inputs});
    if (reply.outcome !== 'completed') return reply;
    if (!joined) { joined = {...reply, vectors: [...reply.vectors], usage: {...reply.usage}, cost: reply.cost ? {...reply.cost} : reply.cost}; continue; }
    joined.vectors.push(...reply.vectors);
    for (const key of ['input', 'output', 'cached']) joined.usage[key] += reply.usage[key];
    if (joined.cost && reply.cost && joined.cost.currency === reply.cost.currency) joined.cost.micros += reply.cost.micros;
    else joined.cost = undefined;
  }
  return joined;
}

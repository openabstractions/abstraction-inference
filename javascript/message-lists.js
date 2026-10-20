// A chat@4 request of any size (inference INF-V7). A request whose encoding
// fits one IPC frame travels inline, encoded once. A larger one names its
// tools by stored tool lists, keeps its newest messages and options inline
// and names its older messages by stored message lists: runs of whole messages cut from the oldest, each
// closing when the next message would take its encoding past one frame, so
// earlier turns keep their digests. A part larger than a frame is stored on
// its own and named by ChatInputPart.digest. Storage gets only what Missing
// reports the store lacks, through content-writer@1 in 64 KiB appends.
import {createHash, randomBytes} from 'node:crypto';
import {encodeRequestV4 as encodeStart} from './js/abstraction/inference/api/index.mjs';
import {encodeChatMessageAt as encodeMessage, encodeChatToolAt as encodeTool} from './js/abstraction/inference/api/internal.mjs';
import {ipcDefaultMaxFrame} from './js/abstraction/ipc/constants/index.mjs';

export const frameBytes = ipcDefaultMaxFrame;
const appendBytes = 65536;
// Uploads in flight per request. Measured on 24 lists of 1 MiB: 1 took 9 s,
// 2 took 5 to 7 s, 4 took 2.5 to 3.6 s; 8 gained little and met the store's
// staging room.
const uploadsAtOnce = 4;
const missingBatch = 256;
const ENC = new TextEncoder();

// While cutting, the generated encoder refuses only what no cut can carry,
// such as one message past the largest encoding it writes; that refusal
// reads as a request that cannot travel. The whole request's first encoding
// keeps its refusal, which names a field the caller set wrong, and refusals
// from decoding a store's answer keep their own error.
function encoding(encode) {
  return (...args) => {
    try { return encode(...args); }
    catch (error) {
      if (error?.word) throw new RequestCannotTravel(`the encoder refused it: ${error.word}`, error);
      throw error;
    }
  };
}
const encodeRequestV4 = encoding(encodeStart);
const encodeChatMessageAt = encoding(encodeMessage);
const encodeChatToolAt = encoding(encodeTool);


/** A request that cannot travel: the runtime or store lacks stored text, the
 * upload was refused, or the inline remainder still exceeds one frame. Its
 * code reads as an undispatched frame refusal, which a caller reports as the
 * host's context overflow. */
export class RequestCannotTravel extends Error {
  constructor(why, cause) {
    super(`OpenAbstractions: this chat request cannot travel (${why})`, cause ? {cause} : undefined);
    this.name = 'RequestCannotTravel';
    this.code = 'frame_too_large';
    this.transferred = 0;
    this.why = why;
  }
}

/** The store did not answer as it should: unavailable, busy, or with an
 * answer that could not be read. `word` is what it answered. Nothing about
 * the request is wrong: the same request travels when the store answers, and
 * its code reads as a busy runtime, which a caller tries again as its own
 * deadline allows. */
export class StoreUnavailable extends Error {
  constructor(word, cause) {
    super(`OpenAbstractions: the content store did not answer (${word})`, cause ? {cause} : undefined);
    this.name = 'StoreUnavailable';
    this.code = 'request_busy';
    this.transferred = 0;
    this.word = word;
  }
}

// What a store outcome other than success means. unsupported, too_large and
// invalid say no store takes this request. busy, unavailable, gap,
// out_of_order and incomplete say the store did not answer
// this time, as does a dropped connection. Every other word, and every
// other error a store call throws, is a refusal of its own.
const lastingWords = new Set(['unsupported', 'too_large', 'invalid']);
const passingWords = new Set(['busy', 'unavailable', 'gap', 'out_of_order', 'incomplete']);
// The native connector's Disconnected, IoError and OpenIoError statuses.
const droppedStatuses = new Set([2, 3, 10]);
function storeRefused(call, word, cause) {
  if (lastingWords.has(word)) return new RequestCannotTravel(`${call} ${word}`, cause);
  if (passingWords.has(word)) return new StoreUnavailable(word, cause);
  return new StoreRefused(word, cause);
}

// The word a failed store call carries: its typed code or refusal word.
function storeWord(error) { return String(error?.code ?? error?.word ?? error?.status ?? 'failed'); }

// A store call that threw: a dropped connection passes; an older runtime
// takes no lists; anything else is a refusal of its own.
function storeThrew(error) {
  if (olderRuntime(error)) return new RequestCannotTravel('the runtime takes chat@3 only', error);
  for (let current = error, depth = 0; current && depth < 8; current = current.cause, depth += 1) {
    if (typeof current.status === 'number' && 'transferred' in current) {
      return droppedStatuses.has(current.status) ? new StoreUnavailable('disconnected', error) : new StoreRefused(storeWord(current), error);
    }
  }
  return new StoreRefused(storeWord(error), error);
}

/** The store refused this request for a reason trying again does not
 * change: a stored text unknown again after a full upload, an upload that
 * mismatched twice, a runtime that did not prove itself, or another error.
 * It is not retryable and never reads as a request too long. `word` is what
 * the store answered; the cause carries the rest for the log. */
export class StoreRefused extends Error {
  constructor(word, cause) {
    super(`OpenAbstractions: the content store refused this chat (${word})`, cause ? {cause} : undefined);
    this.name = 'StoreRefused';
    this.code = 'store_refused';
    this.transferred = 0;
    this.word = word;
  }
}

/** The store keeps no chats for this program: its own requests travel inline.
 * A caller decides this once per connection and sends later requests with
 * `inlineOnly`. */
export class StoreForbidden extends Error {
  constructor(why) {
    super(`OpenAbstractions: the content store keeps no chats for this program (${why})`);
    this.name = 'StoreForbidden';
    this.why = why;
  }
}

/** The store refused for room: `which` is 'disk' when the upload would leave
 * less than the disk's free-space floor, 'budget' when the program's storage
 * budget is used up. The other fields are ContentWriter.Usage's bytes and
 * `need`, the bytes to free on the disk; each is 0 where Usage did not answer. The request and the chat are unchanged; the
 * same request travels once there is room. */
export class StorageFull extends Error {
  constructor(which, usage, size = 0, cause) {
    super(`OpenAbstractions: the content store has no room (${which})`, cause ? {cause} : undefined);
    this.name = 'StorageFull';
    this.code = 'storage_full';
    this.which = which;
    this.free = Number(usage?.free ?? 0);
    this.floor = Number(usage?.floor ?? 0);
    this.used = Number(usage?.used ?? 0);
    this.budget = usage?.budget == null ? 0 : Number(usage.budget);
    // The bytes to free on the disk for this upload to keep the floor.
    this.need = usage ? Math.max(0, this.floor + size - this.free) : 0;
  }
}

// Which limit refused a Begin of size bytes, from ContentWriter.Usage.
async function storageFull(writer, size) {
  let usage = null;
  try {
    const answer = await writer.usage?.();
    if (answer?.outcome === 'available') usage = answer.usage;
  } catch { /* Usage is optional; the disk is the default reading. */ }
  const budget = usage?.budget == null ? null : BigInt(usage.budget);
  const which = budget !== null && BigInt(usage.used) + BigInt(size) > budget ? 'budget' : 'disk';
  return new StorageFull(which, usage, size);
}

/** True when Start answered that a stored list or part is unknown to the store. */
export function contentUnknown(admission) {
  const reason = String(admission?.reason ?? admission?.cause ?? '');
  return admission?.outcome === 'invalid' && reason.split(': ')[0] === 'content:unknown';
}

function digestOf(bytes) { return `sha256:${createHash('sha256').update(bytes).digest('hex')}`; }

// A lower bound on the request's UTF-8 size without encoding it: every UTF-16
// unit takes at least one byte.
function textUnits(request) {
  let units = 0;
  const content = request.content ?? {};
  for (const message of content.messages ?? []) for (const part of message.parts ?? []) {
    units += (part.text?.length ?? 0) + (part.arguments?.length ?? 0);
  }
  for (const tool of content.tools ?? []) units += (tool.description?.length ?? 0) + (tool.parameters?.length ?? 0);
  return units;
}

// The canonical encoding of one list<ChatMessage>: '[', each message's
// generated encoding at depth 1 separated by ',', then ']'.
function encodeList(encoded) {
  let size = listOverhead - 1;
  for (const bytes of encoded) size += bytes.length + entryOverhead;
  const out = new Uint8Array(size);
  let at = 0;
  out[at++] = 0x5b;
  encoded.forEach((bytes, i) => {
    if (i > 0) out[at++] = 0x2c;
    out.set(bytes, at); at += bytes.length;
  });
  out[at++] = 0x5d;
  return out.subarray(0, at);
}
/** One list<ChatMessage> as it is stored: its canonical bytes and digest. */
export function encodeMessageList(messages) {
  const bytes = encodeList(messages.map((message) => encodeChatMessageAt(message, 1)));
  return {bytes, digest: digestOf(bytes)};
}
const listOverhead = 2;
const entryOverhead = 1;
// The most messages and tools ChatContentV4 takes inline.
const inlineMessages = 65536;
const inlineTools = 4096;

// The request's tools as stored tool lists, cut greedily from the first
// tool: each list closes when the next tool would take it past one frame. A
// tool that alone passes one frame is a list of its own. Returns the lists'
// digests and adds their bytes to pieces.
function storeTools(tools, pieces, frame) {
  const digests = [];
  let count = 0;
  let run = [], runSize = listOverhead - entryOverhead;
  const close = () => {
    if (!run.length) return;
    const bytes = encodeList(run);
    const digest = digestOf(bytes);
    pieces.set(digest, bytes);
    digests.push(digest);
    count += run.length;
    run = []; runSize = listOverhead - entryOverhead;
  };
  for (const tool of tools) {
    const encoded = encodeChatToolAt(tool, 1);
    if (run.length && runSize + encoded.length + entryOverhead > frame) close();
    run.push(encoded); runSize += encoded.length + entryOverhead;
  }
  close();
  return {digests, count};
}

function countOf(messages, tools) {
  return {messages: messages.length, parts: messages.reduce((n, m) => n + m.parts.length, 0), tools};
}

// The message, with each text, tool result or tool call argument that alone
// passes one frame stored on its own, largest first, until the message fits
// a list. Smaller parts stay inline: a message that still passes a list's
// room is a list of its own.
function storeLargeParts(message, room, pieces, frame) {
  let encoded = encodeChatMessageAt(message, 1);
  if (encoded.length <= room) return {source: message, message, encoded, size: encoded.length, large: []};
  const large = [];
  const parts = message.parts.map((part) => ({...part}));
  const order = parts.map((part, index) => ({index, size: Math.max(part.text.length, part.arguments.length)}))
    .filter(({index}) => ['text', 'tool_call', 'tool_result'].includes(parts[index].kind))
    .sort((a, b) => b.size - a.size);
  for (const {index} of order) {
    if (encoded.length <= frame) break;
    const part = parts[index];
    const field = part.kind === 'tool_call' ? 'arguments' : 'text';
    if (part[field] === '') continue;
    const text = part[field];
    const bytes = ENC.encode(text);
    if (bytes.length <= frame) break;
    const digest = digestOf(bytes);
    pieces.set(digest, bytes);
    large.push([digest, text]);
    part[field] = '';
    part.digest = digest;
    const next = {...message, parts};
    encoded = encodeChatMessageAt(next, 1);
    if (encoded.length <= room) return {source: message, message: next, encoded, size: encoded.length, large};
  }
  // A message that still passes one frame makes a list of its own.
  return {source: message, message: {...message, parts}, encoded, size: encoded.length, large};
}

/** What one chat already sent: each message as it was, what it travelled
 * as, and the digest of every stored list. A message counts as unchanged
 * only when its role and every field of every part are equal by value, so an
 * old message the app shortens or compacts in place is encoded again. It
 * starts empty; after a restart Missing tells what the store holds. */
export class ChatMemory {
  constructor() { this.items = []; this.lists = new Map(); }
}

function sameMessage(a, b) {
  if (a === b) return true;
  if (!a || !b || a.role !== b.role || a.parts?.length !== b.parts?.length) return false;
  for (let i = 0; i < a.parts.length; i++) {
    const x = a.parts[i], y = b.parts[i];
    if (x.kind !== y.kind || x.text !== y.text || x.arguments !== y.arguments || x.callId !== y.callId ||
      x.name !== y.name || x.digest !== y.digest || x.mediaType !== y.mediaType) return false;
  }
  const r = a.reasoning ?? [], q = b.reasoning ?? [];
  if (r.length !== q.length) return false;
  for (let i = 0; i < r.length; i++) {
    if (r[i].block !== q[i].block || r[i].seal?.origin !== q[i].seal?.origin) return false;
    const u = r[i].seal?.bytes ?? [], v = q[i].seal?.bytes ?? [];
    if (u.length !== v.length || u.some((byte, k) => byte !== v[k])) return false;
  }
  for (const key of Object.keys(a)) {
    if (!['role', 'parts', 'reasoning'].includes(key) && a[key] !== b[key]) return false;
  }
  return Object.keys(a).length === Object.keys(b).length;
}

// The remembered item for message at index, its bytes left to encode when
// needed, or null when the message changed.
function remembered(memory, index, message, pieces) {
  const old = memory?.items[index];
  if (!old || !sameMessage(old.source, message)) return null;
  for (const [digest, text] of old.large) if (!pieces.has(digest)) pieces.set(digest, () => ENC.encode(text));
  return {...old, source: message, encoded: null, remembered: true};
}

function encodedOf(item) { return item.encoded ??= encodeChatMessageAt(item.message, 1); }

/** The request as it travels and its encoding. Inline when it fits a frame;
 * otherwise older messages go to stored lists, and the lists and parts the
 * store lacks are uploaded first. `store` holds a content-reader@1 client
 * (`reader`, for Missing) and a content-writer@1 client (`writer`), or is a
 * function that resolves them when the request first needs storage.
 * `everything` uploads every list and part without asking Missing, for the
 * one retry after content:unknown. `inlineOnly` sends the whole request in one
 * Start, for a program whose chats the store does not keep; past one frame it
 * cannot travel, with the cause `content:forbidden`. */
export async function prepareChatV4(request, store, {frame = frameBytes, everything = false, memory = null, inlineOnly = false} = {}) {
  // More messages or tools than the inline fields take travel as lists.
  const countsFit = request.content.messages.length <= inlineMessages && (request.content.tools ?? []).length <= inlineTools;
  if (inlineOnly) {
    if (!countsFit) throw new RequestCannotTravel('content:forbidden');
    let bytes = null;
    try { bytes = encodeStart(request); } catch (error) { if (error?.word !== 'encoded_size') throw error; }
    if (!bytes || bytes.length > frame) throw new RequestCannotTravel('content:forbidden');
    return {request, bytes, stored: 0};
  }
  if (countsFit && textUnits(request) <= frame) {
    let bytes = null;
    try { bytes = encodeStart(request); } catch (error) { if (error?.word !== 'encoded_size') throw error; }
    if (bytes && bytes.length <= frame) return {request, bytes, stored: 0};
  }
  if (typeof store === 'function') {
    try { store = await store(); }
    catch (error) { throw storeThrew(error); }
  }
  if (!store?.reader || !store?.writer) throw new RequestCannotTravel('no content store');
  const messages = request.content.messages;
  if (!messages.length) throw new RequestCannotTravel('no messages');
  const pieces = new Map();
  const request0Tools = (request.content.tools ?? []).length;
  const {digests: toolLists, count: toolCount} = storeTools(request.content.tools ?? [], pieces, frame);
  request = {...request, content: {...request.content, tools: [], toolLists}};
  const head = {...request, content: {...request.content, messages: messages.slice(-1), messageLists: []}};
  const fixed = encodeRequestV4(head).length;
  if (fixed - encodeChatMessageAt(messages.at(-1), 1).length > frame) throw new RequestCannotTravel('options exceed a frame');
  const room = frame - listOverhead - entryOverhead;
  const items = messages.map((message, index) => remembered(memory, index, message, pieces) ?? storeLargeParts(message, room, pieces, frame));

  // Closed lists from the oldest message.
  const closed = [];
  let run = [], runSize = listOverhead;
  let index = 0;
  for (; index < items.length - 1; index++) {
    const size = items[index].size + entryOverhead;
    if (run.length && runSize + size > frame) {
      closed.push(run);
      run = []; runSize = listOverhead;
    }
    run.push(items[index]); runSize += size;
  }
  // The open run stays inline beside the newest message when it fits;
  // otherwise it is stored too, oldest first, until the rest fits.
  let inline = [...run, items[items.length - 1]];
  const inlineSize = (list) => fixed - items[items.length - 1].size + list.reduce((n, item) => n + item.size + entryOverhead, 0);
  if (inlineSize(inline) > frame) {
    let cut = 0;
    while (cut < run.length && inlineSize(inline.slice(cut + 1)) > frame) cut++;
    cut = Math.min(cut + 1, run.length);
    if (cut) closed.push(run.slice(0, cut));
    inline = inline.slice(cut);
  }
  const digests = [];
  const lists = new Map();
  const store1 = (list) => {
    const start = items.indexOf(list[0]);
    const key = `${start}:${list.length}`;
    const known = memory?.lists.get(key);
    if (known && list.every((item) => item.remembered)) {
      pieces.set(known, () => encodeList(list.map(encodedOf)));
      digests.push(known);
      lists.set(key, known);
      return;
    }
    const bytes = encodeList(list.map(encodedOf));
    const digest = digestOf(bytes);
    pieces.set(digest, bytes);
    digests.push(digest);
    lists.set(key, digest);
  };
  for (const list of closed) store1(list);
  // Inline messages sit deeper in the request than in a list; while the
  // request still exceeds a frame, its oldest inline message is stored too,
  // joining the newest list while that list still fits one frame, so no two
  // neighbouring lists would fit one frame together.
  const listSize = (list) => list.reduce((n, item) => n + item.size + entryOverhead, listOverhead - entryOverhead);
  let sent, bytes;
  for (;;) {
    sent = {...request, content: {...request.content, messages: inline.map((item) => item.message), messageLists: digests}};
    bytes = encodeRequestV4(sent);
    if (bytes.length <= frame) break;
    if (!inline.length) throw new RequestCannotTravel('options exceed a frame');
    // The oldest inline message is stored; the newest one too when it alone
    // passes one frame, which leaves messages empty.
    const moved = inline.shift();
    const last = closed.at(-1);
    if (last && listSize(last) + moved.size + entryOverhead <= frame) {
      const digest = digests.pop();
      pieces.delete(digest);
      lists.delete(`${items.indexOf(last[0])}:${last.length}`);
      last.push(moved);
      store1(last);
    } else {
      closed.push([moved]);
      store1([moved]);
    }
  }
  // Every message, part and tool given travels, listed or inline.
  const given = countOf(request.content.messages, request0Tools);
  const travelled = countOf([...closed.flat().map((item) => item.message), ...inline.map((item) => item.message)], toolCount);
  if (given.messages !== travelled.messages || given.parts !== travelled.parts || toolCount !== request0Tools) {
    throw new RequestCannotTravel(`the cut lost content: ${JSON.stringify({given, sent: travelled})}`);
  }
  const stored = await upload(store, pieces, everything);
  if (memory) {
    memory.items = items.map(({source, message, size, large}) => ({source, message, size, large}));
    memory.lists = lists;
  }
  return {request: sent, bytes, stored};
}

// The empty object's digest, which Missing may be asked about.
const emptyDigest = 'sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855';

/** True when the store answers Missing for this program: after a refusal,
 * an updated runtime or a permission granted since stores its chats again.
 * `store` is as for prepareChatV4. */
export async function storesAgain(store) {
  try {
    if (typeof store === 'function') store = await store();
    return (await store?.reader?.missing([emptyDigest]))?.outcome === 'answered';
  } catch { return false; }
}

const unknownWords = new Set(['unknown_method', 'unknown_service', 'unknown_version']);
// A store call a runtime before 0.9.1 does not serve.
function olderRuntime(error) { return unknownWords.has(error?.code) || unknownWords.has(error?.status); }

async function missing(reader, digests) {
  const lacking = new Set();
  for (let i = 0; i < digests.length; i += missingBatch) {
    let answer;
    const batch = digests.slice(i, i + missingBatch);
    try { answer = await reader.missing(batch); }
    catch (error) { throw storeThrew(error); }
    if (answer?.outcome === 'forbidden') throw new StoreForbidden('Missing');
    if (answer?.outcome !== 'answered') throw storeRefused('Missing', String(answer?.outcome ?? 'failed'));
    for (const digest of answer.missing) lacking.add(digest);
  }
  return lacking;
}

let uploadSerial = 0;
function uploadIdentity() { return `oa-text-${randomBytes(9).toString('hex')}-${(uploadSerial++).toString(36)}`; }

// Stores each named piece the store lacks; returns the bytes appended.
async function upload({reader, writer}, pieces, everything) {
  const digests = [...pieces.keys()];
  const lacking = everything ? new Set(digests) : await missing(reader, digests);
  const queue = digests.filter((digest) => lacking.has(digest));
  let appended = 0, failed = null;
  const worker = async () => {
    while (queue.length && !failed) {
      const digest = queue.shift();
      const piece = pieces.get(digest);
      try { appended += await uploadOne(writer, digest, typeof piece === 'function' ? piece() : piece); }
      catch (error) { failed ??= error; }
    }
  };
  await Promise.all(Array.from({length: Math.min(uploadsAtOnce, queue.length)}, worker));
  if (failed) throw failed;
  return appended;
}

// Stores one piece; returns the bytes appended. A commit that mismatched
// stores the piece once more; a second mismatch is the store's refusal.
async function uploadOne(writer, digest, bytes) {
  try { return await uploadOnce(writer, digest, bytes); }
  catch (error) {
    if (error?.word !== 'mismatch') throw error;
    try { return await uploadOnce(writer, digest, bytes); }
    catch (again) { throw again?.word === 'mismatch' ? new StoreRefused('mismatch', again) : again; }
  }
}

async function uploadOnce(writer, digest, bytes) {
  let appended = 0;
  let begun;
  try { begun = await writer.begin(uploadIdentity(), digest, BigInt(bytes.length)); }
  catch (error) { throw storeThrew(error); }
  if (begun?.outcome === 'present' || begun?.outcome === 'committed') return 0;
  if (begun?.outcome === 'exhausted') throw await storageFull(writer, bytes.length);
  if (begun?.outcome === 'forbidden') throw new StoreForbidden('Begin');
  if (begun?.outcome !== 'started') throw storeRefused('upload', String(begun?.outcome ?? 'failed'));
  const handle = begun.upload.handle;
  try {
    for (let at = 0; at < bytes.length; at += appendBytes) {
      const piece = bytes.subarray(at, Math.min(bytes.length, at + appendBytes));
      const answer = await writer.append(handle, BigInt(at), piece);
      if (answer?.outcome !== 'accepted') throw storeRefused('append', String(answer?.outcome ?? 'failed'));
      // An accepted append whose next offset did not move past the piece made
      // no progress: the store is not storing, and trying again later may work.
      if (answer.received !== undefined && BigInt(answer.received) !== BigInt(at + piece.length)) throw new StoreUnavailable('unavailable');
      appended += piece.length;
    }
    const committed = await writer.commit(handle);
    if (committed?.outcome !== 'committed') throw storeRefused('commit', String(committed?.outcome ?? 'failed'));
  } catch (error) {
    await writer.abort(handle).catch(() => undefined);
    throw error instanceof StoreUnavailable || error instanceof StoreRefused || error instanceof RequestCannotTravel || error instanceof StorageFull ? error : storeThrew(error);
  }
  return appended;
}

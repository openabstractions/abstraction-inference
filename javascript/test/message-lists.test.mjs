import '../../../abstraction-identity/javascript/test/runtime-isolation.mjs';
import assert from 'node:assert/strict';
import test from 'node:test';
import {createHash} from 'node:crypto';
import {readFileSync, writeFileSync} from 'node:fs';
import {newChatTool, ChatMemory, encodeMessageList, prepareChatV4, RequestCannotTravel, StorageFull, StoreForbidden, frameBytes, newRequestV4, newChatMessage, newChatInputPart, newChatContentV4} from '../index.js';
import {decodeRequestV4, encodeRequestV4} from '../js/abstraction/inference/api/index.mjs';
import {decodeChatMessageAt, decodeChatToolAt} from '../js/abstraction/inference/api/internal.mjs';


// A content store stand-in with the content-reader@1 Missing and the
// content-writer@1 Begin, Append, Commit and Abort calls.
function standInStore() {
  const objects = new Map(), staged = new Map();
  const calls = {missing: 0, begin: 0, appended: 0};
  return {objects, calls,
    reader: {async missing(digests) { calls.missing++; return {outcome: 'answered', missing: digests.filter(d => !objects.has(d))}; }},
    writer: {
      async begin(request, digest, size) {
        calls.begin++;
        if (objects.has(digest)) return {outcome: 'present'};
        staged.set(request, {digest, size: Number(size), parts: []});
        return {outcome: 'started', upload: {handle: request, digest, size, received: 0n}};
      },
      async append(handle, offset, data) {
        const upload = staged.get(handle);
        assert.ok(data.length <= 65536);
        assert.equal(Number(offset), upload.parts.reduce((n, p) => n + p.length, 0));
        upload.parts.push(Buffer.from(data)); calls.appended += data.length;
        return {outcome: 'accepted'};
      },
      async commit(handle) {
        const upload = staged.get(handle); staged.delete(handle);
        const bytes = Buffer.concat(upload.parts);
        assert.equal(`sha256:${createHash('sha256').update(bytes).digest('hex')}`, upload.digest);
        objects.set(upload.digest, bytes);
        return {outcome: 'committed'};
      },
      async abort(handle) { staged.delete(handle); return {outcome: 'aborted'}; },
    }};
}

function message(role, kind, text, callId = '') {
  return {...newChatMessage(), role, parts: [{...newChatInputPart(), kind, text, callId}]};
}

function chat(count, bytesEach) {
  const messages = [message('system', 'text', 'You are a helper.')];
  for (let i = 0; i < count; i++) messages.push(message(i % 2 ? 'assistant' : 'user', 'text', `${i} `.padEnd(bytesEach, 'x')));
  return {...newRequestV4(), identity: {key: 'key-0123456789abcdef', historyEpoch: 'epoch', attempt: 0n},
    target: {model: 'stand-in', selectionPolicy: ''}, content: {...newChatContentV4(), messages}};
}

// The messages a stored request names, in order, read back from the store.
function expand(sent, store) {
  const out = [];
  for (const digest of sent.content.messageLists) {
    const bytes = store.objects.get(digest);
    const list = JSON.parse(bytes.toString('utf8'));
    for (const raw of list) out.push(decodeChatMessageAt(new TextEncoder().encode(JSON.stringify(raw)), 0, 64)[0]);
  }
  return [...out, ...sent.content.messages].map(m => ({...m, parts: m.parts.map(p => {
    if (!p.digest) return p;
    const text = store.objects.get(p.digest).toString('utf8');
    return {...p, digest: '', ...(p.kind === 'tool_call' ? {arguments: text} : {text})};
  })}));
}

test('a chat within one frame is sent inline with no storage call', async () => {
  const store = standInStore();
  const request = chat(200, 500);
  const {bytes, request: sent} = await prepareChatV4(request, store);
  assert.ok(bytes.length <= frameBytes);
  assert.equal(sent, request);
  assert.deepEqual(store.calls, {missing: 0, begin: 0, appended: 0});
});

test('8 MiB in 4,000 messages and a 3 MiB tool result travel as stored lists and arrive equal', async () => {
  const store = standInStore();
  const request = chat(4000, 2048);
  request.content.messages.splice(10, 0, message('tool', 'tool_result', 'r'.repeat(3 * 1048576), 'call-1'));
  const first = await prepareChatV4(request, store);
  assert.ok(first.bytes.length <= frameBytes);
  assert.ok(first.request.content.messageLists.length >= 8);
  assert.ok(first.request.content.messages.length >= 1);
  assert.deepEqual(expand(first.request, store), request.content.messages);

  // The next turn keeps earlier digests and uploads at most one frame.
  const before = store.calls.appended;
  const next = structuredClone(request);
  next.content.messages.push(message('assistant', 'text', 'answer'.repeat(300)), message('user', 'text', 'more'.repeat(300)));
  const second = await prepareChatV4(next, store);
  const shared = first.request.content.messageLists.filter(d => second.request.content.messageLists.includes(d));
  assert.ok(shared.length >= first.request.content.messageLists.length - 1, 'earlier lists keep their digests');
  assert.ok(store.calls.appended - before <= frameBytes, 'the next turn uploads at most one frame');
  assert.deepEqual(expand(second.request, store), next.content.messages);
});

test('a runtime without a content store reads as an undispatched frame refusal', async () => {
  await assert.rejects(prepareChatV4(chat(1000, 2048), undefined), (error) =>
    error instanceof RequestCannotTravel && error.code === 'frame_too_large' && error.transferred === 0);
  const refusing = standInStore();
  refusing.writer.begin = async () => ({outcome: 'unsupported'});
  await assert.rejects(prepareChatV4(chat(1000, 2048), refusing), RequestCannotTravel);
});

test('message lists match the shared fixture bytes and digests', () => {
  const fixture = JSON.parse(readFileSync(new URL('../../../../conformance/clients/inference/message_lists.json', import.meta.url), 'utf8'));
  for (const list of fixture.lists) {
    const messages = JSON.parse(list.encoded).map(raw => decodeChatMessageAt(new TextEncoder().encode(JSON.stringify(raw)), 0, 64)[0]);
    const encoded = encodeMessageList(messages);
    assert.equal(Buffer.from(encoded.bytes).toString('utf8'), list.encoded);
    assert.equal(encoded.digest, list.digest);
  }
  for (const part of fixture.part_digests) assert.equal(`sha256:${createHash('sha256').update(part.text, 'utf8').digest('hex')}`, part.digest);
});

test('a store without room reads as StorageFull, never as a frame refusal, and the same request travels later', async () => {
  const store = standInStore();
  let full = true;
  const begin = store.writer.begin;
  store.writer.begin = async (...args) => full ? {outcome: 'exhausted'} : begin(...args);
  store.writer.usage = async () => ({outcome: 'available', usage: {free: 900000000n, floor: 1073741824n, used: 0n}});
  const request = chat(1000, 2048);
  const before = structuredClone(request);
  await assert.rejects(prepareChatV4(request, store), (error) =>
    error instanceof StorageFull && error.which === 'disk' && error.code !== 'frame_too_large' && error.floor === 1073741824);
  assert.deepEqual(request, before, 'the chat is unchanged');
  store.writer.usage = async () => ({outcome: 'available', usage: {free: 1n << 40n, floor: 1n << 30n, used: 5000n, budget: 6000n}});
  await assert.rejects(prepareChatV4(request, store), (error) => error instanceof StorageFull && error.which === 'budget');
  full = false;
  const sent = await prepareChatV4(request, store);
  assert.ok(sent.request.content.messageLists.length > 0);
});

test('a remembered chat sends the same lists without encoding old messages, and an old message changed in place travels changed', async () => {
  const store = standInStore(), memory = new ChatMemory();
  const request = chat(3000, 2048);
  const first = await prepareChatV4(request, store, {memory});
  // A fresh copy of the same chat, as OpenCode builds it each turn.
  const again = structuredClone(request);
  again.content.messages.push(message('user', 'text', 'next question'));
  const fresh = await prepareChatV4(again, standInStore());
  const before = store.calls.appended;
  const t0 = performance.now();
  const second = await prepareChatV4(again, store, {memory});
  const rememberedMs = performance.now() - t0;
  assert.deepEqual(second.request.content.messageLists, fresh.request.content.messageLists);
  assert.deepEqual(second.bytes, fresh.bytes);
  assert.ok(store.calls.appended - before <= frameBytes, 'only the newest list travels');
  assert.deepEqual(expand(second.request, store), again.content.messages);
  assert.ok(first.request.content.messageLists.length > 1);

  // OpenCode shortens an old tool result in place: the next turn carries it.
  const changed = structuredClone(again);
  changed.content.messages[5].parts[0].text = 'shortened';
  const third = await prepareChatV4(changed, store, {memory});
  assert.deepEqual(expand(third.request, store), changed.content.messages);
  assert.notDeepEqual(third.request.content.messageLists[0], second.request.content.messageLists[0]);
  console.log(`remembered turn: ${rememberedMs.toFixed(0)} ms`);
});

test('a store that lost a remembered list gets it again', async () => {
  const store = standInStore(), memory = new ChatMemory();
  const request = chat(3000, 2048);
  await prepareChatV4(request, store, {memory});
  store.objects.clear();
  const again = await prepareChatV4(structuredClone(request), store, {memory});
  assert.deepEqual(expand(again.request, store), request.content.messages);
});

test('no two neighbouring lists would fit one frame together', async () => {
  for (const [count, size] of [[3000, 2048], [700, 9000], [40, 200000]]) {
    const store = standInStore();
    const request = chat(count, size);
    const {request: sent} = await prepareChatV4(request, store);
    const lists = sent.content.messageLists.map((digest) => store.objects.get(digest).length);
    for (let i = 1; i < lists.length; i++) assert.ok(lists[i - 1] + lists[i] - 1 > frameBytes, `lists ${i - 1} and ${i} fit one frame`);
    assert.deepEqual(expand(sent, store), request.content.messages);
  }
});

test('a part goes by digest only when it alone passes one frame; a message that fits no list is a list of its own', async () => {
  const frame = 8192;
  const {encodeChatMessageAt} = await import('../js/abstraction/inference/api/internal.mjs');
  // An old tool result whose message encodes to exactly `size` bytes at depth 1.
  const sized = (size) => {
    const m = message('tool', 'tool_result', 'x', 'call-1');
    m.parts[0].text = 'x'.repeat(1 + size - encodeChatMessageAt(m, 1).length);
    assert.equal(encodeChatMessageAt(m, 1).length, size);
    return m;
  };
  for (const [size, byDigest] of [[frame - 1, false], [frame, false], [frame + 1, false], [frame + 200, true]]) {
    const store = standInStore();
    const request = chat(0, 0);
    request.content.messages.push(sized(size), message('user', 'text', 'and now?'));
    let result = null, refused = null;
    try { result = await prepareChatV4(request, store, {frame}); } catch (error) { refused = error; }
    assert.equal(refused, null, String(refused));
    const lists = result.request.content.messageLists.map((d) => JSON.parse(store.objects.get(d).toString('utf8')));
    const parts = [...lists.flat(), ...result.request.content.messages].flatMap((m) => m.parts);
    // A message that fits one frame keeps its parts inline, as a list of
    // its own when it fits no list beside others.
    assert.equal(parts.some((p) => p.digest), byDigest, `${size}: the part travels by digest`);
    assert.deepEqual(expand(result.request, store), request.content.messages);
  }
});

test('a store that keeps no chats for this program answers StoreForbidden; inline then sends what fits one frame', async () => {
  const store = standInStore();
  store.reader.missing = async () => ({outcome: 'forbidden'});
  const request = chat(2000, 2048);
  await assert.rejects(prepareChatV4(request, store), error => error instanceof StoreForbidden && !(error instanceof RequestCannotTravel));
  const begin = standInStore();
  begin.writer.begin = async () => ({outcome: 'forbidden'});
  await assert.rejects(prepareChatV4(request, begin, {everything: true}), StoreForbidden);
  await assert.rejects(prepareChatV4(request, store, {inlineOnly: true}), error => error instanceof RequestCannotTravel && error.why === 'content:forbidden');
  const short = chat(200, 500);
  const {bytes, stored} = await prepareChatV4(short, store, {inlineOnly: true});
  assert.equal(stored, 0);
  assert.equal(decodeRequestV4(bytes).content.messages.length, short.content.messages.length);
});

test('a store that refused answers Missing again: storesAgain reads it; an older runtime reads as chat@3 only', async () => {
  const {storesAgain} = await import('../index.js');
  const store = standInStore();
  const answer = store.reader.missing;
  store.reader.missing = async () => ({outcome: 'forbidden'});
  assert.equal(await storesAgain(store), false);
  store.reader.missing = answer;
  assert.equal(await storesAgain(async () => store), true);
  const older = standInStore();
  older.reader.missing = async () => { throw Object.assign(new Error('no such service'), {code: 'unknown_service'}); };
  await assert.rejects(prepareChatV4(chat(2000, 2048), older), error => error instanceof RequestCannotTravel && error.why === 'the runtime takes chat@3 only');
});

test('a chat@4 request goes to chat@3 only inline, with max as high and on as medium', async () => {
  const {requestV3Of, newChatOptionsV4} = await import('../index.js');
  const {encodeRequestV3} = await import('../js/abstraction/inference/api/index.mjs');
  const request = chat(3, 10);
  request.content.options = {...newChatOptionsV4(), reasoning: {level: 'max', budget: 900n}};
  const down = requestV3Of(request);
  assert.equal(down.approximated, 'max');
  assert.deepEqual(down.request.content.options.reasoning, {effort: 'high', budget: 900n});
  assert.equal('messageLists' in down.request.content, false);
  assert.ok(encodeRequestV3(down.request).length > 0);
  request.content.options.reasoning.level = 'low';
  assert.equal(requestV3Of(request).approximated, '');
  assert.equal(requestV3Of({...request, content: {...request.content, messageLists: ['sha256:' + '0'.repeat(64)]}}), null);
  assert.equal(requestV3Of({...request, content: {...request.content, toolLists: ['sha256:' + '0'.repeat(64)]}}), null);
  assert.equal('toolLists' in down.request.content, false);
  const digest = structuredClone(request);
  digest.content.messages[0].parts[0] = {...digest.content.messages[0].parts[0], text: '', digest: 'sha256:' + '1'.repeat(64)};
  assert.equal(requestV3Of(digest), null);
});

test('toolsPastOneFrameTravelAsLists', async () => {
  const store = standInStore();
  const tools = Array.from({length: 300}, (_, i) => ({...newChatTool(), name: `tool_${i}`,
    description: `tool ${i} "quoted" \\ `.padEnd(10240, 'd'), parameters: '{"type":"object"}'}));
  const small = {...newChatMessage(), role: 'user',
    parts: Array.from({length: 4096}, (_, i) => ({...newChatInputPart(), kind: 'text', text: `part ${i} `.padEnd(300, 's')}))};
  const request = chat(3, 100);
  request.content.messages.splice(2, 0, small);
  request.content.tools = tools;
  const {request: sent} = await prepareChatV4(request, store);
  assert.deepEqual(sent.content.tools, []);
  assert.ok(sent.content.toolLists.length >= 3);
  const arrived = [];
  for (const digest of sent.content.toolLists) {
    for (const raw of JSON.parse(store.objects.get(digest).toString('utf8'))) {
      arrived.push(decodeChatToolAt(new TextEncoder().encode(JSON.stringify(raw)), 0, 64)[0]);
    }
  }
  assert.deepEqual(arrived, tools);
  const messages = expand(sent, store);
  assert.equal(messages.length, request.content.messages.length);
  assert.deepEqual(messages[2].parts.map(p => p.text), small.parts.map(p => p.text));

  const next = {...request, content: {...request.content, messages: [...request.content.messages, message('user', 'text', 'and then?')]}};
  const before = store.calls.begin;
  const second = await prepareChatV4(next, store);
  assert.deepEqual(second.request.content.toolLists, sent.content.toolLists);
  const uploaded = store.calls.begin - before;
  assert.ok(uploaded <= 1, `the second turn uploaded ${uploaded} lists`);
});

// The cut every client makes: the same requests give the same tool lists,
// message lists and part digests in each language. OA_WRITE_CUT_FIXTURE=1
// writes the file from this client.
test('the cut matches the shared example file', async () => {
  const at = new URL('../../testdata/chatlists-cut.json', import.meta.url);
  const tool = (i, size) => ({...newChatTool(), name: `tool_${i}`, description: `tool ${i} "q" \\ é`.padEnd(size, 'd'), parameters: '{"type":"object"}'});
  const cases = [];
  const add = (name, frame, tools, count, bytesEach, big = 0) => {
    const request = chat(count, bytesEach);
    request.content.tools = tools;
    if (big) request.content.messages.splice(1, 0, message('tool', 'tool_result', 'r'.repeat(big), 'call-1'));
    cases.push({name, frame, request});
  };
  add('tools only', 4096, Array.from({length: 12}, (_, i) => tool(i, 700)), 1, 10);
  add('a tool past one frame is a list of its own', 4096, [tool(0, 300), tool(1, 6000), tool(2, 300)], 1, 10);
  add('tools and earlier messages', 4096, Array.from({length: 5}, (_, i) => tool(i, 900)), 40, 300);
  add('a part past one frame goes by digest', 4096, [tool(0, 200)], 6, 200, 9000);
  {
    // Anthropic cache marks count messages and tools in travel order: listed
    // ones first, then inline ones. The cut keeps that order, so the marks
    // name the same messages and tools whole and cut.
    const request = chat(40, 300);
    request.content.tools = Array.from({length: 5}, (_, i) => tool(i, 900));
    request.content.extensions = {'anthropic/cache_control': JSON.stringify({
      messages: {1: {0: {type: 'ephemeral'}}, 38: {0: {type: 'ephemeral'}}}, tools: {4: {type: 'ephemeral'}}})};
    cases.push({name: 'cache marks name the same messages and tools whole and cut', frame: 4096, request});
  }
  {
    // The newest message, of many small parts, alone passes one frame.
    const request = chat(3, 100);
    request.content.messages.push({...newChatMessage(), role: 'user',
      parts: Array.from({length: 60}, (_, i) => ({...newChatInputPart(), kind: 'text', text: `part ${i} `.padEnd(100, 's')}))});
    cases.push({name: 'the newest message past one frame is the last list', frame: 4096, request});
  }
  // Generated cases name a rule instead of their request: `messages` tiny
  // user messages "m<i>" after a system message, and `tools` tools named
  // "t<i>" with an empty description and parameters "{}".
  const generate = ({messages, tools}) => {
    const request = chat(0, 0);
    for (let i = 0; i < messages; i++) request.content.messages.push(message('user', 'text', `m${i}`));
    request.content.tools = Array.from({length: tools}, (_, i) => ({...newChatTool(), name: `t${i}`, parameters: '{}'}));
    return request;
  };
  for (const rule of [{messages: 70000, tools: 0}, {messages: 1, tools: 5000}]) {
    cases.push({name: `generated: ${rule.messages} messages, ${rule.tools} tools`, frame: frameBytes, rule, request: generate(rule)});
  }
  const results = [];
  for (const {name, frame, request, rule} of cases) {
    const store = standInStore();
    const {request: sent} = await prepareChatV4(request, store, {frame});
    assert.deepEqual(expand(sent, store), request.content.messages, `${name}: every message arrives`);
    const parts = [...store.objects.keys()].filter((d) => !sent.content.toolLists.includes(d) && !sent.content.messageLists.includes(d));
    results.push({name, frame, ...(rule ? {generate: rule} : {request: JSON.parse(Buffer.from(encodeRequestV4(request)).toString('utf8'))}),
      tool_lists: sent.content.toolLists, message_lists: sent.content.messageLists, part_digests: parts.sort(),
      inline_messages: sent.content.messages.length});
  }
  if (process.env.OA_WRITE_CUT_FIXTURE === '1') writeFileSync(at, JSON.stringify({cases: results}, null, 1) + '\n');
  assert.deepEqual(results, JSON.parse(readFileSync(at, 'utf8')).cases);
});

test('cache marks name the same messages and tools whole and cut', async () => {
  const store = standInStore();
  const request = chat(40, 300);
  request.content.tools = Array.from({length: 5}, (_, i) => ({...newChatTool(), name: `tool_${i}`, description: ''.padEnd(900, 'd'), parameters: '{}'}));
  const marks = JSON.stringify({messages: {1: {0: {type: 'ephemeral'}}, 38: {0: {type: 'ephemeral'}}}, tools: {4: {type: 'ephemeral'}}});
  request.content.extensions = {'anthropic/cache_control': marks};
  const {request: sent} = await prepareChatV4(request, store, {frame: 4096});
  assert.ok(sent.content.messageLists.length > 0 && sent.content.toolLists.length > 0);
  assert.equal(sent.content.extensions['anthropic/cache_control'], marks);
  const travelled = expand(sent, store);
  for (const i of [1, 38]) assert.deepEqual(travelled[i], request.content.messages[i]);
  const tools = sent.content.toolLists.flatMap((d) => JSON.parse(store.objects.get(d).toString('utf8')));
  assert.equal(tools[4].name, 'tool_4');
});

test('a message the encoder refuses reads as a request that cannot travel', async () => {
  // One message past 64 MiB of parts that each fit one frame.
  const request = chat(1, 10);
  const part = 'x'.repeat(frameBytes - 4096);
  request.content.messages.splice(1, 0, {...newChatMessage(), role: 'user', parts: Array.from({length: 66}, () => ({...newChatInputPart(), kind: 'text', text: part}))});
  await assert.rejects(prepareChatV4(request, standInStore()), (error) => error instanceof RequestCannotTravel && /encoder refused it: encoded_size/.test(error.message));
  // A store answer that cannot be decoded keeps the store's own error.
  const store = standInStore();
  const undecodable = Object.assign(new Error('decode'), {word: 'bad_value'});
  store.reader.missing = async () => { throw undecodable; };
  await assert.rejects(prepareChatV4(chat(4000, 2048), store), (error) => !/encoder refused/.test(error.message) && error.cause === undecodable);
});

// Each store answer gives the caller one of three things: the store did not
// answer this time (StoreUnavailable, tried again), no store takes this
// request (RequestCannotTravel), or the store is full (StorageFull).
// One failure of a store call, as the shared table names it.
export function storeFailure({how, answer}) {
  if (how === 'answer') return async () => ({outcome: answer});
  if (how === 'status') return async () => { throw Object.assign(new Error(`status ${answer}`), {status: Number(answer), transferred: 0}); };
  if (how === 'stalled') return async (_handle, offset) => ({outcome: answer, received: BigInt(offset)});
  return async () => { throw Object.assign(new Error(answer), {code: answer}); };
}

test('each store failure in the shared table reads as its kind', async () => {
  const {StoreUnavailable, StoreRefused} = await import('../index.js');
  const kinds = {unavailable: StoreUnavailable, refused: StoreRefused, cannot_travel: RequestCannotTravel, full: StorageFull, forbidden: StoreForbidden};
  const {rows} = JSON.parse(readFileSync(new URL('../../testdata/store-failures.json', import.meta.url), 'utf8'));
  for (const row of rows) {
    const store = standInStore();
    const fail = storeFailure(row);
    if (row.call === 'missing') store.reader.missing = fail;
    else store.writer[row.call] = fail;
    const name = `${row.call} ${row.how} ${row.answer}`;
    await assert.rejects(prepareChatV4(chat(1000, 2048), store), (error) => {
      assert.ok(error instanceof kinds[row.kind], `${name}: ${error.name} ${error.message}`);
      for (const [other, kind] of Object.entries(kinds)) if (other !== row.kind) assert.ok(!(error instanceof kind), name);
      if (row.kind === 'refused') assert.equal(error.code, 'store_refused', name);
      if (row.kind === 'unavailable') assert.equal(error.code, 'request_busy', name);
      return true;
    });
  }
});

test('a commit that mismatches stores the piece once more, and a second mismatch is a refusal', async () => {
  const {StoreRefused} = await import('../index.js');
  const store = standInStore();
  const commit = store.writer.commit;
  let mismatches = 1, commits = 0;
  store.writer.commit = async (handle) => { commits++; return mismatches-- > 0 ? {outcome: 'mismatch'} : commit(handle); };
  await prepareChatV4(chat(1000, 2048), store);
  assert.ok(commits >= 2);

  const always = standInStore();
  const begin = always.writer.begin, tries = new Map();
  always.writer.begin = async (request, digest, size) => { tries.set(request, digest); return begin(request, digest, size); };
  const perPiece = new Map();
  always.writer.commit = async (handle) => { const d = tries.get(handle); perPiece.set(d, (perPiece.get(d) ?? 0) + 1); return {outcome: 'mismatch'}; };
  await assert.rejects(prepareChatV4(chat(1000, 2048), always), (error) => error instanceof StoreRefused && error.word === 'mismatch');
  assert.ok(perPiece.size > 0 && [...perPiece.values()].every(n => n <= 2), 'each piece is tried at most twice');
});

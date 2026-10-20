// complete() and a native async stream() over abstraction.inference/chat@1.
//
// resolveInferenceChat(machine), generated from the wire name, resolves the
// contract through the facade Machine and returns a Chat over that binding. stream() is an async generator of
// typed deltas; leaving a for-await loop early cancels the operation. start()
// is never retried.
import {ChatClient, ChatV2Client, DeltaKind, PageOutcome, ReplyOutcome, Role, StartOutcome, StopReason} from './js/abstraction/inference/api/index.mjs';
import {ChatV3Client, ChatV4Client, ChatReasoningLevel, newChatReasoning, newChatOptions as newOptionsV3, newChatContent as newContentV3, newRequestV3 as newV3, ChatEventKind, ChatPartKind, ChatResultOutcome, FinishReason} from './js/abstraction/inference/api/index.mjs';
export {ChatV3Client, ChatV4Client, ChatReasoningLevel, newRequestV4, newChatContentV4, newChatOptionsV4, newChatReasoningV4, ChatEventKind, ChatPartKind, ChatStartOutcome, ChatResultOutcome,
  ChatHistoryOutcome, ChatProgressPhase, FinishReason, SealOmission, ServedPlace,
  newRequestV3, newChatTarget, newChatContent, newChatMessage, newChatInputPart,
  newChatTool, newChatOptions, newChatUsage, newChatProgress, newReasoningSeal,
  ChatGuarantee, ChatToolChoiceKind, newChatToolChoice, newChatReplay, newChatPart,
  newChatBlockEnd, newChatEvent, newChatResult, newChatAdmission, newChatPage,
  newChatCancellation, newChatHistoryRead, newServedBy,
} from './js/abstraction/inference/api/index.mjs';

// Typed resolution (RULINGS-2026-11-24-generated-only-2.md, 1): chat@1 and
// chat@2 return a Chat, chat@3 a ChatV3, each call bounded by the call budget
// plus its own wait.
export {
  inferenceChatContract, inferenceChatV2Contract, inferenceChatV3Contract, inferenceChatV4Contract, inferencePreloadContract,
  resolveInferenceChat, resolveInferenceChatV2, resolveInferenceChatV3, resolveInferenceChatV4, resolveInferencePreload,
} from './js/abstraction/inference/api/index.mjs';

/** Ordered chat@3 output. Retaining public reasoning is an explicit choice. */
export class FoldV3 {
  constructor({retainReasoning = false, cursor = 0n} = {}) {
    this.retainReasoning = retainReasoning; this.cursor = cursor;
    this.partial = cursor > 0n;
    this.progress = null; this.usage = null; this.parts = new Map(); this.closed = new Map(); this.end = null;
  }
  add(event) {
    requireV3(this.end === null && event.sequence === this.cursor, 'event sequence');
    switch (event.kind) {
      case ChatEventKind.Progress:
        requireV3(event.progress != null, 'progress'); this.progress = structuredClone(event.progress); break;
      case ChatEventKind.Usage:
        requireV3(event.usage != null, 'usage'); this.usage = structuredClone(event.usage); break;
      case ChatEventKind.Part: {
        requireV3(event.part != null, 'part'); const d = structuredClone(event.part);
        requireV3(!this.closed.has(d.block), 'closed block'); const p = this.parts.get(d.block);
        requireV3(!p || (p.kind === d.kind && (!d.callId || d.callId === p.callId) && (!d.name || d.name === p.name)), 'block identity');
        if (!this.retainReasoning && [ChatPartKind.Reasoning, ChatPartKind.ReasoningSummary].includes(d.kind)) d.text = '';
        if (!p) this.parts.set(d.block, d);
        else { p.text += d.text; p.arguments += d.arguments; if (d.seal != null) p.seal = d.seal; }
        break;
      }
      case ChatEventKind.BlockEnd: {
        requireV3(event.blockEnd != null, 'block end'); const b = event.blockEnd;
        requireV3((this.parts.has(b.block) || this.partial) && !this.closed.has(b.block), 'block end identity'); this.closed.set(b.block, structuredClone(b)); break;
      }
      case ChatEventKind.End:
        requireV3(event.end != null, 'terminal'); this.end = structuredClone(event.end); break;
      default: throw new Error('inconsistent chat@3 event kind');
    }
    this.cursor++;
  }
  reply() {
    if (this.end === null) return null;
    const ordered = map => [...map.keys()].sort((a,b) => a < b ? -1 : a > b ? 1 : 0).map(k => structuredClone(map.get(k)));
    const blocks = ordered(this.parts);
    const result = structuredClone(this.end);
    if (result.outcome === ChatResultOutcome.Completed && result.finishReason != null && !Object.values(FinishReason).includes(result.finishReason)) result.finishReason = FinishReason.Other;
    return {result, blocks, blockEnds: ordered(this.closed), text: blocks.filter(p => p.kind === ChatPartKind.Text).map(p => p.text).join('')};
  }
}
function requireV3(ok, field) { if (!ok) throw new Error(`inconsistent chat@3 ${field}`); }

/** Explicit Start and resumable observation. Calls never retry or implicitly cancel. */
export class ChatV3 {
  constructor(transport, Client = ChatV3Client) { this.transport = transport; this.Client = Client; }
  // The caller's limit, if any, bounds each call; the library adds none.
  #client() {
    return new this.Client(this.transport);
  }
  start(request) { return this.#client().start(request); }
  cancel(request) { return this.#client().cancel(request); }
  getHistoryWindow() { return this.#client().getHistoryWindow(); }
  async observe(request, cursor, maxDeltas = 256n, maxBytes = 65536n, waitMs = 25000n) {
    requireV3(cursor >= 0n && maxDeltas >= 1n && maxDeltas <= 256n && maxBytes >= 1n && maxBytes <= 65536n && waitMs >= 0n && waitMs <= 30000n, 'bounds');
    const p = await this.#client(waitMs).observe(request, cursor, maxDeltas, maxBytes, waitMs);
    if (p.outcome === PageOutcome.Page) {
      requireV3(BigInt(p.events.length) <= maxDeltas && p.next === cursor + BigInt(p.events.length), 'page cursor');
      p.events.forEach((e,i) => requireV3(e.sequence === cursor + BigInt(i) && (e.kind !== ChatEventKind.End || (i === p.events.length-1 && p.atEnd)), 'page sequence'));
      requireV3(!p.atEnd || !p.events.length || p.events.at(-1).kind === ChatEventKind.End, 'page terminal');
    } else requireV3(!p.events.length && !p.atEnd && (p.outcome === PageOutcome.Gap ? p.next > cursor : p.next === cursor), 'page refusal');
    return p;
  }
  resume(request, cursor = 0n, options = {}) { return new ChatV3Session(this, request, cursor, options); }
  async open(request, options = {}) { const a = await this.start(request); const s = this.resume(a.request, 0n, options); s.admission = a; return s; }
}
export class ChatV3Session {
  constructor(chat, request, cursor = 0n, options = {}) { this.chat = chat; this.request = request; this.cursor = cursor; this.admission = null; this.fold = new FoldV3({...options, cursor}); }
  async next() {
    const p = await this.chat.observe(this.request, this.cursor);
    if (p.outcome !== PageOutcome.Page) throw new ObserveRefused(p.outcome);
    const fold = Object.assign(Object.create(FoldV3.prototype), structuredClone(this.fold));
    for (const e of p.events) fold.add(e);
    this.fold = fold;
    this.cursor = p.next; return p;
  }
  cancel() { return this.chat.cancel(this.request); }
  async complete() {
    while (this.fold.reply() === null) {
      const page = await this.next();
      requireV3(!page.atEnd || this.fold.reply() !== null, 'missing terminal');
    }
    return this.fold.reply();
  }
}

export {
  CancelOutcome, ChatClient, ChatV2Client, DeltaKind, DispatchError, ImageClient, ImageV2Client, ImageMode, PageOutcome, PartKind, PreloadOutcome,
  PreloaderClient, Refusal, ReplyOutcome, Role,
  SelectionOperatorV2Client, ServiceError,
  StartOutcome, StopReason, credentialConsumers, decode, encode, features, newMessage, newOptions, newPart, newRequest,
  newTemperature, newTool, RequestGuarantee, resourceActions,
} from './js/abstraction/inference/api/index.mjs';

// Page bounds stream() uses for each observe.
export const pageDeltas = 256n;
export const pageBytes = 65536n;
export const pageWaitMs = 25000n;

/** A reply whose outcome and fields contradict the contract. */
export class InconsistentReply extends Error {
  constructor(message) { super(message); this.name = 'InconsistentReply'; }
}

/** An observe outcome other than page: gap, unknown, invalid, forbidden or unavailable. */
export class ObserveRefused extends Error {
  constructor(outcome) { super(`inference observe ${outcome}`); this.name = 'ObserveRefused'; this.outcome = outcome; }
}

function require(ok, what) {
  if (!ok) throw new InconsistentReply(what);
}

/** Assembles a reply: a part delta extends the part at its index, and the end delta supplies the rest. */
export class Fold {
  #parts = new Map();
  #end = null;
  add(delta) {
    if (delta.kind === DeltaKind.Part && delta.part) {
      const part = this.#parts.get(delta.index);
      if (!part) { this.#parts.set(delta.index, {...delta.part}); return; }
      part.text += delta.part.text;
      part.arguments += delta.part.arguments;
      for (const field of ['callId', 'name', 'digest', 'mediaType']) {
        if (!part[field]) part[field] = delta.part[field];
      }
    } else if (delta.kind === DeltaKind.End && delta.end) {
      this.#end = delta.end;
    }
  }
  /** The folded reply, or null before the end delta. */
  reply() {
    if (this.#end === null) return null;
    const indexes = [...this.#parts.keys()].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    return {...this.#end, message: {role: Role.Assistant, parts: indexes.map((i) => this.#parts.get(i))}};
  }
}

function refused(admission) {
  return {
    outcome: ReplyOutcome[Object.keys(ReplyOutcome).find((k) => ReplyOutcome[k] === admission.outcome)],
    reason: admission.reason,
    message: {role: Role.Assistant, parts: []},
    stopReason: StopReason.NoStop,
    usage: {input: 0n, output: 0n, cached: 0n},
    host: '',
    model: '',
    cost: null,
  };
}

/** Model calls performed by the runtime for this program. */
export class Chat {
  #binding;
  #Client;
  constructor(binding, Client = ChatClient) { this.#binding = binding; this.#Client = Client; }
  // The caller's limit, if any, bounds each call; the library adds none (IPC-D1).
  // A cancellation given to one call ends that call.
  #client(waitMs = 0n, cancellation = undefined) {
    const binding = cancellation === undefined ? this.#binding
      : this.#binding.withWaiting({deadline: this.#binding.waiting?.deadline ?? null, cancellation});
    return new this.#Client(binding);
  }
  async start(request) {
    const admission = await this.#client().start(request);
    require((admission.outcome === StartOutcome.Accepted) === (admission.operation !== ''), 'inconsistent admission');
    return admission;
  }
  async startWithGuarantees(request, guarantees) {
    const client = this.#client();
    if (typeof client.startWithGuarantees !== 'function') throw Object.assign(new Error('Caller guarantees are unsupported by this inference service'), {code: 'unknown_method'});
    const admission = await client.startWithGuarantees(request, guarantees);
    require((admission.outcome === StartOutcome.Accepted) === (admission.operation !== ''), 'inconsistent admission');
    return admission;
  }
  /** The call's budget is the transport margin plus waitMs. */
  async observe(operation, cursor, maxDeltas, maxBytes, waitMs) {
    if (maxDeltas < 1n || maxDeltas > 256n || maxBytes < 1n || maxBytes > 65536n || waitMs < 0n || waitMs > 30000n) {
      throw new RangeError('maxDeltas 1..256, maxBytes 1..65536, waitMs 0..30000');
    }
    const page = await this.#client(waitMs).observe(operation, cursor, maxDeltas, maxBytes, waitMs);
    if (page.outcome === PageOutcome.Page) {
      require(BigInt(page.deltas.length) <= maxDeltas && page.next === cursor + BigInt(page.deltas.length) &&
        page.deltas.every((d, i) => d.sequence === cursor + BigInt(i)), 'inconsistent delta page');
    } else if (page.outcome === PageOutcome.Gap) {
      require(page.deltas.length === 0 && page.next > cursor, 'inconsistent gap');
    } else {
      require(page.deltas.length === 0 && page.next === cursor && !page.atEnd, 'inconsistent page refusal');
    }
    return page;
  }
  async cancel(operation) { return this.#client().cancel(operation); }

  /** Start once and return its admission beside the managed delta stream. */
  async startStream(request, guarantees = undefined) {
    const admission = guarantees === undefined ? await this.start(request) : await this.startWithGuarantees(request, guarantees);
    const accepted = admission.outcome === StartOutcome.Accepted;
    let ended = !accepted;
    let cancelPromise;
    const cancellation = this.#binding.waiting?.cancellation;
    let listening = false;
    const removeAbortListener = () => {
      if (listening) cancellation.removeEventListener('abort', onAbort);
      listening = false;
    };
    const cancel = () => {
      if (!accepted || ended) {
        removeAbortListener();
        return Promise.resolve();
      }
      if (!cancelPromise) {
        removeAbortListener();
        cancelPromise = this.#client(0n, null).cancel(admission.operation);
      }
      return cancelPromise;
    };
    const onAbort = () => { void cancel().catch(() => undefined); };
    if (accepted && typeof cancellation?.addEventListener === 'function') {
      cancellation.addEventListener('abort', onAbort, {once: true});
      listening = true;
      if (cancellation.aborted) onAbort();
    }
    const chat = this;
    const stream = (async function* () {
      if (!accepted) {
        yield {sequence: 0n, kind: DeltaKind.End, index: 0n, part: null, usage: null, end: refused(admission)};
        return;
      }
      try {
        let cursor = 0n;
        for (;;) {
          const page = await chat.observe(admission.operation, cursor, pageDeltas, pageBytes, pageWaitMs);
          if (page.outcome !== PageOutcome.Page) throw new ObserveRefused(page.outcome);
          for (const delta of page.deltas) {
            if (delta.kind === DeltaKind.End) {
              ended = true;
              removeAbortListener();
            }
            yield delta;
          }
          cursor = page.next;
          if (page.atEnd) {
            ended = true;
            removeAbortListener();
            return;
          }
        }
      } finally {
        if (!ended) {
          // Explicit cancel also covers an accepted operation whose stream is
          // never consumed and therefore never enters this generator.
          await cancel().catch(() => undefined);
        } else {
          removeAbortListener();
        }
      }
    })();
    return {admission, stream, cancel};
  }

  /** Deltas until the end delta; leaving early cancels the accepted operation. */
  async *stream(request) {
    const opened = await this.startStream(request);
    yield* opened.stream;
  }

  /** Start request, observe it to its end and fold the deltas into the reply. */
  async complete(request) {
    const fold = new Fold();
    for await (const delta of this.stream(request)) fold.add(delta);
    const reply = fold.reply();
    require(reply !== null, 'stream ended without an end delta');
    return reply;
  }
}

// chat@3 requests of any size: inline within one frame, stored lists past it.
export {prepareChatV4, storesAgain, ChatMemory, encodeMessageList, contentUnknown, RequestCannotTravel, StorageFull, StoreForbidden, StoreRefused, StoreUnavailable, frameBytes} from './message-lists.js';
export {embedAll, embedGroups} from './embed-batches.js';

/** chat@4's Start and resumable observation, with chat@3's call bounds. */
export class ChatV4 extends ChatV3 {
  constructor(transport) { super(transport, ChatV4Client); }
}

const nearerLevel = {max: 'high', on: 'medium'};

/** A chat@4 request as chat@3 carries it, for a runtime before chat@4: null
 * when it uses stored lists or text by digest, which chat@3 lacks. A
 * reasoning level chat@3 lacks travels as the nearer one, and `approximated`
 * names the level asked for. */
export function requestV3Of(request) {
  const {messageLists = [], toolLists = [], options, ...content} = request.content;
  if (messageLists.length || toolLists.length || content.messages.some(m => m.parts.some(p => p.digest))) return null;
  const reasoning = options?.reasoning;
  const level = reasoning?.level;
  const v3 = {...newV3(), ...request, content: {...newContentV3(), ...content,
    options: options ? {...newOptionsV3(), ...options, reasoning: reasoning ? {...newChatReasoning(),
      effort: nearerLevel[level] ?? level, budget: reasoning.budget} : null} : null}};
  return {request: v3, approximated: nearerLevel[level] ? level : ''};
}

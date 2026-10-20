namespace * abstraction.inference.engine
// Engine types (architect ruling 2026-12-12, engine interface, rulings 1, 5
// and 10; inference CONTRACT.md "Engine types", INF-ET1..ET3). Each type is
// the engine-facing side of one app contract; modelhost maps the app contract
// to it once per type. chat-engine@1 is the engine side of chat@3. An engine
// author implements a type's handlers with OA's engine SDK beside the base's
// (abstraction-provider-kit/engine_base.thrift); inputs over inline_limit
// arrive as read-only views of mapped memory and output leaves through the
// language's streams.
encoding thrift_compact {}

// The wire name an engine manifest's serves lists for the chat engine type.
const string chat_engine_service = "abstraction.inference/chat-engine@1"

// One sequence that ends a generation when the model writes it.
typedef string StopSequence(length="1..256")

// Role is who wrote a message.
enum Role { system = 1, user = 2, assistant = 3, tool = 4 }(unknown="refuse",reader="act")

// MediaKind is what a message's media input holds.
enum MediaKind { image = 1, audio = 2 }(unknown="refuse",reader="act")

// GrammarKind is how a grammar constrains the output.
enum GrammarKind { gbnf = 1, json_schema = 2 }(unknown="refuse",reader="act")

// Finish is why a generation that ran to its end stopped; a cancelled or
// failed call ends with the SDK's Done instead.
enum Finish { stop = 1, length = 2, tool_calls = 3 }(unknown="grant",reader="validate")

struct Media {
 1: required MediaKind kind
 2: required string format(length="1..64")
 3: required i32 view(range="0..255")
}(unknown_fields="grant",doc="One input a message carries: its kind, its format (png, jpeg, wav, pcm_s16le) and the index of its bytes among generate's media views, a sealed section residency filled (INF-MS1). The engine reads the bytes in place.")

struct ToolCall {
 1: required string id(length="1..128")
 2: required string name(length="1..256")
 3: required string arguments(length="..32768")
 4: optional i32 arguments_bytes(range="0..2147483647",omit="absent")
}(unknown_fields="grant",doc="One tool call an assistant made: its id, the tool's name and its arguments as JSON text. arguments carries a call's arguments up to 32 KiB. Larger arguments leave arguments empty and set arguments_bytes, their length: a call of the history sends them on generate's texts stream after its message's text and reasoning, and a generated call on generate's arguments stream.")

struct Message {
 1: required Role role
 2: optional i32 text_bytes(range="0..2147483647",omit="zero")
 3: optional list<Media> media(length="..256",omit="zero")
 4: optional list<ToolCall> tool_calls(length="..16",omit="zero")
 5: optional string tool_call_id(length="..128",omit="zero")
 6: optional i32 reasoning_bytes(range="0..2147483647",omit="zero")
 7: optional i32 call_count(range="0..2147483647",omit="absent")
}(unknown_fields="grant",doc="One message of the conversation, one record of generate's messages stream. The engine applies the model's own chat template and tokenizer. text_bytes and reasoning_bytes are the lengths of the message's text and of an assistant turn's replayed reasoning on generate's texts stream, followed there by the arguments of each of its calls that sets arguments_bytes. media are the message's inputs in order. call_count is how many records of generate's calls stream are this assistant message's calls, in order; a writer that sets it leaves tool_calls empty, and tool_calls carries at most 16 calls for an engine package from before the calls stream; tool_call_id names the call a tool message answers.")

struct Tool {
 1: required string name(length="1..256")
 2: optional i32 description_bytes(range="0..2147483647",omit="zero")
 3: required i32 parameters_bytes(range="0..2147483647")
}(unknown_fields="grant",doc="One tool the model may call: its name, and the lengths of its description and of its parameters as JSON Schema text on generate's texts stream.")

struct Sampling {
 1: optional i32 temperature_milli(range="0..100000",omit="absent")
 2: optional i32 top_p_milli(range="0..1000",omit="absent")
 3: optional i32 top_k(range="0..",omit="absent")
 4: optional i32 min_p_milli(range="0..1000",omit="absent")
 5: optional i32 repeat_penalty_milli(range="0..100000",omit="absent")
 6: optional i32 presence_penalty_milli(range="-100000..100000",omit="absent")
 7: optional i32 frequency_penalty_milli(range="-100000..100000",omit="absent")
 8: optional i64 seed(omit="absent")
}(unknown_fields="grant",doc="Sampling settings in thousandths, so a temperature of 0.7 is 700. An absent setting is the model's default.")

struct Grammar {
 1: required GrammarKind kind
 2: required string text(length="1..65536")
}(unknown_fields="grant",doc="A constraint on the output: GBNF text or a JSON Schema.")

struct CacheKey {
 1: required string key(length="1..128")
 2: required binary salt(length="16..64")
}(unknown_fields="grant",doc="The conversation's prompt-cache key and the calling app's salt. The engine reuses a cached prefix only for the same key and salt, so one app's cache never answers another's.")

struct Draft {
 1: required string model(length="1..128")
 2: optional i32 max_tokens(range="1..64",omit="absent")
}(unknown_fields="grant",doc="Speculative decoding with a loaded draft model: its name and the most tokens it drafts per step.")

struct AdapterUse {
 1: required string adapter(length="1..128")
 2: optional i32 scale_milli(range="-100000..100000",omit="absent")
}(unknown_fields="grant",doc="A loaded adapter this request applies, with its scale in thousandths; absent is 1000.")

struct Generate {
 1: required string model(length="1..128")
 2: optional list<Tool> tools(length="..128",omit="zero")
 3: optional Sampling sampling(omit="absent")
 4: optional Grammar grammar(omit="absent")
 5: required i32 max_tokens(range="0..")
 6: optional list<StopSequence> stop(length="..16",omit="zero")
 7: optional CacheKey cache(omit="absent")
 8: optional Draft draft(omit="absent")
 9: optional list<AdapterUse> adapters(length="..16",omit="zero")
 10: optional i32 priority(range="-1000..1000",omit="zero")
}(unknown_fields="grant",doc="Generate from a loaded model. Requests run concurrently and the engine batches them. The conversation arrives on generate's messages and texts streams. max_tokens 0 fills the cache and generates nothing, which is preload@1. cache names the prefix the engine reuses; draft, adapters and priority apply to this request alone.")

struct TokenIds {
 1: required list<i32> ids(length="1..4096")
}(unknown_fields="grant",doc="The token ids of the text a generate handler flushed since its last TokenIds.")

struct Usage {
 1: required i64 prompt_tokens(range="0..")
 2: required i64 completion_tokens(range="0..")
}(unknown_fields="grant",doc="Token counts of one generation. prompt_tokens includes cached tokens.")

struct Generated {
 1: required Finish finish
 2: required Usage usage
 3: required i64 prefill_ms(range="0..")
 4: required i64 cached_tokens(range="0..")
 5: optional list<ToolCall> tool_calls(length="..16",omit="zero")
}(unknown_fields="grant",doc="The result of a generation that ran to its end: why it stopped, its usage, the milliseconds of prompt processing, how many prompt tokens came from the cache, and the tool calls the engine parsed from the output. An engine package with generate's tool_calls stream sends its calls there and leaves tool_calls empty; tool_calls carries at most 16 calls for a host from before that stream. A call whose arguments_bytes is set leaves its arguments on generate's arguments stream, in the order of its calls.")

service ChatEngine {
 Generated generate(1: Generate request, 2: list<Message> messages(stream="in"), 3: binary texts(stream="in"), 4: list<binary> media(length="..256",view="mapped"), 5: binary text(stream="out"), 6: binary reasoning(stream="out"), 7: binary arguments(stream="out"), 8: list<ToolCall> calls(stream="in"), 9: list<ToolCall> tool_calls(stream="out"))(events="TokenIds",doc="Generate from a loaded model. messages arrive one record at a time, oldest first, and calls holds the history's tool calls one record each, in message order, as each message's call_count names. texts holds, in order, each tool's description and parameters, then each message's text, reasoning and the arguments of its tool calls that set arguments_bytes, each as many bytes as its record names, carried in pieces. media are the requests' images and audio as read-only views, which Media names by index. The answer leaves through text and the reasoning the model's template separates from it through reasoning; each flush is one event, and the engine flushes at most once per engine step. TokenIds carry the ids of the flushed text. arguments carries the arguments of the calls in Generated that set arguments_bytes, in order, each as many bytes as arguments_bytes names. tool_calls carries each generated call, one record each, as the engine parses it; their count has no bound of OA's own. The handler returns Generated; a cancelled or failed call ends with the SDK's Done.")
 void save_cache(1: CacheKey cache, 2: binary saved(stream="out"))(doc="Write the KV cache held for cache to saved, so a restarted engine can restore it (CC-L3 encrypts the saved bytes).")
 void restore_cache(1: CacheKey cache, 2: binary saved(view="mapped"))(doc="Restore a saved KV cache for cache from a read-only view of the saved bytes.")
}(wire_name="abstraction.inference/chat-engine@1",doc="The chat engine type, the engine side of chat@3: messages stay messages, and the engine applies the model's own chat template and tokenizer.")

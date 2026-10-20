#pragma once
// A chat@4 request of any size. A request whose encoding fits one IPC frame
// travels inline, as one Start. A larger one keeps its newest messages, tools
// and options inline and names its older messages by stored message lists:
// runs of whole messages cut from the oldest, each closing when the next
// message would take its encoding past one frame, so earlier turns keep their
// digests. A part whose message exceeds a frame is stored on its own and named
// by ChatInputPart::digest. Storage gets only what Missing reports the store
// lacks, through content-writer@1 in 64 KiB appends; the library holds one
// stored piece's encoding at a time. A store that answers forbidden keeps this
// program's chats inline for the life of the ChatStore.
// Link abstraction::storage_client beside abstraction::inference_api.
#include <abstraction/inference/api/rec.h>
#include <abstraction/ipc/frame.hpp>
#include <abstraction/storage/client.hpp>
#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <deque>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace abstraction::inference {

// A request that cannot travel: no store, an upload refused otherwise, a
// second content:unknown, or an inline remainder past one frame. A caller
// reports it as the host's context overflow; why says the cause.
struct RequestCannotTravel : std::runtime_error {
 std::string why;
 explicit RequestCannotTravel(std::string w)
     : std::runtime_error("OpenAbstractions: this chat request cannot travel (" + w + ")"), why(std::move(w)) {}
};

// The store refused this program's chat text (Missing or Begin forbidden).
struct StoreForbidden : std::runtime_error {
 StoreForbidden() : std::runtime_error("OpenAbstractions: this program may not store chat text") {}
};

// The store could not answer now: busy, unavailable, an upload cut short
// or out of step, or a connection that dropped. The request travels when
// the caller tries again; it is never the host's context overflow.
struct StoreUnavailable : std::runtime_error {
 std::string word;
 explicit StoreUnavailable(std::string w)
     : std::runtime_error("OpenAbstractions: the content store cannot take this chat now (" + w + ")"), word(std::move(w)) {}
};

// The store refused this chat's text and answers the same when asked again:
// a conflict, a failed or untrusted call, a second mismatch, or a second
// content:unknown after everything was stored. word is the store's word.
struct StoreRefused : std::runtime_error {
 std::string word;
 explicit StoreRefused(std::string w)
     : std::runtime_error("OpenAbstractions: the content store refused this chat (" + w + ")"), word(std::move(w)) {}
};

// The store refused an upload for room; the same request travels once there is room.
struct StorageFull : std::runtime_error {
 StorageFull() : std::runtime_error("OpenAbstractions: the content store has no room") {}
};

namespace chat_store_detail {

// SHA-256 over a byte stream, written here so the library takes no
// third-party code.
class Sha256 {
public:
 Sha256() { reset(); }
 void update(std::string_view data) {
  for (unsigned char c : data) {
   block_[used_++] = c;
   ++bytes_;
   if (used_ == 64) { compress(); used_ = 0; }
  }
 }
 std::string digest() {
  const std::uint64_t bits = bytes_ * 8;
  block_[used_++] = 0x80;
  if (used_ > 56) { while (used_ < 64) block_[used_++] = 0; compress(); used_ = 0; }
  while (used_ < 56) block_[used_++] = 0;
  for (int i = 7; i >= 0; --i) block_[used_++] = static_cast<unsigned char>(bits >> (i * 8));
  compress();
  static const char hex[] = "0123456789abcdef";
  std::string out = "sha256:";
  for (auto w : h_) for (int i = 3; i >= 0; --i) { auto b = static_cast<unsigned>(w >> (i * 8)) & 0xffu; out.push_back(hex[b >> 4]); out.push_back(hex[b & 15]); }
  reset();
  return out;
 }
private:
 static std::uint32_t rotr(std::uint32_t x, int n) { return (x >> n) | (x << (32 - n)); }
 void reset() {
  h_ = {0x6a09e667u, 0xbb67ae85u, 0x3c6ef372u, 0xa54ff53au, 0x510e527fu, 0x9b05688cu, 0x1f83d9abu, 0x5be0cd19u};
  used_ = 0; bytes_ = 0;
 }
 void compress() {
  static const std::uint32_t k[64] = {
   0x428a2f98u,0x71374491u,0xb5c0fbcfu,0xe9b5dba5u,0x3956c25bu,0x59f111f1u,0x923f82a4u,0xab1c5ed5u,
   0xd807aa98u,0x12835b01u,0x243185beu,0x550c7dc3u,0x72be5d74u,0x80deb1feu,0x9bdc06a7u,0xc19bf174u,
   0xe49b69c1u,0xefbe4786u,0x0fc19dc6u,0x240ca1ccu,0x2de92c6fu,0x4a7484aau,0x5cb0a9dcu,0x76f988dau,
   0x983e5152u,0xa831c66du,0xb00327c8u,0xbf597fc7u,0xc6e00bf3u,0xd5a79147u,0x06ca6351u,0x14292967u,
   0x27b70a85u,0x2e1b2138u,0x4d2c6dfcu,0x53380d13u,0x650a7354u,0x766a0abbu,0x81c2c92eu,0x92722c85u,
   0xa2bfe8a1u,0xa81a664bu,0xc24b8b70u,0xc76c51a3u,0xd192e819u,0xd6990624u,0xf40e3585u,0x106aa070u,
   0x19a4c116u,0x1e376c08u,0x2748774cu,0x34b0bcb5u,0x391c0cb3u,0x4ed8aa4au,0x5b9cca4fu,0x682e6ff3u,
   0x748f82eeu,0x78a5636fu,0x84c87814u,0x8cc70208u,0x90befffau,0xa4506cebu,0xbef9a3f7u,0xc67178f2u};
  std::uint32_t w[64];
  for (int i = 0; i < 16; ++i)
   w[i] = (std::uint32_t(block_[i*4]) << 24) | (std::uint32_t(block_[i*4+1]) << 16) | (std::uint32_t(block_[i*4+2]) << 8) | block_[i*4+3];
  for (int i = 16; i < 64; ++i) {
   auto s0 = rotr(w[i-15], 7) ^ rotr(w[i-15], 18) ^ (w[i-15] >> 3);
   auto s1 = rotr(w[i-2], 17) ^ rotr(w[i-2], 19) ^ (w[i-2] >> 10);
   w[i] = w[i-16] + s0 + w[i-7] + s1;
  }
  auto a = h_[0], b = h_[1], c = h_[2], d = h_[3], e = h_[4], f = h_[5], g = h_[6], h = h_[7];
  for (int i = 0; i < 64; ++i) {
   auto t1 = h + (rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)) + ((e & f) ^ (~e & g)) + k[i] + w[i];
   auto t2 = (rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)) + ((a & b) ^ (a & c) ^ (b & c));
   h = g; g = f; f = e; e = d + t1; d = c; c = b; b = a; a = t1 + t2;
  }
  h_[0] += a; h_[1] += b; h_[2] += c; h_[3] += d; h_[4] += e; h_[5] += f; h_[6] += g; h_[7] += h;
 }
 std::array<std::uint32_t, 8> h_{};
 std::array<unsigned char, 64> block_{};
 std::size_t used_ = 0;
 std::uint64_t bytes_ = 0;
};

inline std::string digest_of(std::string_view bytes) { Sha256 s; s.update(bytes); return s.digest(); }

constexpr std::size_t kListOverhead = 2;  // "[" and "]"
constexpr std::size_t kEntryOverhead = 1; // ","
constexpr std::size_t kMissingBatch = 256;

inline std::string message_encoding(const api::ChatMessage& m) { return api::detail::encode_chat_message_at(m, 1); }
inline std::size_t request_size(const api::RequestV4& r) { return api::detail::encode_request_v4_at(r, 0).size(); }

// text_bytes is a lower bound on the request's encoding.
inline std::size_t text_bytes(const api::RequestV4& r) {
 std::size_t n = 0;
 for (const auto& m : r.content.messages) for (const auto& p : m.parts) n += p.text.size() + p.arguments.size();
 for (const auto& t : r.content.tools) n += t.description.size() + t.parameters.size();
 return n;
}

// A list item: a message, or a tool when tool is set, and its encoding's size.
struct Item {
 api::ChatMessage message;
 std::size_t size = 0;
 std::optional<api::ChatTool> tool;
 std::string encode() const { return tool ? api::detail::encode_chat_tool_at(*tool, 1) : message_encoding(message); }
};

// A stored object: its digest, its size, and read(offset, n, part), which
// fills part with n of its bytes from offset when it is uploaded.
struct Piece {
 std::string digest;
 std::size_t size = 0;
 std::function<void(std::int64_t, std::int64_t, std::vector<std::uint8_t>&)> read;
};

// The stored list of items: '[', each item's encoding at depth 1 joined by
// ',', ']'.
inline std::string list_bytes(const std::vector<Item>& items) {
 std::string out = "[";
 for (std::size_t i = 0; i < items.size(); ++i) { if (i) out.push_back(','); out += items[i].encode(); }
 out.push_back(']');
 return out;
}

// A list's bytes, read a slice at a time: one item's encoding is held at once.
struct ListSource {
 std::vector<Item> items;
 std::vector<std::size_t> start; // where each item's encoding begins
 std::size_t size = 0;
 std::size_t held = static_cast<std::size_t>(-1);
 std::string encoding;
 void read(std::int64_t offset, std::int64_t n, std::vector<std::uint8_t>& part) {
  part.clear();
  auto pos = static_cast<std::size_t>(offset);
  const auto end = pos + static_cast<std::size_t>(n);
  while (pos < end) {
   if (pos == 0) { part.push_back('['); ++pos; continue; }
   if (pos == size - 1) { part.push_back(']'); ++pos; continue; }
   const auto i = static_cast<std::size_t>(std::upper_bound(start.begin(), start.end(), pos) - start.begin()) - 1;
   const auto local = pos - start[i];
   if (local == items[i].size) { part.push_back(','); ++pos; continue; }
   if (held != i) { encoding = items[i].encode(); held = i; }
   const auto take = std::min(items[i].size - local, end - pos);
   part.insert(part.end(), encoding.begin() + static_cast<std::ptrdiff_t>(local), encoding.begin() + static_cast<std::ptrdiff_t>(local + take));
   pos += take;
  }
 }
};

inline Piece list_piece(std::vector<Item> items) {
 const auto b = list_bytes(items);
 auto source = std::make_shared<ListSource>();
 source->items = std::move(items);
 std::size_t at = 1;
 for (const auto& it : source->items) { source->start.push_back(at); at += it.size + 1; }
 source->size = b.size();
 return Piece{digest_of(b), b.size(), [source](std::int64_t o, std::int64_t n, std::vector<std::uint8_t>& part) { source->read(o, n, part); }};
}

inline std::size_t list_size(const std::vector<Item>& items) {
 std::size_t n = kListOverhead - kEntryOverhead;
 for (const auto& it : items) n += it.size + kEntryOverhead;
 return n;
}

// store_large_parts returns m with each text, tool result and tool call
// argument that alone passes one frame stored on its own, largest first,
// until the message fits room. Smaller parts stay inline: a message that
// still passes room is a list of its own.
inline Item store_large_parts(api::ChatMessage m, std::size_t room, std::size_t frame, std::map<std::string, Piece>& pieces) {
 auto size = message_encoding(m).size();
 if (size <= room) return Item{std::move(m), size};
 std::vector<std::size_t> order;
 for (std::size_t i = 0; i < m.parts.size(); ++i) {
  const auto k = m.parts[i].kind;
  if (k == api::PartKind::Text || k == api::PartKind::ToolCall || k == api::PartKind::ToolResult) order.push_back(i);
 }
 auto weight = [&](std::size_t i) { return std::max(m.parts[i].text.size(), m.parts[i].arguments.size()); };
 std::stable_sort(order.begin(), order.end(), [&](std::size_t a, std::size_t c) { return weight(a) > weight(c); });
 for (auto i : order) {
  if (size <= frame) break;
  auto& field = m.parts[i].kind == api::PartKind::ToolCall ? m.parts[i].arguments : m.parts[i].text;
  if (field.empty()) continue;
  if (field.size() <= frame) break;
  const auto before = api::detail::encode_chat_input_part_at(m.parts[i], 2).size();
  auto text = std::make_shared<std::string>(std::move(field));
  field.clear();
  const auto digest = digest_of(*text);
  pieces[digest] = Piece{digest, text->size(), [text](std::int64_t o, std::int64_t n, std::vector<std::uint8_t>& part) {
   part.assign(text->begin() + o, text->begin() + o + n);
  }};
  m.parts[i].digest = digest;
  // The message's size follows from the part's change; re-encoding the whole
  // message per stored part costs its size times its part count.
  size = size - before + api::detail::encode_chat_input_part_at(m.parts[i], 2).size();
  if (size <= room) break;
 }
 size = message_encoding(m).size();
 return Item{std::move(m), size};
}

// down is r as chat@3 spells it, its level the nearest chat@3 word (max reads
// as high, on as medium; another unknown level is left out); none for a
// request with stored message or tool lists or text parts by digest, which
// chat@3 lacks.
inline std::optional<api::RequestV3> down(const api::RequestV4& r) {
 if (!r.content.message_lists.empty() || !r.content.tool_lists.empty()) return std::nullopt;
 for (const auto& m : r.content.messages)
  for (const auto& p : m.parts)
   if (!p.digest.empty() && p.kind != api::PartKind::Image) return std::nullopt;
 api::RequestV3 o;
 o.identity = r.identity; o.target = r.target; o.model_ref = r.model_ref; o.conversation = r.conversation; o.use = r.use;
 const auto& c = r.content;
 o.content.messages = c.messages; o.content.tools = c.tools; o.content.extensions = c.extensions;
 o.content.required_extensions = c.required_extensions; o.content.guarantees = c.guarantees; o.content.credential = c.credential;
 if (const auto& v = c.options) {
  api::ChatOptions opt;
  opt.max_output = v->max_output; opt.temperature = v->temperature; opt.stop = v->stop; opt.json_schema = v->json_schema;
  opt.tool_choice = v->tool_choice; opt.parallel_tools = v->parallel_tools;
  if (v->reasoning) {
   const auto& level = v->reasoning->level;
   const auto effort = level == "max" ? std::optional(api::ChatReasoningEffort::High)
                       : level == "on" ? std::optional(api::ChatReasoningEffort::Medium)
                                       : api::parse_chat_reasoning_effort(level);
   if (effort) opt.reasoning = api::ChatReasoning{*effort, v->reasoning->budget};
  }
  o.content.options = opt;
 }
 return o;
}

template <class E> std::string outcome_name(E e) { return std::string(storage::content::wire_name(e)); }

} // namespace chat_store_detail

// ChatStore sends chat@4 requests of any size through a runtime's chat
// endpoint and its content store. Copies share the inline-only state, and
// start may run on several threads at once.
class ChatStore {
public:
 ChatStore(std::string chat_endpoint, storage::Client reader, storage::Writer writer)
     : chat_(std::move(chat_endpoint)), reader_(std::move(reader)), writer_(std::move(writer)) {}
 // The chat call's server check, cancellation and deadline, as Chat takes
 // them; the reader and writer carry their own.
 ChatStore with_server_expectation(std::optional<ipc::ServerExpectation> server) const { auto copy = *this; copy.server_ = std::move(server); return copy; }
 ChatStore with_cancellation(ipc::CancellationToken token) const { auto copy = *this; copy.cancellation_ = std::move(token); return copy; }
 ChatStore with_deadline(std::optional<ipc::Deadline> deadline) const { auto copy = *this; copy.deadline_ = deadline; return copy; }

 // prepare is r as it travels: r itself when it fits one frame, else its
 // older messages as stored lists, uploaded where Missing reports them
 // lacking. everything uploads every piece without asking Missing.
 api::RequestV4 prepare(const api::RequestV4& r, bool everything = false) const { return prepare_at(r, ipc::kDefaultMaxFrame, everything); }

 api::RequestV4 prepare_at(const api::RequestV4& r, std::size_t frame, bool everything) const {
  std::map<std::string, chat_store_detail::Piece> pieces;
  auto sent = cut(r, frame, pieces);
  if (!pieces.empty()) upload(pieces, everything);
  return sent;
 }

 // cut is r as it travels within frame, the lists and parts it names added
 // to pieces: r itself when it fits, else tools in tool lists, each part
 // that alone passes a frame by digest, and earlier messages in message
 // lists, the newest too when it alone passes a frame. Every client cuts
 // the same lists, so a chat continued from another client re-uses them.
 // A message or tool the encoder refuses, such as one past 64 MiB
 // encoded, cannot travel either.
 static api::RequestV4 cut(const api::RequestV4& r, std::size_t frame, std::map<std::string, chat_store_detail::Piece>& pieces) {
  try {
   return cut_within(r, frame, pieces);
  } catch (const api::Refusal& e) {
   throw RequestCannotTravel(std::string("the encoder refused it: ") + e.word);
  }
 }

private:
 static api::RequestV4 cut_within(const api::RequestV4& r, std::size_t frame, std::map<std::string, chat_store_detail::Piece>& pieces) {
  using namespace chat_store_detail;
  if (text_bytes(r) <= frame) {
   // Counts past the inline fields' bounds refuse to encode; such a request
   // is cut.
   try {
    if (request_size(r) <= frame) return r;
   } catch (const api::Refusal&) {
   }
  }
  const auto& messages = r.content.messages;
  if (messages.empty()) throw RequestCannotTravel("no messages");
  // Tools go into tool lists greedily from the first; a tool that alone
  // passes a frame is a list of its own.
  auto base = r;
  base.content.tools.clear();
  base.content.tool_lists.clear();
  base.content.message_lists.clear();
  std::size_t listed_tools = 0;
  {
   std::vector<Item> run;
   std::size_t size = kListOverhead - kEntryOverhead;
   auto close = [&] {
    if (run.empty()) return;
    auto p = list_piece(std::move(run));
    base.content.tool_lists.push_back(p.digest);
    pieces[p.digest] = std::move(p);
    run.clear();
    size = kListOverhead - kEntryOverhead;
   };
   for (const auto& t : r.content.tools) {
    Item it;
    it.tool = t;
    it.size = api::detail::encode_chat_tool_at(t, 1).size();
    if (!run.empty() && size + it.size + kEntryOverhead > frame) close();
    size += it.size + kEntryOverhead;
    run.push_back(std::move(it));
    ++listed_tools;
   }
   close();
  }
  auto head = base;
  head.content.messages.assign(messages.end() - 1, messages.end());
  const auto fixed = request_size(head);
  if (fixed - message_encoding(messages.back()).size() > frame) throw RequestCannotTravel("the options exceed a frame");
  const auto room = frame - kListOverhead - kEntryOverhead;
  std::vector<Item> items;
  items.reserve(messages.size());
  for (const auto& m : messages) items.push_back(store_large_parts(m, room, frame, pieces));
  // Closed lists from the oldest message.
  std::vector<std::vector<Item>> closed;
  std::vector<Item> run;
  std::size_t run_size = kListOverhead;
  for (std::size_t i = 0; i + 1 < items.size(); ++i) {
   if (!run.empty() && run_size + items[i].size + kEntryOverhead > frame) { closed.push_back(std::move(run)); run.clear(); run_size = kListOverhead; }
   run_size += items[i].size + kEntryOverhead;
   run.push_back(std::move(items[i]));
  }
  // The open run stays inline beside the newest message when it fits;
  // otherwise it is stored too, oldest first, until the rest fits.
  const auto newest_size = items.back().size;
  std::deque<Item> inline_items(run.begin(), run.end());
  inline_items.push_back(std::move(items.back()));
  auto inline_size = [&](std::size_t from) {
   std::size_t n = fixed - newest_size;
   for (std::size_t i = from; i < inline_items.size(); ++i) n += inline_items[i].size + kEntryOverhead;
   return n;
  };
  if (inline_size(0) > frame) {
   std::size_t cut = 0;
   while (cut < run.size() && inline_size(cut + 1) > frame) ++cut;
   cut = std::min(cut + 1, run.size());
   if (cut) closed.emplace_back(inline_items.begin(), inline_items.begin() + static_cast<std::ptrdiff_t>(cut));
   inline_items.erase(inline_items.begin(), inline_items.begin() + static_cast<std::ptrdiff_t>(cut));
  }
  std::vector<Piece> lists;
  for (const auto& list : closed) lists.push_back(list_piece(list));
  // Inline messages sit deeper in the request than in a list; while the
  // request still exceeds a frame, its oldest inline message is stored too,
  // joining the newest list while that list still fits one frame. The
  // newest message goes too when it alone passes one frame, which leaves
  // messages empty.
  api::RequestV4 sent;
  for (;;) {
   sent = base;
   sent.content.messages.clear();
   for (const auto& it : inline_items) sent.content.messages.push_back(it.message);
   for (const auto& p : lists) sent.content.message_lists.push_back(p.digest);
   if (request_size(sent) <= frame) break;
   if (inline_items.empty()) throw RequestCannotTravel("the options exceed a frame");
   auto moved = std::move(inline_items.front());
   inline_items.pop_front();
   if (!closed.empty() && list_size(closed.back()) + moved.size + kEntryOverhead <= frame) {
    closed.back().push_back(std::move(moved));
    lists.back() = list_piece(closed.back());
   } else {
    closed.push_back({std::move(moved)});
    lists.push_back(list_piece(closed.back()));
   }
  }
  check_counts(r, closed, inline_items, listed_tools);
  for (auto& p : lists) pieces[p.digest] = std::move(p);
  return sent;
 }

 // check_counts refuses a cut that lost a message, a part or a tool: the
 // messages, parts and tools given are those sent, inline and in lists.
 static void check_counts(const api::RequestV4& r, const std::vector<std::vector<chat_store_detail::Item>>& closed,
                          const std::deque<chat_store_detail::Item>& inline_items, std::size_t listed_tools) {
  std::size_t messages = 0, parts = 0, given_parts = 0;
  for (const auto& m : r.content.messages) given_parts += m.parts.size();
  for (const auto& list : closed) for (const auto& it : list) { ++messages; parts += it.message.parts.size(); }
  for (const auto& it : inline_items) { ++messages; parts += it.message.parts.size(); }
  if (messages != r.content.messages.size() || parts != given_parts || listed_tools != r.content.tools.size())
   throw RequestCannotTravel("the cut lost a message, part or tool");
 }

public:
 // start sends r: inline when it fits or once the store refused this
 // program's chat text, else through stored lists, sending everything once
 // more after content:unknown. Running out of memory is RequestCannotTravel.
 api::ChatAdmission start(const api::RequestV4& r) const {
  try {
   return start_once(r);
  } catch (const std::bad_alloc&) {
   throw RequestCannotTravel("memory: the request does not fit in this process's memory");
  }
 }

 bool inline_only() const { return inline_only_->load(); }

private:
 api::ChatAdmission start_once(const api::RequestV4& r) const {
  bool asked = false;
  for (bool everything = false;; everything = true) {
   if (inline_only_->load()) {
    const auto size = chat_store_detail::request_size(r);
    if (size <= ipc::kDefaultMaxFrame) return send(r);
    // Past one frame while refused: ask the store once more, as an updated
    // runtime or a permission granted since stores the text.
    if (asked || !stores_again())
     throw RequestCannotTravel("content:forbidden: this program may not store chat text, and the request is " + std::to_string(size) +
                               " bytes inline, past one frame of " + std::to_string(ipc::kDefaultMaxFrame));
    asked = true;
    inline_only_->store(false);
   }
   api::RequestV4 sent;
   try {
    sent = prepare(r, everything);
   } catch (const StoreForbidden&) {
    if (!inline_only_->exchange(true))
     std::fprintf(stderr, "OpenAbstractions: the content store refused this program's chat text (forbidden); its chats go inline while it refuses\n");
    asked = true;
    continue;
   }
   auto a = send(sent);
   const bool stored = !sent.content.message_lists.empty() || !sent.content.tool_lists.empty();
   if (!stored || !content_unknown(a)) return a;
   if (everything) throw StoreRefused("content:unknown");
  }
 }

 // stores_again reports a store that answers Missing for this program again.
 bool stores_again() const {
  try {
   const auto answer = reader_.missing({"sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"});
   return chat_store_detail::outcome_name(answer.outcome) == "answered";
  } catch (const std::exception&) {
   return false;
  }
 }

 // older_runtime reports a store call a runtime before 0.9.1 does not serve.
 static bool older_runtime(const storage::content::ServiceError& e) {
  return e.code == "unknown_method" || e.code == "unknown_service" || e.code == "unknown_version";
 }

 // store_word throws what one store answer means to the caller: op names
 // the call, word its outcome.
 [[noreturn]] static void store_word(const std::string& op, const std::string& word) {
  if (word == "forbidden") throw StoreForbidden();
  if (word == "exhausted") throw StorageFull();
  for (const char* w : {"busy", "unavailable", "gap", "out_of_order", "incomplete"})
   if (word == w) throw StoreUnavailable(op + " " + word);
  for (const char* w : {"unsupported", "too_large", "invalid"})
   if (word == w) throw RequestCannotTravel("the store refused the upload (" + op + " " + word + ")");
  throw StoreRefused(op + " " + word);
 }

 // store_failed throws what a failed store call means: an older runtime
 // cannot travel, a dropped connection is retried, anything else is refused.
 [[noreturn]] static void store_failed(const storage::content::ServiceError& e) {
  if (older_runtime(e)) throw RequestCannotTravel("the runtime takes chat@3 only");
  throw StoreRefused(e.code);
 }
 [[noreturn]] static void store_failed(const ipc::FrameError& e) {
  switch (e.status) {
  case ipc::Status::Disconnected: case ipc::Status::IoError: case ipc::Status::OpenIoError:
   throw StoreUnavailable(e.what());
  default:
   throw StoreRefused(e.what());
  }
 }

 static bool content_unknown(const api::ChatAdmission& a) {
  return a.outcome == api::ChatStartOutcome::Invalid && a.reason.substr(0, a.reason.find(": ")) == "content:unknown";
 }

 // send starts r on chat@4 and, on a runtime before 0.9.1 that lacks it, on
 // chat@3: inline only, its reasoning level the nearest chat@3 word.
 api::ChatAdmission send(const api::RequestV4& r) const {
  auto transport = ipc::FrameTransport(chat_, ipc::kNoCallLimit, ipc::kDefaultMaxFrame)
                       .with_server_expectation(server_)
                       .with_cancellation(cancellation_);
  if (deadline_) transport = transport.with_call_deadline(*deadline_);
  try {
   api::ChatV4Client<ipc::FrameTransport> client(transport);
   return client.start(r);
  } catch (const api::ServiceError& e) {
   if (e.code != "unknown_method" && e.code != "unknown_service" && e.code != "unknown_version") throw;
  }
  auto older = chat_store_detail::down(r);
  if (!older) throw RequestCannotTravel("the runtime takes chat@3 only");
  api::ChatV3Client<ipc::FrameTransport> client(transport);
  return client.start(*older);
 }

 void upload(const std::map<std::string, chat_store_detail::Piece>& pieces, bool everything) const {
  using namespace chat_store_detail;
  std::vector<std::string> digests;
  for (const auto& [d, _] : pieces) digests.push_back(d);
  std::vector<std::string> lacking;
  for (std::size_t i = 0; i < digests.size(); i += kMissingBatch) {
   std::vector<std::string> batch(digests.begin() + static_cast<std::ptrdiff_t>(i),
                                  digests.begin() + static_cast<std::ptrdiff_t>(std::min(digests.size(), i + kMissingBatch)));
   if (everything) { lacking.insert(lacking.end(), batch.begin(), batch.end()); continue; }
   storage::content::MissingResult answer;
   try {
    answer = reader_.missing(batch);
   } catch (const storage::content::ServiceError& e) {
    store_failed(e);
   } catch (const ipc::FrameError& e) {
    store_failed(e);
   }
   const auto outcome = outcome_name(answer.outcome);
   if (outcome != "answered") store_word("missing", outcome);
   lacking.insert(lacking.end(), answer.missing.begin(), answer.missing.end());
  }
  for (const auto& d : lacking) {
   const auto it = pieces.find(d);
   if (it != pieces.end()) upload_one(it->second);
  }
 }

 // upload_one stores one piece; a commit that mismatches stores it once
 // more, and a second mismatch is refused.
 void upload_one(const chat_store_detail::Piece& p) const {
  using namespace chat_store_detail;
  for (int attempt = 0;; ++attempt) {
   try {
    writer_.write_from(storage::Writer::new_request_id(), p.digest, static_cast<std::int64_t>(p.size), p.read);
    return;
   } catch (const storage::content::ServiceError& e) {
    store_failed(e);
   } catch (const ipc::FrameError& e) {
    store_failed(e);
   } catch (const storage::WriteOutcome& e) {
    if (e.operation == "commit" && e.outcome == "mismatch" && attempt == 0) continue;
    store_word(e.operation, e.outcome);
   }
  }
 }

 std::string chat_;
 storage::Client reader_;
 storage::Writer writer_;
 std::optional<ipc::ServerExpectation> server_;
 ipc::CancellationToken cancellation_;
 std::optional<ipc::Deadline> deadline_;
 std::shared_ptr<std::atomic<bool>> inline_only_ = std::make_shared<std::atomic<bool>>(false);
};

} // namespace abstraction::inference

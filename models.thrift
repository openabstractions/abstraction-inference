namespace * abstraction.inference.models
include "../abstraction-rights/rights.thrift"
encoding json { escape="minimal" indent="2" map_keys="utf8-bytes" numbers="integer-decimal" opaque="verbatim" terminator="newline" duplicate_keys="refuse" depth_limit="64" }
refusal {
 1: malformed(stage="grammar")
 2: bad_string(stage="grammar")
 3: number_spelling(stage="grammar")
 4: wrong_type(stage="grammar")
 5: depth_exceeded(stage="grammar")
 6: duplicate_key(stage="grammar")
 7: duplicate_field(stage="structure")
 8: unknown_field(stage="structure")
 9: missing_field(stage="structure")
 10: bad_enum(stage="structure")
 11: bad_value(stage="structure")
 12: trailing_bytes(stage="document")
}
// models@1: the models a model server can serve now. A server whose list
// changes while it runs (new checkpoints, new saved workflows) serves this
// beside its chat, image or other inference services. OA's runtime reads it
// from every server it routes to and lists those models to apps; an app reads
// models from the runtime, never from a server. It is the native form of
// OpenAI's GET /v1/models.
// Listing a model grants nobody the use of it: each inference call is still
// decided for its caller.

// A modality is a use: chat, embed, transcription, speech, image, live or video.
// The list grows; a reader skips an entry whose modality it does not know.
typedef string Modality(length="1..128",pattern="no_control")
// A model's name is the name a caller passes as the model in this server's
// inference requests.
typedef string ModelName(length="1..256",pattern="no_control")

struct ServedModel {
 1: required Modality modality
 2: required ModelName model
}(unknown_fields="grant",doc="One model the server can serve now, for one modality. A model served for two modalities is two entries.")

enum ModelListOutcome { 1: listed 2: forbidden 3: unavailable 4: invalid 5: gap }(unknown="refuse",reader="act")
struct ModelList {
 1: required ModelListOutcome outcome
 2: required list<ServedModel> models(length="0..256")
 3: required string next(length="0..256",pattern="no_control")
 4: required string version(length="0..256",pattern="no_control")
 5: optional rights.RefusalDetail refusal(omit="absent")
 6: optional string reason(omit="zero",length="0..256",pattern="no_control")
}(document="true",unknown_fields="grant",doc="One page of the server's current list. listed carries models; next is empty on the last page and otherwise continues this same list. Every page of one list carries that list's version; pass it to Observe. gap means the cursor belongs to an older list or to no list: list again from an empty cursor. forbidden (a caller the server does not serve), unavailable and invalid (a request the server cannot read) carry no models, an empty next and an empty version; forbidden carries the refusal record, and unavailable and invalid carry reason as domain:word.")

enum ModelListObservationOutcome { 1: changed 2: unchanged 3: forbidden 4: unavailable 5: invalid }(unknown="refuse",reader="act")
struct ModelListObservation {
 1: required ModelListObservationOutcome outcome
 2: required string version(length="0..256",pattern="no_control")
 3: optional rights.RefusalDetail refusal(omit="absent")
 4: optional string reason(omit="zero",length="0..256",pattern="no_control")
}(unknown_fields="grant",doc="Signal only. changed carries the current list's version: read the list again with List. unchanged carries the version the caller passed. Every other outcome carries an empty version, with the refusal record or reason as ModelList does.")

service Models {
 ModelList List(1:string cursor(length="0..256",pattern="no_control"),2:i64 limit(range="1..256"))(readonly="true",doc="Read the models this server can serve now, a page at a time. An empty cursor starts a list. A server that cannot reach its engine answers unavailable.")
 ModelListObservation Observe(1:string version(length="0..256",pattern="no_control"),2:i64 wait_ms(range="0..30000"))(readonly="true",observe="version",observe_next="version",doc="Wait up to wait_ms for the list to differ from version, then answer changed with the current version, or unchanged. An empty version, or a version of an older list, answers changed at once with the current version.")
}(wire_name="abstraction.inference/models@1",doc="The models a model server can serve now, and a wait that says when that list changes.")

namespace * abstraction.inference.speeds
include "../abstraction-rights/rights.thrift"
include "inference.thrift"
encoding json { escape="minimal" indent="2" map_keys="utf8-bytes" numbers="integer-decimal" opaque="verbatim" terminator="newline" duplicate_keys="refuse" depth_limit="64" }
refusal {
 1: malformed(stage="grammar")
 2: bad_string(stage="grammar")
 3: number_spelling(stage="grammar")
 4: wrong_type(stage="grammar")
 5: depth_exceeded(stage="grammar")
 6: duplicate_key(stage="grammar")
 7: bad_timestamp(stage="grammar")
 8: duplicate_field(stage="structure")
 9: unknown_field(stage="structure")
 10: missing_field(stage="structure")
 11: bad_enum(stage="structure")
 12: bad_value(stage="structure")
 13: trailing_bytes(stage="document")
}
// speeds@1: how fast each model runs, measured on the requests this runtime
// served. A speed belongs to one model on one engine build with one set of
// load settings, on one machine, on the resources the engine held, at one
// output size and power source. The same model on another engine or another
// machine is another speed.
//
// The runtime times each phase of a request it serves with its own clock at
// the engine's boundary, and keeps an engine's own phase times as engine
// claims. A speed carries sums of work and milliseconds, never a ratio: a
// reader divides. It carries no request content and no app name. The
// person's own tools read it: the Panel, the command line and agents acting
// for the person, under inference operator@1's admission.

// A modality is a use: chat, embed, transcription, speech, image, live or video.
// The list grows; a reader skips a speed whose modality it does not know.
typedef string Modality(length="1..128",pattern="no_control")

// A time in RFC 3339 with six fractional digits and Z (CONV-T1).
typedef string Time(write="rfc3339-micros",read="rfc3339-wide")

// What a rate counts. The modality says the direction: audio_ms is audio
// produced for speech and audio read for transcription.
enum RateUnit {
 1: input_tokens
 2: output_tokens
 3: images
 4: steps
 5: audio_ms
 6: video_ms
}(unknown="grant",reader="display")

// Whose clock timed a rate's milliseconds.
enum Clock {
 1: runtime
 2: engine
}(unknown="grant",reader="display")

// Where the machine drew power while the requests ran.
enum Power {
 1: mains
 2: battery
}(unknown="grant",reader="display")

struct Rate {
 1: required RateUnit unit
 2: required i64 amount(range="0..9223372036854775807")
 3: required i64 ms(range="1..9223372036854775807")
 4: required Clock clock
}(unknown_fields="grant",doc="Work done in one phase and that phase's milliseconds, summed over the requests a Speed covers. Each unit has its own phase: for chat, input_tokens is prompt reading (prompt tokens the engine read, without tokens reused from its cache) and output_tokens is answer writing, from the first output to the last; for embed, input_tokens is the whole call; images and steps are the generation without the model load; audio_ms and video_ms are the whole engine call. clock says whose clock timed ms. A reader computes amount per second as amount * 1000 / ms.")

struct Shape {
 1: optional i32 width(omit="zero",range="1..16384")
 2: optional i32 height(omit="zero",range="1..16384")
 3: optional i32 steps(omit="zero",range="1..10000")
 4: optional i32 fps(omit="zero",range="1..1000")
}(unknown_fields="grant",doc="The output the requests asked for, for modalities whose cost depends on it: pictures and video. steps is the denoising steps per picture or clip. Requests with another shape are another Speed.")

struct Speed {
 1: required Modality modality
 2: required string model(length="1..256",pattern="no_control")
 3: optional string model_digest(omit="zero",length="1..135",pattern="ascii_lower_token")
 4: required inference.ServedBy served_by
 5: optional string engine_settings(omit="zero",length="1..135",pattern="ascii_lower_token")
 6: optional Shape shape(omit="absent")
 7: optional Power power(omit="absent")
 8: required list<Rate> rates(length="0..16")
 9: required i64 requests(range="1..20")
 10: optional i64 load_ms(omit="absent",range="0..9223372036854775807")
 11: optional i64 first_output_ms(omit="absent",range="0..9223372036854775807")
 12: optional i64 first_output_requests(omit="zero",range="1..20")
 13: required Time updated
}(unknown_fields="grant",doc="The speed of one model in one setup, over its newest requests. model is the name the server serves it under; model_digest is the model's content digest when the server knows it, and two names with one digest are one model. served_by names the server, its engine build and the resources the engine held; its machine is absent for this runtime's own machine and names the paired machine that served otherwise. engine_settings is the digest of the engine's load settings, so a load with other settings is another Speed. rates holds one Rate per unit and clock the requests reported; a unit nobody reported is absent. requests is how many requests the sums cover, newest first, at most 20. load_ms is the newest load of the model in this setup. first_output_ms is the sum, over first_output_requests of those requests, of the time from a request's start on the engine to its first output. updated is when the newest of those requests ended.")

enum SpeedListOutcome { 1: listed 2: forbidden 3: unavailable 4: invalid 5: gap }(unknown="refuse",reader="act")
struct SpeedList {
 1: required SpeedListOutcome outcome
 2: required list<Speed> speeds(length="0..64")
 3: required string next(length="0..256",pattern="no_control")
 4: required string version(length="0..256",pattern="no_control")
 5: optional rights.RefusalDetail refusal(omit="absent")
 6: optional string reason(omit="zero",length="0..256",pattern="no_control")
}(document="true",unknown_fields="grant",doc="One page of the speeds this runtime has measured, newest first. listed carries speeds; next is empty on the last page and otherwise continues this same list. Every page of one list carries that list's version; pass it to Observe. gap means the cursor belongs to an older list: list again from an empty cursor. forbidden carries the refusal record; unavailable and invalid carry reason as domain:word, and none of them carries speeds.")

enum SpeedObservationOutcome { 1: changed 2: unchanged 3: forbidden 4: unavailable 5: invalid }(unknown="refuse",reader="act")
struct SpeedObservation {
 1: required SpeedObservationOutcome outcome
 2: required string version(length="0..256",pattern="no_control")
 3: optional rights.RefusalDetail refusal(omit="absent")
 4: optional string reason(omit="zero",length="0..256",pattern="no_control")
}(unknown_fields="grant",doc="Signal only. changed carries the current list's version: read the list again with List. unchanged carries the version the caller passed. Every other outcome carries an empty version, with the refusal record or reason as SpeedList does.")

service Speeds {
 SpeedList List(1:string cursor(length="0..256",pattern="no_control"),2:i64 limit(range="1..64"))(readonly="true",remote="see",doc="Read the speeds of the models this runtime served, a page at a time. An empty cursor starts a list.")
 SpeedObservation Observe(1:string version(length="0..256",pattern="no_control"),2:i64 wait_ms(range="0..30000"))(readonly="true",remote="see",observe="version",observe_next="version",doc="Wait up to wait_ms for the list to differ from version, then answer changed with the current version, or unchanged. An empty version, or a version of an older list, answers changed at once.")
}(wire_name="abstraction.inference/speeds@1",doc="How fast each model runs on this machine, per engine build, settings, resources and output size, measured on the requests the runtime served.")

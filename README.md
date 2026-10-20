# abstraction-inference

*For applications that call models. Provider authors start at
[Implement a provider or gateway](#implement-a-provider-or-gateway).*

Call text, embedding, speech, transcription, image or live-voice models without
putting a provider key or vendor protocol in the application. The application
names a model family and the behavior it needs. The runtime chooses an allowed
local engine such as Ollama or Lemonade, or a hosted server such as
OpenRouter, then applies the named credential inside the service. The service
checks the person's rule and records each call. Video generation and image
batches use durable jobs, with retained results and recovery after the
application reconnects.

[CONTRACT.md](CONTRACT.md) states the obligations. `inference.thrift` is the
definition. The generated Go, C++, Python, Rust and JavaScript protocol code
lives under `go/`, `cpp/`, `py/`, `rs/` and `javascript/`.

The request carries messages of typed parts (text, image by storage digest,
tool call, tool result), tools, options, vendor extensions, guarantees and a
credential name. A reply streams as bounded pages: `Start` admits the call,
`Observe` reads [deltas](https://openabstractions.github.io/reference.html#concept-inference.operation-delta) from a cursor with a long-poll wait, and `Cancel` stops
it. A request nobody observes is closed.

## Choose an entrypoint

Check the [language and platform coverage](https://openabstractions.org/coverage.html)
for the operations your application needs.

| Application | Entry point | Identity and policy |
| --- | --- | --- |
| OA client | Resolve the generated contract through the facade | Native caller program is checked on every call |
| OpenCode | [OA JavaScript provider](https://github.com/openabstractions/abstractions/tree/main/adopters/opencode) | OpenCode executable is the native caller |
| OpenAI/Anthropic-compatible client | Optional loopback gateway | Issued key is bound to one program; rights still decide |
| MCP client | [Curated MCP gateway](https://github.com/openabstractions/abstractions/tree/main/mcp-gateway) | MCP gateway executable is an explicit integration principal |

## Set up a model server

On Windows, ComfyUI and SwarmUI can report their local image servers over an
authenticated OpenAbstractions connection. Keep the application when its
registration asks, then leave its connector running. OpenAbstractions checks
the listener belongs to that kept application and retires its report when the
connection ends. Declared local servers work on Windows and will work on
Linux and macOS after x-3 adds the required identity proof.

Model servers also come from a product's own endpoint record, an installed
OA provider declaration, or explicit hosted-server configuration.
`openabstractions inference server list` shows every declared model server.

Before an application's first call, one rule must grant it
`abstraction.inference/complete` on the chosen model server. A person grants
it explicitly on the command line with `rights grant`, or the Panel asks that
person at the application's first call refused for a missing rule and
records their answer as the rule from then on. The application has no path
to grant its own access.

`--program` names the built binary's absolute path. Build the application
first: `go run` starts a fresh temporary binary on every run, and a grant
names one path.

Grant one application access to a default local engine, with no model server
to declare — `ollama`, `lmstudio` or `lemonade`; `openabstractions inference
server list` shows every declared model server's exact name:

```console
openabstractions rights grant --for inference --program /absolute/path/to/app --host ollama
```

The bundle also grants `abstraction.router/inventory.read`. The same
program can list this machine's models before choosing one to chat with.

When a server reported by a registered application appears in the list, grant
your application access by server name:

```console
openabstractions rights grant --for inference --program /absolute/path/to/app --host comfyui
```

For a hosted server, register the credential value through standard input
for every consumer that will spend it, declare the model server using its
name, then grant the application:

```console
openabstractions credentials add openrouter --target openrouter.ai \
  --for abstraction.inference/chat@1 --for abstraction.inference/embed@1 \
  --for abstraction.inference/transcription@1 --for abstraction.inference/speech@1 \
  --for abstraction.inference/image@1 --for abstraction.inference/live@1 \
  --for abstraction.router/router@1 \
  --use-by /absolute/path/to/app --from-stdin
openabstractions inference server add openrouter \
  --base https://openrouter.ai/api/v1 --api openai-compatible \
  --credential openrouter --tokens-per-day 200000
openabstractions rights grant --for inference --program /absolute/path/to/app \
  --host openrouter --credential openrouter
```

A credential registered for `abstraction.inference/chat@1` and
`abstraction.router/router@1` alone serves chat alone: a request to
`/v1/embeddings` or a live session reads `not_permitted` (CONTRACT.md INF-M1,
INF-W5).

The provider configuration and inference request retain `openrouter`, the
credential name. The credential manager and applier keep the value at the
service boundary. Use `openabstractions inference audit` and
`openabstractions credentials audit` to inspect attributed decisions. These
commands require an authorized operator and a running runtime.

## Where each product's address is read

`AddHost` accepts an explicit base URL. A local declaration made with a URL
alone stays listed and reads `engine program unverified` internally. Five
products declare their endpoints using their own records (CONTRACT.md
INF-H1):

| Product | Its own record |
| --- | --- |
| Ollama | `OLLAMA_HOST`, parsed as Ollama's own client parses it |
| LM Studio | `http-server-config.json` under `~/.lmstudio/.internal` or `~/.cache/lm-studio/.internal` |
| Docker Desktop | `settings-store.json` with `EnableInferenceTCP` true, at the documented port 12434 |
| Docker Engine (Linux) | the `docker-model` CLI plugin, at the same documented port 12434 |
| Foundry Local | the address `foundry service status` prints; it picks a port at each start and writes none to a file |

A product that recorded nothing declares no model server. Its documented
default address alone supplies no registration. Explicit operator entries
remain registered when their server is offline. A malformed record declares
nothing and is logged with its reason. Reading a record opens no connection,
scans no port and listens for no multicast. llama-swap records its listen
address in its command line. A manually declared llama-swap URL stays listed
and unverified.

## Chat with a model

A chat completion needs inference alone. Before the first call, you need a
model server on this machine, such as Ollama, and one grant for your built
program, as [Set up a model server](#set-up-a-model-server) shows. Build the
program before granting: the grant names its absolute path. Name the model on
the command line and call `Complete`:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	facade "github.com/openabstractions/abstraction-facade/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	chat, err := facade.Discover().ResolveInferenceChat(ctx, facade.Requirements{})
	if err != nil {
		log.Fatal(err)
	}
	reply, err := chat.Complete(ctx, wire.Request{
		Model: os.Args[1], // the model to ask; the next example lists them
		Messages: []wire.Message{{Role: wire.RoleUser, Parts: []wire.Part{
			{Kind: wire.PartKindText, Text: "Say hello in five words."},
		}}},
	})
	if err != nil {
		log.Fatal(err)
	}
	if reply.Outcome != wire.ReplyOutcomeCompleted {
		log.Fatalf("chat %s: %s", reply.Outcome, reply.Reason)
	}
	for _, part := range reply.Message.Parts {
		fmt.Print(part.Text)
	}
}
```

`chat.Complete` starts the request, follows it to its end and returns the
reply; `chat.Stream` yields the same reply in pieces as it arrives. A missing
[Set up a model server](#set-up-a-model-server) grant refuses inside the call:
resolution succeeds, and `reply.Outcome` reads
`wire.ReplyOutcomeNotPermitted`, the check CONTRACT.md INF-A2 defines.

## List the models this machine can serve

A chat@1 request must name its model. An application that does not know a
name asks the router for the ones this machine can already serve:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	facade "github.com/openabstractions/abstraction-facade/go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	route, err := facade.Discover().ResolveRouter(ctx, facade.Requirements{})
	if err != nil {
		log.Fatal(err)
	}
	models, err := route.ModelsContext(ctx, false) // false: the cached list
	if err != nil {
		log.Fatal(err)
	}
	for _, family := range models.Models {
		for _, alias := range family.Names {
			if alias.Servable {
				fmt.Println(alias.Name)
			}
		}
	}
}
```

`route.ModelsContext` names every model this machine's model servers can
already serve; `alias.Servable` is true for one the router could route a call
to. The model layer is for acquiring weights that are not on the machine yet.

## Get a model, then chat

An application that ships with no model asks OA's catalogue which model fits
this computer. When that model is not served yet, the application asks OA's
setup step, and the person answers in OA. Once the model is served, the
application chats with it:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	facade "github.com/openabstractions/abstraction-facade/go"
	"github.com/openabstractions/abstraction-facade/go/abstraction/facade/applications"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	model "github.com/openabstractions/abstraction-model/go/client"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	machine := facade.Discover()

	// 1. Rank the catalogue's coding models against this computer.
	catalog, err := machine.ResolveModelCatalog(ctx, facade.Requirements{Scope: facade.ScopeLocal})
	if err != nil {
		log.Fatal(err)
	}
	fit, err := catalog.FitContext(ctx, model.CatalogUseCode)
	if err != nil {
		log.Fatal(err)
	}
	if fit.Pick == nil {
		log.Fatalf("no catalogue model fits this computer (%s)", fit.Outcome)
	}
	entry := fit.Entries[*fit.Pick]

	// 2. Not served yet: ask OA's setup step. The person answers in OA.
	if entry.Availability != model.AvailabilityServed {
		binding, err := machine.ResolveService(ctx, "abstraction.facade/applications@3", facade.Requirements{Scope: facade.ScopeLocal})
		if err != nil {
			log.Fatal(err)
		}
		apps := applications.NewApplicationsClient(binding.Transport().WithContext(ctx))
		setup, err := apps.RequestSetup("code")
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("setup %s %s\n", setup.Outcome, setup.Reason)
		return
	}

	// 3. Chat with the model this computer serves.
	chat, err := machine.ResolveInferenceChat(ctx, facade.Requirements{})
	if err != nil {
		log.Fatal(err)
	}
	reply, err := chat.Complete(ctx, wire.Request{
		Model: entry.Family,
		Messages: []wire.Message{{Role: wire.RoleUser, Parts: []wire.Part{
			{Kind: wire.PartKindText, Text: "Say hello in five words."},
		}}},
	})
	if err != nil {
		log.Fatal(err)
	}
	if reply.Outcome != wire.ReplyOutcomeCompleted {
		log.Fatalf("chat %s: %s", reply.Outcome, reply.Reason)
	}
	for _, part := range reply.Message.Parts {
		fmt.Print(part.Text)
	}
	fmt.Println()
}
```

Add the modules with `go get github.com/openabstractions/abstraction-facade/go@latest
github.com/openabstractions/abstraction-inference/go@latest
github.com/openabstractions/abstraction-model/go@latest`. The examples on this
page use the typed accessor names that publish with 0.9.0. In the published
v0.8.0 modules the `chat@1` accessor is `ResolveInference`.

- `FitContext` needs the router's `inventory.read` right, which the
  [inference grant](#set-up-a-model-server) includes.
- `Pick` is the index of the first entry this computer serves or has room for.
- `RequestSetup` needs a confirmed registration whose signed manifest
  declares a `chat` model need, and the Panel must be running. It answers
  `asked`, `already_set_up` or `cannot_run`. After `asked`, the person sees
  OA's setup question; run the program again once setup finishes. The
  [application profile](https://github.com/openabstractions/abstraction-facade/blob/main/APPLICATIONS.md)
  covers registration.
- `entry.Family` is the model family name a chat request accepts.

## Capabilities

The current source provides these contracts through the runtime:

| Contract | Application receives |
| --- | --- |
| `chat@1` | Text and tool-call deltas, including vision input by digest |
| `chat@2` | An explicit model or a named, caller-scoped selection policy for a chat call |
| `chat@3` | Progress, public reasoning and answer as separate blocks, served on the local application endpoint beside `chat@2` |
| `chat@4` | `chat@3` with the reasoning levels `max` and `on` and chats of any size: older messages and long texts travel by digest. Use `chat@4`; `chat@3` serves runtimes before 0.9.1 |
| `preload@1` | The caller's own prompt prefix evaluated before its first request |
| `embed@1` | Bounded embedding vectors |
| `transcription@1` | Text and timestamped segments from stored audio |
| `speech@1` | Streamed audio and a digest-addressed final delivery |
| `image@1` | Generation or edit for an explicit model, with progress and typed image deliveries |
| `image@2` | The same image operation with an explicit model or a named selection policy |
| `live@1` | One voice turn with ordered PCM input, transcript and audio output |
| `selection-operator@2` | Read and edit policies with an optional logical provider pin; a separate `selection.manage_for` grant permits configuring another program in the bound account |

An application submits video as [a durable job](#durable-video-and-image-batches).
`video@1` is the native provider's side of that job.

An `image@2` policy target leaves inline guarantees and credential empty; the
stored candidates provide placement and credential names. The optional provider
pin names a current logical declaration. Exact engine binary and model artifact
hashes belong to the installed adapter's configuration and provenance.

The Go service owns provider communication, credentials and output storage.
The [contract page](CONTRACT.md) describes lifecycle and authorization, and the
[coverage page](https://openabstractions.org/coverage.html) lists the tested
languages.

## Go provider

- [`inference.Provider`](https://openabstractions.github.io/reference.html#concept-inference.chat-provider) admits a request in the contract's order: shape,
  model-server selection through `router.Router` within the request's
  guarantees, features, the `abstraction.inference/complete` decision on
  `server:<name>`, authorized image reads, the credential's budget,
  capacity, then `Apply` for a hosted server. It runs the upstream request,
  keeps each request's newest deltas, cancels a request nobody observes, and
  retires ended ones after retention.
- Wires: `openai-compatible` (OpenRouter, OpenAI, Groq, LiteLLM, and the `/v1`
  of Ollama, LM Studio and Lemonade) and `anthropic-messages`, both streamed as
  server-sent events.
- `inference.Ceilings` counts tokens, spend and every other configured unit
  per credential per UTC day in an explicit state file (CONTRACT.md INF-C2).
- `inference.Config.Admit` runs after request, rights, content, budget and
  credential preflight, before accepted execution, for a provider whose own
  program has work to do on the selected model server, such as loading an
  object. A false answer reports the provider's own reason word (CONTRACT.md
  INF-A5). The model host uses it as its dispatcher.
- `inference.Provider.ActiveForModel` reports whether a request for a model
  is still active or retained for observation. A provider that loaded that
  model as an object through `Admit` can keep it loaded for as long as the
  request is open.
- `service.Listen` serves the inference contracts on one endpoint and binds
  every caller by [Program](https://openabstractions.github.io/reference.html#concept-identity.listener-program-need) proof. Current macOS source uses XPC for that proof;
  the Unix-socket path remains below the required policy.

The same endpoint serves `transcription@1`. A request names an audio digest in
the runtime content store; the provider authorizes and verifies it for the
original caller, then sends bytes to an OpenAI-compatible or Lemonade
transcription endpoint, whisper.cpp `/inference`, or Deepgram prerecorded
endpoint. Timestamp units are returned as retained segment deltas, with the
same cursor, cancellation, budget, credential and audit behavior as chat.

## Sending images to chat

An application uploads an image through the runtime's storage content writer,
then puts its digest and media type in a user message. The runtime reads the
image, verifies its digest, and sends it to the selected model. PNG, JPEG, GIF
and WebP inputs are supported by the OpenAI-compatible and Anthropic adapters.
The model must support image input.

The application needs `abstraction.storage/content.write` and
`abstraction.storage/content.read` rights for that digest, plus the model
server's `complete` right. The user runtime serves the reader and writer over
one service-owned store. An image is as large as the model's host takes. Images
the runtime holds count in the caller's share of the request table.

A remote runtime needs the content in its own authorized store; automatic
content transfer to it is future work. The gateway accepts inline base64
images, stores them for the bound program and sends their digests on
(CONTRACT.md INF-W13).

## Generated images, speech and live voice

Image generation and speech return typed deliveries containing a digest, media
format, size and storage location. Applications read the bytes through the
content service. Image editing names uploaded image and mask digests. The
service authorizes inputs and output publication for the original calling
program.

Live voice accepts mono PCM16 at 24 kHz through `Append`, followed by `Commit`
for one response. The client observes transcript and audio deltas. Retrying
the last acknowledged identical input frame is safe. The contract page defines
refusal and cancellation behavior when a transport outcome is uncertain.

Optional compatibility routes include `/v1/images/generations`,
`/v1/images/edits`, `/v1/audio/speech` and `/v1/realtime`.

A Realtime-speaking client opens `GET /v1/realtime?model=<name>` with its
gateway key and gets one manually committed audio turn on one `live@1`
session. The model in that URL names the model server, and the program's
permission to spend on that server is decided before the upgrade completes,
and a program without it reads an ordinary HTTP refusal. `session.update` carries the voice and the PCM16 format,
`input_audio_buffer.append` the audio, `response.create` the turn, and
`response.output_audio.delta`, `response.output_audio_transcript.delta` and
`response.done` the result. The supported event subset is specified in the
contract page. Loopback tests cover that mapping, and the live-voice
measurement streams one gateway session end to end; live upstream
interoperability remains unmeasured.

## Durable video and image batches

Applications submit a generated `job.thrift` request document as job kind
`inference` through the existing job API. They keep the receipt to observe,
reconcile, cancel and read the typed result after their process exits. The
runtime uses the same caller permissions, credential manager and content
storage as other inference calls. Replicate asynchronous predictions and native
providers that serve `video@1`, the model host's `sd-server` and the PyTorch
provider, run the work. A graph-kind model server, such as ComfyUI, is not
built; see [Next: video generation](CONTRACT.md#next-video-generation).

The required `abstraction.inference/recoverable-upstream@1` guarantee records
submission intent and provider handles durably. A known handle resumes after
restart. A lost create reply remains visibly `upstream:uncertain` when the
backend cannot look up the caller's request; the runtime preserves that
uncertainty without submitting duplicate work. Each claimed job runs in its
own goroutine under its lease. A local model server runs one job at a time
and a hosted service four by default (`JobExecution.SetHostConcurrency`); a
job queued behind them shows the waiting word `host:busy` and is planned
again once its turn comes (CONTRACT.md INF-G9). Result documents contain
authorized content references.

## Packing model files

`modelpack` turns safetensors and GGUF files into model archives. It ships in
the [provider kit](https://github.com/openabstractions/abstraction-provider-kit),
and the kit's [model packs](https://github.com/openabstractions/abstraction-provider-kit/blob/main/CONTRACT.md#model-packs)
contract defines the format.

## Runtime configuration

The user runtime (`openabstractions serve runtime`) composes the provider with
its rights policy and credentials manager. The registry holds servers from
products, registered applications and `inference server add`.

A hosted server's listing is read under the runtime's own program: its
credential needs an `apply` rule for that program and consumer
`abstraction.router/router@1`. Each application needs its own `apply` rule and
an `abstraction.inference/complete` rule on `server:<name>`. `inference server
add` writes the runtime program's own `apply` rule when it declares a model
server whose credential is already registered. The credential's own `Store`
writes it when the credential is registered after the model server is
declared (CONTRACT.md INF-P2). A survey reports a missing rule by naming the
runtime program in the model server's `down` reason, `credential:<outcome> for
<program>`.

`abstraction.inference/operator@1`, served on the same endpoint, edits the
model servers and reads the audit. `openabstractions inference server
add|list|remove`, `key issue|revoke|list` and `audit`, and the Panel's
inference page, call it:

```sh
openabstractions inference server add openrouter --base https://openrouter.ai/api/v1 \
  --api openai-compatible --credential openrouter --tokens-per-day 200000
openabstractions inference key issue --for /absolute/path/to/program
openabstractions inference audit
```

`inference server add` also writes the `complete` rule on the new model server for the
command line and the Panel, and for a hosted server the runtime's own `apply`
rule on its credential. It records the model server's modalities
(`--modalities`, by default the wire's own table: every modality for
`openai-compatible` and the local kinds, `live` for `openai-realtime`,
`transcription` for `deepgram-prerecorded`, `speech` for
`elevenlabs-stream`, `image` for `stability-v2beta`, `fal-queue` and
`replicate-predictions`, `chat` for `anthropic-messages`) and
`declared_by: operator`. A budget counts requests, tokens, spend, images,
audio seconds and characters per day, and the runtime enforces every unit it
configures (CONTRACT.md INF-C2).

## Gateway

Programs that only know a base URL and an API key (aider, `llm`, Codex, Claude
Code, Continue) reach the same provider through the gateway. On an installed
runtime, turn the gateway on once; the setting stays on across restarts:

```sh
openabstractions inference gateway on --address 127.0.0.1:8765
OPENAI_BASE_URL=http://127.0.0.1:8765/v1 OPENAI_API_KEY=oalk_... <program>
ANTHROPIC_BASE_URL=http://127.0.0.1:8765 ANTHROPIC_API_KEY=oalk_... <program>
```

`openabstractions serve runtime --gateway 127.0.0.1:8765` is the foreground
development command: it opens the gateway on that one manually started
runtime for that run, and leaves the installed setting unchanged.

The gateway speaks OpenAI `POST /v1/chat/completions` and `GET /v1/models`,
and Anthropic `POST /v1/messages`, with server-sent events. `gateway.Listen`
binds each connection's peer through the socket-owner table
(`identity.BindLoopbackServer`) before reading it, requires a non-empty key before
reading a body, and admits the request through the provider as that program:
its rules decide, and the audit records the gateway route and the socket
rung. On macOS the gateway still refuses every connection: XPC service proof
does not establish loopback caller proof. A desktop client may give any
non-empty key: its chat reaches a hosted model server under the credential
the server names, and the program's own rules decide each use. A gateway
key minted with `key issue` is held in the platform store as a credentials
record of kind `openabstractions/local-key@1` and is verified for its
program. A key alone grants nothing, and the route decides which consumer it
admits for (CONTRACT.md INF-W4, INF-W5). A chat
call refused for want of a first-use answer is held open until the person
answers (INF-W10).

A Realtime-speaking client reaches live voice the same way:

```sh
openabstractions inference key issue --for <program> --credential <name>
# ws://127.0.0.1:8765/v1/realtime?model=<name>, Authorization: Bearer oalk_...
```

## Implement a provider or gateway

The [Go core](go/) implements inference policy and service behavior. The runtime
supplies vendor connections and compatibility gateways from the separate
[adapter module](adapters/go/). An application resolves the native inference
client through the facade; the runtime selects its provider.

A realtime adapter implements `LiveConnection` and supplies `Config.LiveDialer`.
The core admits the operation and passes a credential-protected HTTP client to
that dialer. Audio formats, event kinds, terminal outcomes and adapter errors
use typed options. The core owns cancellation and session cleanup.

The gateway's import is
`github.com/openabstractions/abstraction-inference/adapters/go/gateway`; the
[adapter README](adapters/go/README.md) covers its dependencies. The
[contract](CONTRACT.md) defines provider-independent call behavior. The
[provider kit's reviewed engine bindings](https://github.com/openabstractions/abstraction-provider-kit/blob/main/CONTRACT.md#reviewed-engine-bindings)
own engine-specific options, environment, prompt and media checks and platform
video encoding. Shared provider execution uses the provider kit; its
[0.8 migration guide](https://github.com/openabstractions/abstraction-provider-kit/blob/main/MIGRATING-0.8.md)
maps Go imports.

<!-- BEGIN GENERATED PERMISSION DEFINITIONS -->

## Permission definitions

Generated from the existing compiled catalogue. [RIGHTS.json](RIGHTS.json) contains the complete action/profile records, disclosure, lifecycle, first-use behavior, selector support and finite bundles.

This reference records compiled receiving support; RIGHTS.json names the compilation context. A connected runtime advertises current availability and selector support. These definitions supply no grant.

| Action | Resource profile | Owning operations | First-use targets | Compiled receiver |
|---|---|---|---|---|
| `abstraction.inference/audit.read` | `abstraction.rights/legacy-exact-string@1` | `abstraction.inference/operator@1#Audit`, `abstraction.inference/operator@1#ObserveOperator` | `none` | served in compiled context |
| `abstraction.inference/complete` | `abstraction.rights/legacy-exact-string@1` | `abstraction.inference/chat@1#Start`, `abstraction.inference/chat@2#Start`, `abstraction.inference/preload@1#Preload`, `abstraction.inference/embed@1#Embed`, `abstraction.inference/transcription@1#Start`, `abstraction.inference/speech@1#Start`, `abstraction.inference/live@1#Start`, `abstraction.inference/image@1#Start`, `abstraction.inference/image@2#Start`, `abstraction.inference/video@1#Start` | Legacy `exact` | served in compiled context |
| `abstraction.inference/host.manage` | `abstraction.rights/legacy-exact-string@1` | `abstraction.inference/operator@1#Hosts`, `abstraction.inference/operator@1#AddHost`, `abstraction.inference/operator@1#RemoveHost`, `abstraction.inference/operator@1#Gateway`, `abstraction.inference/operator@1#SetGateway`, `abstraction.inference/operator@1#Ollama`, `abstraction.inference/operator@1#SetOllama`, `abstraction.inference/operator@1#ObserveOperator` | `none` | served in compiled context |
| `abstraction.inference/key.issue` | `abstraction.rights/legacy-exact-string@1` | `abstraction.inference/operator@1#Keys`, `abstraction.inference/operator@1#IssueKey`, `abstraction.inference/operator@1#RevokeKey`, `abstraction.inference/operator@1#ObserveOperator` | `none` | served in compiled context |
| `abstraction.inference/selection.manage` | `abstraction.rights/legacy-exact-string@1` | `abstraction.inference/selection-operator@2#Read`, `abstraction.inference/selection-operator@2#Put`, `abstraction.inference/selection-operator@2#DeletePolicy` | `none` | served in compiled context |
| `abstraction.inference/selection.manage_for` | `abstraction.rights/legacy-exact-string@1` | `abstraction.inference/selection-operator@2#Read`, `abstraction.inference/selection-operator@2#Put`, `abstraction.inference/selection-operator@2#DeletePolicy`, `abstraction.inference/selection-operator@2#ReadAccountDefault`, `abstraction.inference/selection-operator@2#PutAccountDefault`, `abstraction.inference/selection-operator@2#DeleteAccountDefault` | `none` | served in compiled context |

<!-- END GENERATED PERMISSION DEFINITIONS -->

## Status

**Known implementation limit (INF-P4, planned 0.9):** opening the audit journal
drops lines that are not JSON. A retained entry that fails the wire schema makes
every `Audit` and `Requests` page that reaches it read `unavailable`; the
runtime neither repairs nor skips it.

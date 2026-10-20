package inference

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"slices"

	identityapi "github.com/openabstractions/abstraction-identity/go/abstraction/identity/api"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatversion"
	storageapi "github.com/openabstractions/abstraction-storage/go/abstraction/storage/content"
)

// A relayed chat that names stored text reaches a paired runtime through that
// runtime's own store: the relay asks its content-reader@1 Missing which
// objects it lacks, writes those from this runtime's store through its
// content-writer@1, 64 KiB at a time, and then starts the chat with the same
// digests. A paired runtime before 0.9.1 has no such store; a chat that fits
// one frame with its lists written inline still reaches it, and a larger one
// reads as the context overflow, which the app answers by compacting.

// relayFrame is the largest request every OA endpoint takes.
const relayFrame = int(identityapi.IPCDefaultMaxFrame)

// relayMissingBatch is the most digests one Missing names.
const relayMissingBatch = 256

// errPeerLacksStore is a paired runtime that offers no chat text store.
var errPeerLacksStore = errors.New("inference: the paired runtime stores no chat text")

// errPairedRefused is a paired runtime whose rights refuse what this key sent.
var errPairedRefused = errors.New("inference: the paired runtime refused the upload")

// pairedPicturesReason, followed by the paired computer's name, is the reason
// of a chat with a picture that a paired runtime before 0.9.1 cannot receive.
const pairedPicturesReason = "remote:pictures_unsupported:"

// pairedRefusedReason is the reason of a chat whose stored input a paired
// runtime's rights refused for this key.
const pairedRefusedReason = "remote:input_not_permitted"

// relayOverflow is the admission a chat too large for its paired runtime gets.
func relayOverflow() wire.ChatAdmission {
	return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeInvalid, Reason: overflowReasonPrefix + "0:0"}
}

// relayStoredDigests lists the stored input request names: its lists, the
// part texts it names by digest, then its pictures.
func relayStoredDigests(request wire.RequestV4) (digests []string, pictures map[string]bool) {
	digests = slices.Clone(request.Content.MessageLists)
	for _, message := range request.Content.Messages {
		for _, part := range message.Parts {
			if part.Digest == "" || slices.Contains(digests, part.Digest) {
				continue
			}
			digests = append(digests, part.Digest)
			if part.Kind == wire.PartKindImage {
				if pictures == nil {
					pictures = map[string]bool{}
				}
				pictures[part.Digest] = true
			}
		}
	}
	return digests, pictures
}

// relayStore writes what the paired runtime lacks of the stored text one
// relayed request names.
type relayStore struct {
	open StoredTextReader
	// pictures reads the subject's pictures; nil sends none.
	pictures contentOpener
	// isPicture names the digests of this request that are pictures.
	isPicture map[string]bool
	// computer names the paired computer in a sentence for the person.
	computer string
	subject  Subject
	// transport reaches the paired runtime for this call.
	transport storageapi.FrameExchanger
	// key scopes this request's upload identities, so a retry after a lost
	// connection resumes the same uploads.
	key string
}

// send writes every object of digests the paired runtime reports missing.
// errPeerLacksStore reports a runtime without the store.
func (s relayStore) send(ctx context.Context, digests []string) error {
	reader := storageapi.NewContentReaderClient(s.transport)
	var lacking []string
	for i := 0; i < len(digests); i += relayMissingBatch {
		if err := ctx.Err(); err != nil {
			return err
		}
		answer, err := reader.Missing(digests[i:min(len(digests), i+relayMissingBatch)])
		if err != nil {
			if peerLacksService(err) {
				return errPeerLacksStore
			}
			return err
		}
		if answer.Outcome != storageapi.MissingOutcomeAnswered {
			return errors.New("inference: paired store Missing " + answer.Outcome.String())
		}
		lacking = append(lacking, answer.Missing...)
	}
	writer := storageapi.NewContentWriterClient(s.transport)
	for _, digest := range lacking {
		if err := s.write(ctx, writer, digest); err != nil {
			return err
		}
	}
	return nil
}

// peerLacksService reports a paired runtime that does not offer a contract
// or method this relay calls.
func peerLacksService(err error) bool {
	var stored *storageapi.ServiceError
	if errors.As(err, &stored) && stored != nil {
		switch stored.Code {
		case storageapi.ServiceErrorCodeUnknownMethod, storageapi.ServiceErrorCodeUnknownService, storageapi.ServiceErrorCodeUnknownVersion, "unsupported":
			return true
		}
	}
	var service *wire.ServiceError
	if errors.As(err, &service) && service != nil && service.Code == "unsupported" {
		return true
	}
	return chatversion.UnknownVersion(err)
}

// requestID is the upload identity of digest within this relayed request.
func (s relayStore) requestID(digest string) string {
	sum := sha256.Sum256([]byte(s.key + "\x00" + digest))
	return "relay-" + hex.EncodeToString(sum[:24])
}

// size counts one stored object's bytes by reading it through once.
func (s relayStore) size(ctx context.Context, digest string) (int64, error) {
	r, err := s.read(ctx, digest)
	if err != nil {
		return 0, err
	}
	defer r.Close()
	// A store that knows the length answers it without a read.
	if sized, ok := r.(interface{ Size() int64 }); ok {
		return sized.Size(), nil
	}
	return io.Copy(io.Discard, r)
}

func (s relayStore) write(ctx context.Context, w *storageapi.ContentWriterClient, digest string) error {
	size, err := s.size(ctx, digest)
	if err != nil {
		return err
	}
	begun, err := w.Begin(s.requestID(digest), digest, size)
	if err != nil {
		return err
	}
	switch begun.Outcome {
	case storageapi.BeginOutcomeCommitted, storageapi.BeginOutcomePresent:
		return nil
	case storageapi.BeginOutcomeForbidden:
		return errPairedRefused
	case storageapi.BeginOutcomeStarted:
	default:
		return errors.New("inference: paired store Begin " + begun.Outcome.String())
	}
	if begun.Upload == nil {
		return errors.New("inference: paired store Begin without an upload")
	}
	upload := *begun.Upload
	r, err := s.read(ctx, digest)
	if err != nil {
		return err
	}
	defer r.Close()
	// A resumed upload continues where the paired runtime stopped.
	if _, err := io.CopyN(io.Discard, r, upload.Received); err != nil {
		return err
	}
	buffer := make([]byte, storageapi.MaxAppendBytes)
	for offset := upload.Received; offset < size; {
		n, err := io.ReadFull(r, buffer[:min(int64(len(buffer)), size-offset)])
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		appended, err := w.Append(upload.Handle, offset, buffer[:n])
		if err != nil {
			return err
		}
		if appended.Outcome != storageapi.AppendOutcomeAccepted {
			return errors.New("inference: paired store Append " + appended.Outcome.String())
		}
		if appended.Received != offset+int64(n) {
			return errors.New("inference: paired store Append out of step")
		}
		offset = appended.Received
	}
	committed, err := w.Commit(upload.Handle)
	if err != nil {
		return err
	}
	if committed.Outcome == storageapi.CommitOutcomeForbidden {
		return errPairedRefused
	}
	if committed.Outcome != storageapi.CommitOutcomeCommitted {
		return errors.New("inference: paired store Commit " + committed.Outcome.String())
	}
	return nil
}

// inline is request with its stored lists written as messages, for a paired
// runtime without a store; ok is false when it does not fit one frame or
// names a part text by digest.
func (s relayStore) inline(ctx context.Context, request wire.RequestV4) (wire.RequestV4, bool) {
	for _, message := range request.Content.Messages {
		for _, part := range message.Parts {
			if part.Digest != "" {
				return wire.RequestV4{}, false
			}
		}
	}
	var messages []wire.ChatMessage
	size := 0
	for _, digest := range request.Content.MessageLists {
		r, outcome := s.open(ctx, s.subject, digest)
		if outcome != ContentResolved {
			return wire.RequestV4{}, false
		}
		encoded, err := io.ReadAll(io.LimitReader(r, int64(relayFrame)+1))
		//unchecked: a read-only stored object
		r.Close()
		if err != nil || len(encoded) > relayFrame {
			return wire.RequestV4{}, false
		}
		size += len(encoded)
		if size > relayFrame {
			return wire.RequestV4{}, false
		}
		list, ok := decodeChatMessageList(encoded)
		if !ok {
			return wire.RequestV4{}, false
		}
		messages = append(messages, list...)
	}
	sent := request
	sent.Content.MessageLists = nil
	sent.Content.Messages = append(messages, request.Content.Messages...)
	if encodedSize(&sent) > relayFrame {
		return wire.RequestV4{}, false
	}
	return sent, true
}

// encodedSize is the request's encoding length; a request the encoder
// refuses counts as larger than any frame.
func encodedSize(r *wire.RequestV4) (n int) {
	defer func() {
		if recover() != nil {
			n = relayFrame + 1
		}
	}()
	return len(wire.EncodeRequestV4At(r, 0))
}

// read opens one object this request names: a picture from the subject's
// content, any other from its stored text.
func (s relayStore) read(ctx context.Context, digest string) (io.ReadCloser, error) {
	var r io.ReadCloser
	var outcome ContentOutcome
	if s.isPicture[digest] {
		if s.pictures == nil {
			return nil, errors.New("inference: pictures unreadable for the paired runtime")
		}
		r, outcome = s.pictures(WithInputProfile(ctx, InputImage), s.subject, digest)
	} else {
		r, outcome = s.open(ctx, s.subject, digest)
	}
	if outcome != ContentResolved {
		return nil, errors.New("inference: stored input unreadable for the paired runtime")
	}
	return r, nil
}

// relayPicturesUnsupported is the admission of a chat with a picture that a
// paired runtime before 0.9.1 cannot receive.
func (s relayStore) relayPicturesUnsupported() wire.ChatAdmission {
	return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeUnsupported, Reason: pairedPicturesReason + s.computer}
}

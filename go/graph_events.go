package inference

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// graphEvents is a graph host's /ws event stream for one client_id: the host
// pushes status, execution and progress messages as WebSocket text frames
// (RFC 6455). The stream is opened before the prompt is queued, so no event of
// that prompt is missed, and it carries the run to its terminal event.
type graphEvents struct {
	body io.ReadWriteCloser
	read *bufio.Reader
	stop func() bool
}

// graphEvent is one decoded event message.
type graphEvent struct {
	Type string `json:"type"`
	Data struct {
		PromptID string  `json:"prompt_id"`
		Node     *string `json:"node"`
		Value    int64   `json:"value"`
		Max      int64   `json:"max"`
	} `json:"data"`
}

const graphEventLimit = 1 << 20

// dialGraphEvents opens base's /ws for clientID through the caller's HTTP
// client. The stream closes when ctx ends.
func dialGraphEvents(ctx context.Context, client *http.Client, base, clientID string) (*graphEvents, error) {
	address, err := url.Parse(strings.TrimRight(base, "/") + "/ws")
	if err != nil || (address.Scheme != "http" && address.Scheme != "https") {
		return nil, errors.New("graph events: address")
	}
	address.RawQuery = url.Values{"clientId": {clientID}}.Encode()
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	key := base64.StdEncoding.EncodeToString(nonce[:])
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", key)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	body, ok := resp.Body.(io.ReadWriteCloser)
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	if resp.StatusCode != http.StatusSwitchingProtocols || !ok ||
		resp.Header.Get("Sec-WebSocket-Accept") != base64.StdEncoding.EncodeToString(sum[:]) {
		//unchecked: the refused upgrade's body carries nothing the caller reads
		resp.Body.Close()
		return nil, errors.New("graph events: upgrade refused")
	}
	events := &graphEvents{body: body, read: bufio.NewReader(body)}
	//unchecked: closing ends a read blocked on the stream; the read reports the end
	events.stop = context.AfterFunc(ctx, func() { body.Close() })
	return events, nil
}

// next returns the next text message. Binary frames (previews) are skipped and
// pings are answered. Any read failure ends the stream.
func (e *graphEvents) next() (graphEvent, error) {
	var message []byte
	var kind byte
	for {
		var head [2]byte
		if _, err := io.ReadFull(e.read, head[:]); err != nil {
			return graphEvent{}, err
		}
		final, opcode := head[0]&0x80 != 0, head[0]&0x0f
		if head[1]&0x80 != 0 {
			return graphEvent{}, errors.New("graph events: masked server frame")
		}
		size := int64(head[1] & 0x7f)
		switch size {
		case 126:
			var n [2]byte
			if _, err := io.ReadFull(e.read, n[:]); err != nil {
				return graphEvent{}, err
			}
			size = int64(binary.BigEndian.Uint16(n[:]))
		case 127:
			var n [8]byte
			if _, err := io.ReadFull(e.read, n[:]); err != nil {
				return graphEvent{}, err
			}
			size = int64(binary.BigEndian.Uint64(n[:]) & (1<<63 - 1))
		}
		if size > graphEventLimit || int64(len(message))+size > graphEventLimit {
			return graphEvent{}, errors.New("graph events: message exceeds bound")
		}
		payload := make([]byte, size)
		if _, err := io.ReadFull(e.read, payload); err != nil {
			return graphEvent{}, err
		}
		switch opcode {
		case 0x8:
			return graphEvent{}, io.EOF
		case 0x9:
			if err := e.write(0xA, payload); err != nil {
				return graphEvent{}, err
			}
			continue
		case 0xA:
			continue
		}
		if opcode != 0x0 {
			kind = opcode
		}
		message = append(message, payload...)
		if !final {
			continue
		}
		if kind != 0x1 {
			message = nil
			continue
		}
		var event graphEvent
		if err := json.Unmarshal(message, &event); err != nil {
			return graphEvent{}, err
		}
		return event, nil
	}
}

// write sends one masked client frame.
func (e *graphEvents) write(opcode byte, payload []byte) error {
	if len(payload) > 125 {
		return errors.New("graph events: control frame exceeds bound")
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	frame := append([]byte{0x80 | opcode, 0x80 | byte(len(payload))}, mask[:]...)
	for i, b := range payload {
		frame = append(frame, b^mask[i%4])
	}
	_, err := e.body.Write(frame)
	return err
}

func (e *graphEvents) close() {
	e.stop()
	//unchecked: the stream is finished; a close error changes no outcome
	e.body.Close()
}

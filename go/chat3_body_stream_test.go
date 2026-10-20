package inference

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// TestJSONStringIsTheOrdinaryJSON spells every byte, alone and between
// letters, and the characters encoding/json escapes, as encoding/json does.
func TestJSONStringIsTheOrdinaryJSON(t *testing.T) {
	cases := []string{"", "plain", "\u2028\u2029", "\U0001F600é", "\xff\xfe", "a\xe2\x80", "\xe2\x80\xa8x"}
	for b := range 256 {
		cases = append(cases, string([]byte{byte(b)}), "a"+string([]byte{byte(b)})+"z")
	}
	for _, text := range cases {
		want, err := json.Marshal(text)
		if err != nil {
			t.Fatal(err)
		}
		var got bytes.Buffer
		out := bufio.NewWriter(&got)
		writeJSONString(out, text)
		if err := out.Flush(); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), want) {
			t.Fatalf("%q spelled %s, want %s", text, got.Bytes(), want)
		}
	}
}

// TestChat3PostWritesTheBodyAgainForEachSend posts a body larger than one
// encoding step to a host that redirects the first send. The transport asks
// for the body again, and both sends carry the same bytes and the length the
// counting pass gave.
func TestChat3PostWritesTheBodyAgainForEachSend(t *testing.T) {
	body := map[string]any{"model": "m", "stream": true,
		"messages": []map[string]any{{"role": "user", "content": strings.Repeat("<a \"b\" é\n", 3*encodeStep/10)}}}
	want, _, err := chat3ReplayEncoding(body)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var got [][]byte
	var lengths []int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		mu.Lock()
		got, lengths = append(got, raw), append(lengths, r.ContentLength)
		mu.Unlock()
		if r.URL.Path == "/first" {
			http.Redirect(w, r, "/again", http.StatusTemporaryRedirect)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	resp, refused := chat3Post(context.Background(), server.Client(), server.URL+"/first", body, nil, nil, true)
	if refused != nil {
		t.Fatalf("refused %+v", refused)
	}
	resp.Body.Close()
	if len(got) != 2 {
		t.Fatalf("%d sends", len(got))
	}
	for i := range got {
		if !bytes.Equal(got[i], want) || lengths[i] != int64(len(want)) {
			t.Fatalf("send %d: %d bytes, stated %d, want %d", i, len(got[i]), lengths[i], len(want))
		}
	}
}

// TestPictureIsWrittenAsItsDataURL writes a picture's data: URL from its bytes
// as the body streams, the same string encoding/json gives the joined URL.
func TestPictureIsWrittenAsItsDataURL(t *testing.T) {
	data := bytes.Repeat([]byte{0x89, 'P', 'N', 'G', 0, 0xff, '<'}, 100_003)
	picture := dataURL{mediaType: "image/png", data: data}
	streamed, _, err := chat3ReplayEncoding(map[string]any{"url": picture})
	if err != nil {
		t.Fatal(err)
	}
	want, err := json.Marshal(map[string]any{"url": "data:image/png;base64," + base64.StdEncoding.EncodeToString(data)})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(streamed, want) {
		t.Fatalf("streamed %d bytes, encoding/json %d", len(streamed), len(want))
	}
	marshalled, err := json.Marshal(map[string]any{"url": picture})
	if err != nil || !bytes.Equal(marshalled, want) {
		t.Fatalf("MarshalJSON gave %d bytes: %v", len(marshalled), err)
	}
}

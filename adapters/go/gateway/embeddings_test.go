package gateway

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	inference "github.com/openabstractions/abstraction-inference/go"
)

// An OpenAI-style embeddings client reaches the local host through the window
// under its own key: number arrays by default, base64 float32 on request, and
// the audit records the window route and the embed profile.
func TestAnEmbeddingsClientThroughTheWindow(t *testing.T) {
	if !gatewayTransportProvesProgram(t) {
		t.Skip("Program proof unavailable on current loopback transport")
	}
	f := setup(t, realBinding(t))
	f.up.server.Config.Handler.(*http.ServeMux).HandleFunc("/v1/embeddings", embedByText)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	f.grant("oalk-embed", identity.CanonicalProgramPath(filepath.Clean(exe)), true)
	post := func(body string) (int, map[string]any) {
		req, _ := http.NewRequest(http.MethodPost, f.base+"/v1/embeddings", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer oalk-embed")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		var out map[string]any
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("status %d body %s", resp.StatusCode, raw)
		}
		return resp.StatusCode, out
	}
	code, out := post(`{"model":"` + model + `","input":["a","b"]}`)
	data, _ := out["data"].([]any)
	if code != http.StatusOK || len(data) != 2 {
		t.Fatalf("float embeddings: %d %v", code, out)
	}
	first := data[0].(map[string]any)["embedding"].([]any)
	if first[0] != 0.5 || first[1] != -1.0 {
		t.Fatalf("first vector %v", first)
	}
	code, out = post(`{"model":"` + model + `","input":["a","b"],"encoding_format":"base64"}`)
	data, _ = out["data"].([]any)
	if code != http.StatusOK || len(data) != 2 || data[1].(map[string]any)["embedding"] != packFloat32([]float32{2, 0.25}) {
		t.Fatalf("base64 embeddings: %d %v", code, out)
	}
	if code, _ = post(`{"model":"` + model + `","input":[[1,2,3]]}`); code != http.StatusBadRequest {
		t.Fatalf("token array input: %d", code)
	}
	// Each request is two embed@1 calls: the first, of one input, names the
	// width. Their records together count each request's three tokens.
	records := f.waitLogged(t, 4)
	var completed, tokens int64
	for _, r := range records {
		if r.Outcome != "completed" {
			continue
		}
		if r.Route != inference.RouteWindow || r.Profile != "embed" {
			t.Fatalf("audit record %+v", r)
		}
		completed++
		tokens += r.TokensIn
	}
	if completed != 4 || tokens != 6 {
		t.Fatalf("%d completed records count %d tokens, want 4 and 6: %+v", completed, tokens, records)
	}
}

// embedByText answers an OpenAI-style embeddings request with one vector
// per input, as a host does: "b" is [2, 0.25] at two prompt tokens, any
// other text [0.5, -1] at one.
func embedByText(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Input []string `json:"input"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	data := make([]map[string]any, len(in.Input))
	tokens := 0
	for i, text := range in.Input {
		vector, n := []float64{0.5, -1}, 1
		if text == "b" {
			vector, n = []float64{2, 0.25}, 2
		}
		data[i] = map[string]any{"index": i, "embedding": vector}
		tokens += n
	}
	json.NewEncoder(w).Encode(map[string]any{"data": data, "usage": map[string]any{"prompt_tokens": tokens}})
}

// packFloat32 is the base64 of values as little-endian float32, the form a
// base64 OpenAI embedding takes.
func packFloat32(values []float32) string {
	packed := make([]byte, 4*len(values))
	for i, v := range values {
		binary.LittleEndian.PutUint32(packed[4*i:], math.Float32bits(v))
	}
	return base64.StdEncoding.EncodeToString(packed)
}

// A RAG indexer sends 150 texts in one request. The window splits them into
// embed@1 calls the contract admits, each within its 64-input bound, and the
// client receives 150 vectors in input order with the usage summed. A
// token-array input names the LangChain switch that sends text instead.
func TestALargeEmbeddingsBatchIsSplitAndJoinedInOrder(t *testing.T) {
	if !gatewayTransportProvesProgram(t) {
		t.Skip("Program proof unavailable on current loopback transport")
	}
	f := setup(t, realBinding(t))
	var sizes []int
	var mu sync.Mutex
	f.up.server.Config.Handler.(*http.ServeMux).HandleFunc("/v1/embeddings", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Input []string `json:"input"`
		}
		json.NewDecoder(r.Body).Decode(&in)
		mu.Lock()
		sizes = append(sizes, len(in.Input))
		mu.Unlock()
		data := make([]map[string]any, len(in.Input))
		for i, text := range in.Input {
			n, _ := strconv.Atoi(strings.TrimPrefix(text, "doc-"))
			data[i] = map[string]any{"index": i, "embedding": []float64{float64(n), 1}}
		}
		json.NewEncoder(w).Encode(map[string]any{"data": data, "usage": map[string]any{"prompt_tokens": len(in.Input)}})
	})
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	f.grant("oalk-embed", identity.CanonicalProgramPath(filepath.Clean(exe)), true)
	post := func(body string) (int, map[string]any) {
		req, _ := http.NewRequest(http.MethodPost, f.base+"/v1/embeddings", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer oalk-embed")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	texts := make([]string, 150)
	for i := range texts {
		texts[i] = `"doc-` + strconv.Itoa(i) + `"`
	}
	code, out := post(`{"model":"` + model + `","input":[` + strings.Join(texts, ",") + `]}`)
	data, _ := out["data"].([]any)
	if code != http.StatusOK || len(data) != 150 {
		t.Fatalf("batch of 150: %d %d vectors %v", code, len(data), out["error"])
	}
	for i, d := range data {
		item := d.(map[string]any)
		if item["index"] != float64(i) || item["embedding"].([]any)[0] != float64(i) {
			t.Fatalf("vector %d out of order: %v", i, item)
		}
	}
	if usage := out["usage"].(map[string]any); usage["prompt_tokens"] != 150.0 {
		t.Fatalf("usage %v", usage)
	}
	mu.Lock()
	defer mu.Unlock()
	// The first call learns the width; the rest fit one frame together.
	if len(sizes) != 2 || sizes[0] != 1 || sizes[1] != 149 {
		t.Fatalf("provider calls %v, want [1 149]", sizes)
	}
	code, out = post(`{"model":"` + model + `","input":[[1,2,3]]}`)
	if msg, _ := out["error"].(map[string]any)["message"].(string); code != http.StatusBadRequest || !strings.Contains(msg, "check_embedding_ctx_length=False") {
		t.Fatalf("token array input: %d %v", code, out)
	}
}

// A call's vectors fit one reply frame and its texts one request frame; a
// text larger than a frame's share goes alone, for the host to take or
// refuse.
func TestEmbedBatchKeepsEachCallWithinAFrame(t *testing.T) {
	short := make([]string, 4096)
	for i := range short {
		short[i] = "doc"
	}
	long := strings.Repeat("x", embedCallBytes/3)
	for _, c := range []struct {
		inputs []string
		dims   int64
		want   int
	}{
		{short, 0, 1}, {short, 768, 170}, {short, 3072, 42}, {short, 1, 4096},
		{[]string{long, long, long, long}, 2, 3}, {[]string{long + long + long + long, "doc"}, 2, 1},
	} {
		got := embedBatch(c.inputs, c.dims)
		if got != c.want || c.dims > 0 && int64(got)*c.dims > inference.MaxEmbedValues {
			t.Fatalf("embedBatch(%d inputs, %d) = %d, want %d", len(c.inputs), c.dims, got, c.want)
		}
	}
}

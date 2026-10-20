package inference

import (
	"strings"
	"testing"
)

// JSON that travels inside a string weighs only its bytes, so it is checked
// and never decoded into values whose number the caller picks.
func TestNestedJSONIsCheckedInPlace(t *testing.T) {
	for text, want := range map[string]bool{`{}`: true, " \t\r\n{\"a\":[1]} ": true, ``: false, `null`: true, " null\n": true, `nullx`: false, `[]`: false, `"{}"`: false, `{`: false, `{}{}`: false, `{"a":}`: false} {
		if jsonObject(text) != want {
			t.Errorf("%q: %v, want %v", text, !want, want)
		}
	}
	const members = 1 << 16
	schema := "{" + strings.Repeat(`"a":{},`, members) + `"a":{}}`
	if n := testing.AllocsPerRun(1, func() { jsonObject(schema) }); n > 64 {
		t.Errorf("checking %d members made %v allocations", members, n)
	}
	var marks strings.Builder
	for i := range members {
		if i > 0 {
			marks.WriteByte(',')
		}
		marks.WriteString(`"` + strings.Repeat("1", 1+i%9) + `":{}`)
	}
	if _, ok := readAnthropicCacheControls(`{"tools":{` + marks.String() + `}}`); ok {
		t.Errorf("%d cache marks were decoded", members)
	}
	if _, ok := readAnthropicCacheControls(`{"request":{"type":"ephemeral"},"messages":{"0":{"0":{"type":"ephemeral"}}}}`); !ok {
		t.Error("ordinary cache marks were refused")
	}
}

package verif_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/pkg/boundary"
)

const textToolSchema = "{\"type\":\"object\",\"required\":[\"value\"],\"properties\":{\"value\":{\"type\":\"string\",\"maxLength\":1024}},\"additionalProperties\":false}"

func FuzzModelOutputCodec(f *testing.F) {
	var codec boundary.ModelOutputCodec
	schema := json.RawMessage(textToolSchema)
	for _, input := range []string{
		"", "{\"value\":\"word\"}", "{\"value\":\"word\",}", "{\"value\":2}",
		"\x60\x60\x60json\n{\"value\":\"a,}b\"}\n\x60\x60\x60", "{\"value\":\"text\",\"extra\":1}",
		"{\"value\":\"a\",\"\\u0076alue\":\"b\"}", "{\"value\":\"unfinished",
		"\x60\x60\x60go\n{}\n\x60\x60\x60", "{} {}", "\xff\x00", strings.Repeat("[", 70),
	} {
		f.Add(input)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 128<<10 {
			t.Skip()
		}
		got, err := codec.Coerce(schema, raw)
		if err != nil {
			if len(got) != 0 {
				t.Fatal("partial arguments after failure")
			}
		} else {
			var decoded map[string]string
			if !json.Valid(got) || json.Unmarshal(got, &decoded) != nil || len(decoded) != 1 {
				t.Fatal("invalid result shape")
			}
			if _, ok := decoded["value"]; !ok || codec.Validate(schema, got) != nil || len(got) > boundary.MaxToolArgumentBytes {
				t.Fatal("result outside the trusted schema")
			}
			replay, err := codec.Coerce(schema, string(got))
			if err != nil || !bytes.Equal(replay, got) {
				t.Fatal("non-canonical replay")
			}
		}

		// A known valid invocation must survive only the supported repairs,
		// including when the string itself contains quotes, commas or fences.
		if len(raw) <= 1024 {
			quoted, err := json.Marshal(raw)
			if err != nil {
				t.Fatal(err)
			}
			input := "\x60\x60\x60json\n{\"value\":" + string(quoted) + ",}\n\x60\x60\x60"
			out, err := codec.Coerce(schema, input)
			if err != nil {
				t.Fatal("valid fenced invocation rejected", err)
			}
			var object map[string]string
			var want string
			if json.Unmarshal(quoted, &want) != nil || json.Unmarshal(out, &object) != nil || len(object) != 1 || object["value"] != want {
				t.Fatal("format repair altered string data")
			}
		}
	})
}

func TestCodecRejectsOversizedArguments(t *testing.T) {
	var codec boundary.ModelOutputCodec
	if b, err := codec.Coerce(json.RawMessage(textToolSchema), strings.Repeat(" ", boundary.MaxToolArgumentBytes+1)); err == nil || len(b) != 0 {
		t.Fatal("oversized input passed the codec")
	}
}

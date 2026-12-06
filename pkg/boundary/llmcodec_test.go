package boundary

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestCoerceValidatesUnambiguousValues(t *testing.T) {
	const definition = `{"type":"object","required":["n","s"],"properties":{"n":{"type":"integer"},"s":{"type":"string"}},"additionalProperties":false}`
	var codec ModelOutputCodec
	schema := json.RawMessage(definition)
	args := "```JSON\r\n" + `{"s":"text,} \\ \" ,]", "n":9007199254740993, }` + "\r\n```"
	clean, err := codec.Coerce(schema, args)
	if err != nil || string(clean) != `{"n":9007199254740993,"s":"text,} \\ \" ,]"}` {
		t.Fatalf("unexpected coercion %s, %v", clean, err)
	}
	if err := codec.Validate(schema, []byte(args)); !errors.Is(err, ErrToolArguments) {
		t.Fatal("strict approvals accepted model formatting")
	}
	for _, invalid := range []string{`{,}`, `{"s":"x","n":1,,}`, `{"s":"x","n":1,"\u006e":2}`, `{"s":"\ud800","n":1}`, `{"s":"x","n":"1"}`, `{"s":"x","n":1,"extra":true}`, `{"s":"x","n":1e99999}`, `{"s":"x","n":1}{}`, strings.Repeat(" ", MaxToolArgumentBytes+1)} {
		if _, err := codec.Coerce(schema, invalid); !errors.Is(err, ErrToolArguments) {
			t.Fatal("ambiguous, large or schema-invalid arguments passed through the codec")
		}
	}
	if err := codec.ValidateDefinition(json.RawMessage(`{"$ref":"https://invalid.example/tool"}`)); !errors.Is(err, ErrToolSchema) {
		t.Fatal("nonlocal schema")
	}
	accepted := `{"a":[1,2,],"b":"\ud83d\udca1"}`
	if out, err := codec.Coerce(json.RawMessage(`{}`), accepted); err != nil || string(out) != `{"a":[1,2],"b":"💡"}` {
		t.Fatal(out, err)
	}
}

func TestToolFailureStreakCheckpoint(t *testing.T) {
	const original = `{"z":7,"x":"private"}`
	var streak ToolFailureStreak
	if streak.Record("review", original, true) {
		t.Fatal("first failure blocked correction")
	}
	raw, err := json.Marshal(streak)
	if err != nil || strings.Contains(string(raw), "private") {
		t.Fatal("invalid checkpoint")
	}
	var resumed ToolFailureStreak
	if json.Unmarshal(raw, &resumed) != nil || !resumed.Record("review", "```json\n"+`{"x":"private","z":7,}`+"\n```", true) {
		t.Fatal("changed formatting reset the retry limit")
	}
	if resumed.Record("review", `{"z":8}`, true) || resumed.Record("review", `{"z":8}`, false) || resumed != (ToolFailureStreak{}) {
		t.Fatal("new arguments or success did not reset the streak")
	}
}

func TestDegenerationIndependentOfChunking(t *testing.T) {
	for _, step := range []int{1, 3, 773, 9000} {
		for _, raw := range []string{strings.Repeat("repeat three words. ", 300), strings.Repeat(" \t\n", 400), strings.Repeat(" \u2003\r", 400)} {
			var b DegenerationBreaker
			var err error
			for i := 0; i < len(raw) && err == nil; i += step {
				err = b.Feed(raw[i:min(i+step, len(raw))])
			}
			if !errors.Is(err, ErrDegenerateOutput) || b.Feed("later") == nil {
				t.Fatal(step, err)
			}
		}
	}
	var b DegenerationBreaker
	for i := 0; i < 10000; i++ {
		if err := b.Feed(fmt.Sprintf("Measurement %d grams.\n", i)); err != nil {
			t.Fatal("ordinary table rejected", i)
		}
	}
}

func TestRepeatedToolStringSurvivesEveryChunking(t *testing.T) {
	value := strings.Repeat("Quarterly change: +3.10%. \"q\" \\path\n", 360) + strings.Repeat(" ", 1200)
	raw, err := json.Marshal(map[string]string{"content": value})
	if err != nil {
		t.Fatal(err)
	}
	var codec ModelOutputCodec
	for _, step := range []int{1, 5, 136, len(raw)} {
		t.Run(fmt.Sprint(step), func(t *testing.T) {
			var s ToolArgumentStream
			for i := 0; i < len(raw); i += step {
				if err := s.Feed(string(raw[i:min(i+step, len(raw))])); err != nil {
					t.Fatal(i, err)
				}
			}
			if err := codec.Validate(json.RawMessage(`{"type":"object","properties":{"content":{"type":"string"}}}`), raw); err != nil {
				t.Fatal(err)
			}
			if err := s.Feed(strings.Repeat(" ", 1024)); !errors.Is(err, ErrDegenerateOutput) {
				t.Fatal("runaway JSON whitespace", err)
			}
		})
	}
	var large ToolArgumentStream
	_ = large.Feed("{\"text\":\"")
	if err := large.Feed(strings.Repeat("a", MaxToolArgumentBytes)); !errors.Is(err, ErrToolArguments) {
		t.Fatal(err)
	}
	if err := large.Feed("\"}"); !errors.Is(err, ErrToolArguments) {
		t.Fatal("argument size limit was cleared")
	}
}

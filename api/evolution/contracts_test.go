package evolution

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestTrainingSampleToolOrderCounts(t *testing.T) {
	row := TrainingSample{Index: 1, Before: 3, After: 2, ToolCallFailures: &[2]int{2, 1}}
	legacy, err := json.Marshal(row)
	if err != nil || !row.ValidToolFailures() || strings.Contains(string(legacy), "tool_order_failures") {
		t.Fatal("unordered trials gained an order measurement")
	}
	for _, pair := range [][2]int{{0, 0}, {2, 1}, {0, 1}} {
		row.ToolOrderFailures = &pair
		raw, err := json.Marshal(row)
		var restored TrainingSample
		if err != nil || json.Unmarshal(raw, &restored) != nil || !restored.ValidToolFailures() ||
			restored.ToolOrderFailures == nil || *restored.ToolOrderFailures != pair {
			t.Fatal("lost measured premature requests", pair)
		}
	}
	for _, pair := range [][2]int{{-1, 0}, {0, -1}, {3, 0}, {0, 2}} {
		row.ToolOrderFailures = &pair
		if row.ValidToolFailures() {
			t.Fatal("accepted invalid subset", pair)
		}
	}
	row.ToolOrderFailures = &[2]int{}
	row.ToolCallFailures = nil
	if row.ValidToolFailures() {
		t.Fatal("zero order violations require a tool measurement")
	}
}

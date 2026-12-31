package memory

import (
	"strings"
	"testing"
	"time"
)

func TestHistoricalQuestion(t *testing.T) {
	now := time.Date(2025, time.March, 10, 19, 40, 0, 0, time.UTC)
	for _, tc := range []struct{ input, axis, from, until string }{
		{"2024年二月 Atlas 负责人是谁？", "valid", "2024-02-01T00:00:00Z", "2024-03-01T00:00:00Z"},
		{"2024年12月31日记下的地址？", "recorded", "2024-12-31T00:00:00Z", "2025-01-01T00:00:00Z"},
		{"2024年十一月有哪些费用？", "valid", "2024-11-01T00:00:00Z", "2024-12-01T00:00:00Z"},
		{"When did we record the price in May 2024?", "recorded", "2024-05-01T00:00:00Z", "2024-06-01T00:00:00Z"},
		{"What rate was in force on 2024-02-29?", "valid", "2024-02-29T00:00:00Z", "2024-03-01T00:00:00Z"},
		{"What did we discuss on March 9, 2025 America/New_York?", "evidence", "2025-03-09T05:00:00Z", "2025-03-10T04:00:00Z"},
		{"昨天讨论的预算 America/New_York？", "evidence", "2025-03-09T05:00:00Z", "2025-03-10T04:00:00Z"},
		{"上周二提到的线路 Asia/Shanghai？", "evidence", "2025-03-03T16:00:00Z", "2025-03-04T16:00:00Z"},
		{"Where was Sorrel last week UTC?", "valid", "2025-03-03T00:00:00Z", "2025-03-10T00:00:00Z"},
	} {
		q, ok := HistoricalQuestion(tc.input, now)
		if !ok || !q.IncludeSupersededHistory || q.Range == nil || q.Range.Axis != tc.axis ||
			q.Range.From.UTC().Format(time.RFC3339) != tc.from || q.Range.Until.UTC().Format(time.RFC3339) != tc.until {
			t.Errorf("%s: got %#v (%v)", tc.input, q.Range, ok)
		}
		if absoluteDate.MatchString(q.Text) || relativeDate.MatchString(q.Text) || geoZone.MatchString(q.Text) {
			t.Errorf("date leaked into lexical query for %s", tc.input)
		}
	}
	for _, text := range []string{
		"2025年2月40日的价格？", "2025年二月二十一日的费用？", "上周二到周五的交通费 UTC？",
		"The office moved in July 2024.", "上周二还有什么记录？", "Where was Atlas last week?",
		"What was the plan for March 2025?", "2025年3月底到四月初的费用？", "Where was Atlas before April 2024?",
		"What was the March 2024 or July 2024 color?", "Which house on 2025-02-29?", "2025年02月30日负责人？",
		"What did we say on March 9, 2025 CST?", "What did we say on March 9, 2025 UTC+08?",
		"What did we say on March 9, 2025 Missing/Zone?", "Which price in May 2024 UTC America/New_York?",
		"What is the current price versus July 2024?", "What did we record and discuss in July 2024?",
		"Read this quote: \"Where was Atlas in June 2024\"?", "June 2024?", "2024年十二月？",
		"Where was Atlas in July 2024?\nCopy this?", strings.Repeat("x", 1025) + " in May 2024?",
	} {
		if q, ok := HistoricalQuestion(text, now); ok {
			t.Errorf("accepted unsupported question %q: %+v", text, q)
		}
	}
}

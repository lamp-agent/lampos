package memory

import (
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/harness"
)

var (
	absoluteDate     = regexp.MustCompile(`(?i)\b([12][0-9]{3})-(\d{2})-(\d{2})\b|([12][0-9]{3})年(1[0-2]|0?[1-9]|十一|十二|[一二三四五六七八九十])月(?:([0-3]?[0-9])[日号])?|\b(January|February|March|April|May|June|July|August|September|October|November|December)\s+(?:([0-3]?[0-9]),?\s+)?([12][0-9]{3})\b`)
	relativeDate     = regexp.MustCompile(`(?i)\b(?:yesterday|last (?:week|Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday))\b|昨天|昨日|上(?:周|星期)[一二三四五六日天]?`)
	geoZone          = regexp.MustCompile(`\b(?:UTC|[A-Za-z_]+(?:/[A-Za-z_+-]+){1,2})\b`)
	ambiguousPeriod  = regexp.MustCompile(`(?i)\b(?:since|before|after|through|until|between|today|tomorrow|now|current|gmt|[ecmp][ds]t|bst|local)\b|utc[+-]|以前|之前|之后|以后|以来|截至|月底|月初|月末|月[上中下]旬|从.+到|今天|现在|时区|北京时间`)
	recordedQuestion = regexp.MustCompile(`(?i)\b(?:record(?:ed)?|save[ds]?|logged)\b|录入|保存|记下`)
	evidenceQuestion = regexp.MustCompile(`(?i)\b(?:said|discuss(?:ed)?|mention(?:ed)?|say)\b|提到|说过|说了|讨论`)
	otherHistory     = regexp.MustCompile(`(?i)\b(?:earliest|formerly|previously|historical|history)\b|最早|第一次提到|曾经|历史|过去`)
	leftoverDate     = regexp.MustCompile(`[0-9一二三四五六七八九十]{1,4}[年月日号]|(?:到|至)[上本这]?(?:周|星期)[一二三四五六日天]`)
)

// AsksAboutPast prevents an unresolved request for past evidence from
// being silently answered by the current projection. It grants no access.
func AsksAboutPast(text string) bool {
	text = strings.TrimSpace(text)
	return len(text) <= 1024 && (strings.HasSuffix(text, "?") || strings.HasSuffix(text, "？")) &&
		(absoluteDate.MatchString(text) || relativeDate.MatchString(text) || otherHistory.MatchString(text))
}

// HistoricalQuestion recognizes a single completed calendar period in a
// direct question. It never infers a timezone from the machine, language or
// session. Absolute dates default to UTC. Relative dates require a zone.
// The caller must authorize historical access before using the result.
func HistoricalQuestion(text string, at time.Time) (Query, bool) {
	text = strings.TrimSpace(text)
	if at.IsZero() || len(text) > 1024 || (!strings.HasSuffix(text, "?") && !strings.HasSuffix(text, "？")) ||
		strings.ContainsAny(text, "\n\r\"“”`<>") || strings.Contains(text, "://") || ambiguousPeriod.MatchString(text) {
		return Query{}, false
	}
	zones := geoZone.FindAllString(text, 2)
	zone := "UTC"
	if len(zones) > 1 {
		return Query{}, false
	}
	if len(zones) == 1 {
		zone = zones[0]
		text = strings.Replace(text, zone, " ", 1)
	}
	absolute := absoluteDate.FindAllStringSubmatch(text, 2)
	relative := relativeDate.FindAllString(text, 2)
	if len(absolute)+len(relative) != 1 {
		return Query{}, false
	}
	axis := "valid"
	if recordedQuestion.MatchString(text) {
		axis = "recorded"
	}
	if evidenceQuestion.MatchString(text) {
		if axis == "recorded" {
			return Query{}, false
		}
		axis = "evidence"
	}
	var when string
	var window *harness.MemoryRange
	if len(relative) > 0 {
		if len(zones) != 1 {
			return Query{}, false
		}
		when = relative[0]
		window, _ = ResolveRelativeRange(axis, when, zone, at)
	} else {
		when = absolute[0][0]
		window = absolutePeriod(axis, absolute[0], zone)
	}
	if window == nil || !window.Valid() || window.Until.After(at) {
		return Query{}, false
	}
	topic := strings.TrimSpace(strings.Replace(text, when, " ", 1))
	if leftoverDate.MatchString(topic) || len(boundedTerms(topic)) == 0 {
		return Query{}, false
	}
	return Query{Text: topic, IncludeSupersededHistory: true, Range: window}, true
}

func absolutePeriod(axis string, m []string, zone string) *harness.MemoryRange {
	loc, err := memoryLocation(zone)
	if err != nil {
		return nil
	}
	var year, month int
	day := ""
	switch {
	case m[1] != "":
		year, _ = strconv.Atoi(m[1])
		month, _ = strconv.Atoi(m[2])
		day = m[3]
	case m[4] != "":
		year, _ = strconv.Atoi(m[4])
		month, _ = strconv.Atoi(m[5])
		if month == 0 {
			for i, name := range []string{"一", "二", "三", "四", "五", "六", "七", "八", "九", "十", "十一", "十二"} {
				if m[5] == name {
					month = i + 1
					break
				}
			}
		}
		day = m[6]
	default:
		year, _ = strconv.Atoi(m[9])
		d, err := time.Parse("January", m[7])
		if err != nil {
			return nil
		}
		month = int(d.Month())
		day = m[8]
	}
	n := 1
	if day != "" {
		n, _ = strconv.Atoi(day)
	}
	first := time.Date(year, time.Month(month), n, 0, 0, 0, 0, time.UTC)
	if first.Year() != year || int(first.Month()) != month || first.Day() != n {
		return nil
	}
	end := first.AddDate(0, 1, 0)
	if day != "" {
		end = first.AddDate(0, 0, 1)
	}
	return &harness.MemoryRange{Axis: axis, From: memoryDayBoundary(first, loc), Until: memoryDayBoundary(end, loc)}
}

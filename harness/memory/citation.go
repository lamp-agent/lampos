package memory

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
)

// Limit work per recalled source, including facts with many merged duplicates.
const citationWindow = 16

// A title is at most 48 visible runes, so its partial terms can never
// outweigh a full title, even with CJK bigrams and trigrams.
const namedSourceBonus = 1024

var (
	pageHint       = regexp.MustCompile(`(?i)(?:\bpage\s*#?\s*|#p)([0-9]{1,10})\b|第\s*([0-9]{1,10})\s*页`)
	spanHint       = regexp.MustCompile(`(?i)(?:^|[^0-9])([0-9]{1,18})\s*(?:ms\b|毫秒)`)
	spanRangeHint  = regexp.MustCompile(`(?i)#([0-9]{1,18})[–-][0-9]{1,18}ms\b`)
	mediaClockHint = regexp.MustCompile(`(?:^|[^0-9:])([0-9]{1,6}):([0-5][0-9])(?:\.([0-9]{1,3}))?(?:[^0-9:]|$)`)
	recordingHint  = regexp.MustCompile(`(?i)\b(?:recording|audio|video|clip)\b|音频|录音|视频|录像`)
	imageHint      = regexp.MustCompile(`(?i)\b(?:image|diagram|screenshot|photo)\b|图片|照片|截图|示意图`)
)

type citationQuery struct {
	text         string
	terms        map[string]bool
	modality     string
	page, millis int64
}

func newCitationQuery(text string) citationQuery {
	q := citationQuery{text: strings.ToLower(text), millis: -1}
	if text == "" {
		return q
	}
	q.terms = make(map[string]bool)
	for _, term := range LimitQueryTerms(QueryTerms(q.text), 64) {
		q.terms[term] = true
	}
	if d := pageHint.FindStringSubmatch(text); d != nil {
		q.page, _ = strconv.ParseInt(d[1]+d[2], 10, 64)
		q.modality = api.EvidenceDocumentPage
	} else if d := spanRangeHint.FindStringSubmatch(text); d != nil {
		q.millis, _ = strconv.ParseInt(d[1], 10, 64)
		q.modality = api.EvidenceAudioVideoSpan
	} else if recordingHint.MatchString(text) {
		q.modality = api.EvidenceAudioVideoSpan
		// Interpret timestamps only in a media question. A project may
		// describe latency in milliseconds or an appointment at 10:30.
		if d := spanHint.FindStringSubmatch(text); d != nil {
			q.millis, _ = strconv.ParseInt(d[1], 10, 64)
		} else if d := mediaClockHint.FindStringSubmatch(text); d != nil {
			minutes, _ := strconv.ParseInt(d[1], 10, 64)
			seconds, _ := strconv.ParseInt(d[2], 10, 64)
			ms, _ := strconv.ParseInt((d[3] + "000")[:3], 10, 64)
			q.millis = (minutes*60+seconds)*1000 + ms
		}
	} else if imageHint.MatchString(text) {
		q.modality = api.EvidenceImageRegion
	}
	return q
}

// Only the title visible in Citation and public location metadata participate.
// A quote, URI, or hidden title suffix must never influence the selected ID.
func (q citationQuery) matchesLocation(a api.EvidenceAnchor) bool {
	if q.modality == api.EvidenceDocumentPage && (a.PageNumber == nil || int64(*a.PageNumber) != q.page) {
		return false
	}
	if q.millis >= 0 && (a.StartMS == nil || a.EndMS == nil || *a.StartMS > q.millis || q.millis >= *a.EndMS) {
		return false
	}
	return true
}

func (q citationQuery) score(a api.EvidenceAnchor) int {
	if q.text == "" {
		return 0
	}
	n := 0
	if q.modality == a.Modality {
		n += 4
	}
	if a.Title != "" {
		title := strings.ToLower(citationLabel(a))
		terms := QueryTerms(title)
		if len(terms) > 0 && strings.Contains(q.text, title) && (len(terms) > 1 || q.terms[title] || strings.ContainsFunc(title, cjk)) {
			n += namedSourceBonus
		}
		for _, term := range terms {
			if q.terms[term] {
				n++
			}
		}
	}
	return n
}

// SelectCitation breaks relevance ties by input order (newest first).
// Omit a citation when a requested page or time is outside the visible set.
func SelectCitation(query string, latest []api.EvidenceAnchor) string {
	return newCitationQuery(query).selectFrom(latest)
}

func (q citationQuery) selectFrom(latest []api.EvidenceAnchor) string {
	best, index, named := -1, -1, false
	for i, a := range latest[:min(citationWindow, len(latest))] {
		score := q.score(a)
		named = named || score >= namedSourceBonus
		if q.matchesLocation(a) && score > best {
			best, index = score, i
		}
	}
	// If the requested title is known but the page or time belongs only
	// to a different source, prefer no citation over a misleading one.
	if index < 0 || named && best < namedSourceBonus {
		return ""
	}
	return Citation(latest[index])
}

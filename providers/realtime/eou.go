package realtime

import (
	"context"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	semanticHold             = 900 * time.Millisecond
	maxBackchannelDurationMS = 550
)

// IsBackchannelUtterance classifies short listener acknowledgements (e.g., "嗯嗯", "uh-huh")
// so smart barge-in can keep assistant playback flowing while explicit interruptions cancel immediately.
func IsBackchannelUtterance(text string, durationMS int) bool {
	if durationMS > maxBackchannelDurationMS {
		return false
	}
	cleaned := strings.TrimSpace(strings.ToLower(text))
	cleaned = strings.Trim(cleaned, ".,!?;:~`'\"“”‘’。，！？；：、…—()（）[]【】")
	if cleaned == "" {
		return true
	}
	for _, hard := range []string{"停", "等等", "等一下", "不对", "别说了", "打断", "wait", "stop", "hold on", "no,", "actually"} {
		if cleaned == hard || strings.HasPrefix(cleaned, hard) {
			return false
		}
	}
	switch cleaned {
	case "嗯", "嗯嗯", "哦", "哦哦", "噢", "好", "好的", "好啊", "明白", "了解了", "收到", "对", "对对", "是的", "没错", "可以", "行", "继续",
		"uh-huh", "uh huh", "mm-hmm", "mm hmm", "mhm", "hmm", "yeah", "yep", "yes", "ok", "okay", "right", "got it", "sure", "go on":
		return true
	default:
		return false
	}
}

type utteranceProbe struct {
	cancel context.CancelFunc
	done   chan struct{}
	text   string
	err    error
}

func (d *detector) holdBytes() int { return 2 * d.rate * int(semanticHold.Milliseconds()) / 1000 }

// Probe ASR after the initial pause using immutable PCM. Keep capture open
// under the same speech ID until the result looks complete or the hold ends.
func (d *detector) beginProbe(s *composedSession) error {
	if d.probe != nil {
		return nil
	}
	if s.probing >= 2 {
		return d.finish(s)
	}
	ctx, cancel := context.WithCancel(s.ctx)
	probe := &utteranceProbe{cancel: cancel, done: make(chan struct{})}
	d.probe = probe
	pcm := slices.Clone(d.utterance)
	deadline := time.Now().Add(semanticHold)
	s.probing++
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		defer func() {
			s.mu.Lock()
			s.probing--
			s.mu.Unlock()
		}()
		probe.text, probe.err = s.provider.asr.Transcribe(ctx, pcm, d.rate)
		close(probe.done)
		hold := probe.err == nil && needsSemanticHold(probe.text)
		if hold && d.onSpeculative != nil && strings.TrimSpace(probe.text) != "" {
			partial := strings.TrimSpace(probe.text)
			hook := d.onSpeculative
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				pctx, pcancel := context.WithTimeout(s.ctx, 700*time.Millisecond)
				defer pcancel()
				hook(pctx, partial)
			}()
		}
		s.mu.Lock()
		if !hold && d.probe == probe && d.voicedFrames != 0 {
			// Give speech already crossing the onset threshold one frame
			// to prove it is a continuation.
			hold = true
			if onsetDeadline := time.Now().Add(20 * time.Millisecond); onsetDeadline.Before(deadline) {
				deadline = onsetDeadline
			}
		}
		s.mu.Unlock()
		if hold {
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.ctx.Err() == nil && d.probe == probe {
			if err := d.finish(s); err != nil {
				s.failure = err
				s.wake()
			}
		}
	}()
	return nil
}

func (d *detector) cancelProbe() {
	if d.probe != nil {
		d.probe.cancel()
		d.probe = nil
	}
}

func needsSemanticHold(text string) bool {
	text = strings.TrimSpace(strings.ToLower(text))
	text = strings.TrimRight(text, "\"'”’」』")
	if text == "" {
		return false
	}
	if strings.HasSuffix(text, "...") || strings.HasSuffix(text, "……") {
		return true
	}
	// A direct question or exclamation provides stronger evidence than
	// individual connective words.
	for _, mark := range []string{"?", "!", "？", "！"} {
		if strings.HasSuffix(text, mark) {
			return false
		}
	}
	last, _ := utf8.DecodeLastRuneInString(text)
	if strings.ContainsRune(",;:，、；：…—", last) {
		return true
	}
	if strings.Count(text, "(") > strings.Count(text, ")") || strings.Count(text, "（") > strings.Count(text, "）") {
		return true
	}
	text = strings.TrimRightFunc(text, func(r rune) bool { return unicode.IsPunct(r) || unicode.IsSpace(r) })
	for _, tail := range []string{
		"um", "uh", "erm", "hmm", "let me think", "and", "or", "but", "because", "if", "such as", "for example",
		"first", "second", "third",
	} {
		if text == tail || strings.HasSuffix(text, " "+tail) {
			return true
		}
	}
	for _, tail := range []string{"嗯", "呃", "额", "那个", "这个", "我想想", "让我想想", "就是", "然后", "因为", "比如", "或者", "第一", "第二"} {
		if strings.HasSuffix(text, tail) {
			return true
		}
	}
	return false
}

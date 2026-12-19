package realtime

import (
	"context"
	"encoding/binary"
	"math"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

const voicedOnsetFrames = 2

// Analyze 10 ms windows independent of network packet boundaries. Threshold
// measures RMS on the normalized [-1, 1] PCM16 scale.
type detector struct {
	rate, prefixBytes, endBytes       int
	threshold                         float64
	auto, adapt, semantic             bool
	noiseFloor                        float64
	window, coefficients              []float64
	partial, prefix, onset, utterance []byte
	user                              string
	silentBytes, voicedFrames         int
	probe                             *utteranceProbe
	// Smart backchannel & speculative prefetch hooks.
	smartBackchannel    bool
	deferredBargeIn     bool
	bargeInStartSamples int64
	onSpeculative       func(context.Context, string)
	// Number of input samples consumed by the detector, excluding partial.
	samples int64
}

func validPCM(f model.MediaFormat) bool {
	return (f.MIME == "" || f.MIME == "audio/pcm" || f.MIME == "audio/pcm16") && (f.Channels == 0 || f.Channels == 1)
}

func newDetector(o model.RealtimeOptions) (detector, error) {
	rate := o.AudioIn.SampleRateHz
	if rate == 0 {
		rate = 24000
	}
	if rate < 8000 || rate > 48000 || !validPCM(o.AudioIn) || !validPCM(o.AudioOut) || (o.AudioOut.SampleRateHz != 0 && o.AudioOut.SampleRateHz != 24000) {
		return detector{}, api.ErrInvalid
	}
	prefix, end, threshold := 120, 180, 0.025
	adapt, semantic, smartBackchannel := true, true, false
	if o.VAD != nil {
		if o.VAD.Threshold != 0 {
			threshold = o.VAD.Threshold
		}
		prefix = o.VAD.PrefixPaddingMS
		if o.VAD.AdaptiveNoiseFloor != nil {
			adapt = *o.VAD.AdaptiveNoiseFloor
		}
		if o.VAD.SemanticEOU != nil {
			semantic = *o.VAD.SemanticEOU
		}
		if o.VAD.SmartBackchannel != nil {
			smartBackchannel = *o.VAD.SmartBackchannel
		}
		if !semantic {
			end = 500
		}
		if o.VAD.SilenceDurationMS != 0 {
			end = o.VAD.SilenceDurationMS
		}
	}
	if math.IsNaN(threshold) || threshold <= 0 || threshold > 1 || prefix < 0 || prefix > 2000 || end < 10 || end > 10000 {
		return detector{}, api.ErrInvalid
	}
	d := detector{
		rate: rate, threshold: threshold, auto: o.ServerVAD, adapt: adapt, semantic: semantic,
		smartBackchannel: smartBackchannel, onSpeculative: o.OnSpeculativeTranscript,
		noiseFloor: 0.004, prefixBytes: 2 * (rate * prefix / 1000), endBytes: 2 * (rate * end / 1000),
	}
	if d.auto {
		size := rate / 100
		d.window = make([]float64, size)
		for i := range d.window {
			d.window[i] = 0.5 - 0.5*math.Cos(2*math.Pi*float64(i)/float64(size))
		}
		for k := 1; k < size/2; k++ {
			if hz := k * rate / size; hz >= 300 && hz <= 3400 {
				d.coefficients = append(d.coefficients, 2*math.Cos(2*math.Pi*float64(k)/float64(size)))
			}
		}
	}
	return d, nil
}

func (d *detector) feed(s *composedSession, e model.RealtimeEvent) error {
	if len(e.Data) == 0 || len(e.Data)%2 != 0 || len(e.Data) > 1<<20 || !validPCM(e.Format) || (e.Format.SampleRateHz != 0 && e.Format.SampleRateHz != d.rate) {
		return api.ErrInvalid
	}
	if !d.auto {
		if d.user == "" {
			if err := d.start(s); err != nil {
				return err
			}
		}
		if len(d.utterance)+len(e.Data) > 2*d.rate*120 {
			return api.ErrInvalid
		}
		d.utterance = append(d.utterance, e.Data...)
		d.samples += int64(len(e.Data) / 2)
		return nil
	}
	block := 2 * (d.rate / 100)
	data := append(d.partial, e.Data...)
	for len(data) >= block {
		if err := d.analyze(s, data[:block]); err != nil {
			return err
		}
		data = data[block:]
	}
	d.partial = append(d.partial[:0], data...)
	return nil
}

func (d *detector) analyze(s *composedSession, pcm []byte) error {
	voiced := d.isSpeech(pcm)
	onsetNeed := voicedOnsetFrames
	if d.user == "" && s.assistantActive() && d.smartBackchannel {
		// Require 40 ms sustained voicing during active assistant playback
		// to avoid false barge-in from impulsive clicks or room echoes.
		onsetNeed = 4
	}
	if voiced {
		d.voicedFrames = min(d.voicedFrames+1, onsetNeed)
	} else {
		d.voicedFrames = 0
	}
	if d.user == "" {
		if d.voicedFrames < onsetNeed {
			if voiced {
				d.onset = append(d.onset, pcm...)
			} else {
				d.keepPrefix(d.onset)
				d.onset = d.onset[:0]
				d.keepPrefix(pcm)
			}
			d.samples += int64(len(pcm) / 2)
			return nil
		}
		if err := d.start(s); err != nil {
			return err
		}
	}
	if len(d.utterance)+len(pcm) > 2*d.rate*120 {
		return api.ErrInvalid
	}
	d.utterance = append(d.utterance, pcm...)
	d.samples += int64(len(pcm) / 2)
	if d.deferredBargeIn {
		durMS := int((d.samples - d.bargeInStartSamples) * 1000 / int64(d.rate))
		if durMS > maxBackchannelDurationMS {
			d.deferredBargeIn = false
			s.preemptAssistantLocked()
		}
	}
	if d.voicedFrames >= voicedOnsetFrames {
		d.silentBytes = 0
		d.cancelProbe()
	} else {
		d.silentBytes += len(pcm)
	}
	// Wait through the onset check if speech resumes at the silence boundary.
	if d.silentBytes >= d.endBytes && !voiced {
		if !d.semantic || d.silentBytes >= d.endBytes+d.holdBytes() {
			return d.finish(s)
		}
		return d.beginProbe(s)
	}
	return nil
}

func (d *detector) keepPrefix(pcm []byte) {
	if len(pcm) >= d.prefixBytes {
		d.prefix = append(d.prefix[:0], pcm[len(pcm)-d.prefixBytes:]...)
		return
	}
	if room := d.prefixBytes - len(pcm); len(d.prefix) > room {
		d.prefix = append(d.prefix[:0], d.prefix[len(d.prefix)-room:]...)
	}
	d.prefix = append(d.prefix, pcm...)
}

func (d *detector) isSpeech(pcm []byte) bool {
	const scale = 1.0 / 32768
	var energy, peak float64
	var sample [480]float64 // Up to 10 ms at 48 kHz.
	var sum float64
	n := len(pcm) / 2
	for i := range n {
		v := float64(int16(binary.LittleEndian.Uint16(pcm[2*i:]))) * scale
		sample[i] = v
		sum += v
		energy += v * v
		if a := math.Abs(v); a > peak {
			peak = a
		}
	}
	rms := math.Sqrt(energy / float64(n))
	// Reject ultra-high-crest impulsive transients (e.g., mechanical keyboard clicks or desk taps).
	if rms > 0 && peak > 0.90 && peak/rms > 7.5 {
		return false
	}
	threshold := d.threshold
	// Hysteresis keeps quiet phonemes inside speech through brief dropouts.
	if d.user != "" && d.silentBytes < 2*(d.rate*20/1000) {
		threshold *= 0.75
	}
	bandRMS := rms
	var ratio float64
	if rms >= threshold {
		ratio = d.speechBandRatio(sample[:n], sum/float64(n))
		bandRMS *= math.Sqrt(ratio)
	}
	// At low rates, the speech band covers most of the available spectrum.
	// Demand a larger fraction there to keep broadband noise out.
	minRatio := max(0.58, 6200/float64(d.rate)+0.10)
	if ratio >= minRatio && (!d.adapt || bandRMS >= 2.5*d.noiseFloor) {
		return true
	}
	if d.adapt {
		// A 25th percentile tracker in log amplitude. Adapt down three
		// times faster than up, and use speech-band energy on loud frames
		// so low rumble cannot raise the in-band threshold.
		target := max(bandRMS, 0.0001)
		if target >= d.noiseFloor {
			d.noiseFloor = min(target, d.noiseFloor*1.015)
		} else {
			d.noiseFloor = max(target, d.noiseFloor*0.956)
		}
	}
	return false
}

func (d *detector) speechBandRatio(samples []float64, mean float64) float64 {
	previous := samples[0] - mean
	crossings := 0
	for _, v := range samples[1:] {
		centered := v - mean
		if (centered < 0) != (previous < 0) {
			crossings++
		}
		previous = centered
	}
	// Crossings per second keep the decision independent of sample rate.
	crossingRate := crossings * d.rate / len(samples)
	if crossingRate < 200 || crossingRate > 8400 {
		return 0
	}
	var total float64
	for i, v := range samples {
		samples[i] = (v - mean) * d.window[i]
		total += samples[i] * samples[i]
	}
	var band float64
	for _, coefficient := range d.coefficients {
		var previous, older float64
		for _, v := range samples {
			previous, older = v+coefficient*previous-older, previous
		}
		band += previous*previous + older*older - coefficient*previous*older
	}
	// Parseval's relation supplies the broadband denominator, including DC
	// leakage, low rumble and frequencies above the Goertzel speech band.
	if total == 0 {
		return 0
	}
	return max(0, 2*band/(float64(len(samples))*total))
}

func (d *detector) start(s *composedSession) error {
	if d.smartBackchannel && s.assistantActive() {
		d.deferredBargeIn = true
		d.bargeInStartSamples = d.samples
	} else {
		d.deferredBargeIn = false
		s.preemptAssistantLocked()
	}
	if len(s.queue) >= maxEvents {
		return api.ErrConflict
	}
	d.user = s.id("speech")
	d.utterance, d.prefix = d.prefix, nil
	d.utterance = append(d.utterance, d.onset...)
	d.onset = d.onset[:0]
	start := d.samples - int64(len(d.utterance)/2)
	s.enqueue(model.RealtimeEvent{Kind: model.SpeechStart, TurnID: d.user, Role: api.User, Offset: d.sampleOffset(start)})
	return nil
}

func (d *detector) sampleOffset(sample int64) time.Duration {
	rate := int64(d.rate)
	return time.Duration(sample/rate)*time.Second + time.Duration(sample%rate)*time.Second/time.Duration(rate)
}

func (d *detector) commit(s *composedSession) error {
	if len(d.partial) > 0 {
		data := d.partial
		d.partial = nil
		if d.user != "" {
			if len(d.utterance)+len(data) > 2*d.rate*120 {
				return api.ErrInvalid
			}
			if d.voicedFrames != 0 {
				d.cancelProbe()
			}
			d.utterance = append(d.utterance, data...)
		} else {
			d.keepPrefix(d.onset)
			d.onset = d.onset[:0]
			d.voicedFrames = 0
			d.keepPrefix(data)
		}
		d.samples += int64(len(data) / 2)
	}
	if d.user == "" {
		return nil
	}
	return d.finish(s)
}

func (d *detector) finish(s *composedSession) error {
	if len(s.queue) >= maxEvents || len(s.history)+s.recognizing >= maxMessages-1 || s.recognizing >= 4 {
		return api.ErrConflict
	}
	user, pcm := d.user, d.utterance
	probe := d.probe
	deferred := d.deferredBargeIn
	durMS := int((d.samples - d.bargeInStartSamples) * 1000 / int64(d.rate))
	d.probe = nil
	d.deferredBargeIn = false
	d.user, d.utterance, d.silentBytes = "", nil, 0
	d.voicedFrames = 0
	s.enqueue(model.RealtimeEvent{Kind: model.SpeechEnd, TurnID: user, Role: api.User, Offset: d.sampleOffset(d.samples)})
	if deferred {
		s.wg.Add(1)
		s.recognizing++
		go func() {
			defer s.wg.Done()
			var text string
			var err error
			if probe != nil {
				select {
				case <-probe.done:
					text, err = probe.text, probe.err
				case <-s.ctx.Done():
					err = s.ctx.Err()
				}
			} else {
				text, err = s.provider.asr.Transcribe(s.ctx, pcm, d.rate)
			}
			s.mu.Lock()
			if s.ctx.Err() != nil {
				s.recognizing--
				s.mu.Unlock()
				return
			}
			if err == nil && IsBackchannelUtterance(text, durMS) && s.assistantActive() {
				s.recognizing--
				s.enqueue(model.RealtimeEvent{Kind: model.UserTurnDiscarded, Role: api.User, TurnID: user})
				s.wake()
				s.mu.Unlock()
				return
			}
			s.preemptAssistantLocked()
			g := s.newGeneration(user)
			g.frames, s.frames = s.frames, nil
			previous := s.recognitionTail
			committed := make(chan struct{})
			s.recognitionTail = committed
			s.launch(g, func() error { return s.recognizeWithText(g, text, err, previous, committed) })
			s.mu.Unlock()
		}()
		return nil
	}
	g := s.newGeneration(user)
	g.frames, s.frames = s.frames, nil
	previous := s.recognitionTail
	committed := make(chan struct{})
	s.recognitionTail = committed
	s.recognizing++
	s.launch(g, func() error { return s.recognize(g, pcm, previous, committed, probe) })
	return nil
}

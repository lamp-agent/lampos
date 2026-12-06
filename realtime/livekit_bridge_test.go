package realtime

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/pion/opus"
)

func TestLiveKitOpusRoundTripAtProviderSampleRate(t *testing.T) {
	encoder, err := newLiveKitAudioEncoder()
	if err != nil {
		t.Fatal(err)
	}
	decoder, err := opus.NewDecoderWithOutput(liveKitSampleRate, 1)
	if err != nil {
		t.Fatal(err)
	}
	var pcm [960]byte
	for i := 0; i < len(pcm)/2; i++ {
		sample := int16(14000 * math.Sin(2*math.Pi*1000*float64(i)/liveKitSampleRate))
		binary.LittleEndian.PutUint16(pcm[i*2:], uint16(sample))
	}
	var compressed [1275]byte
	var decoded [480]int16
	for range 3 {
		encoded, err := encoder.encode(pcm[:], compressed[:])
		if err != nil {
			t.Fatal(err)
		}
		n, err := decoder.DecodeToInt16(compressed[:encoded], decoded[:])
		if err != nil || n != len(decoded) {
			t.Fatalf("decoded %d samples: %v", n, err)
		}
	}
	var energy float64
	for _, sample := range decoded {
		energy += float64(sample) * float64(sample)
	}
	if rms := math.Sqrt(energy / float64(len(decoded))); rms < 5000 || rms > 15000 {
		t.Fatalf("unexpected round-trip signal level: %.1f", rms)
	}
}

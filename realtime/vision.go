package realtime

import (
	"bytes"
	"fmt"
	"image"
	"image/jpeg"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/boundary"
	"github.com/lamp-agent/lampos/providers"
)

const MaxVisionBytes = 1 << 20
const maxVisionEdge = 768

// Keyframe is normalized, metadata-free JPEG. Its time comes from the
// receiving server, never the client's offset or wall clock.
type Keyframe struct {
	At   time.Time
	Kind providers.MediaKind
	JPEG []byte
}

// VisionFrameBuffer's zero value samples at most once a second. Reset clears
// both the visual history and similarity state when the track is disabled.
type VisionFrameBuffer struct {
	encodeMu    sync.Mutex
	mu          sync.Mutex
	lastAttempt time.Time
	frames      [3]Keyframe
	next, size  int
	signature   [16 * 16 * 3]byte
}

func (v *VisionFrameBuffer) Reset() {
	v.encodeMu.Lock()
	defer v.encodeMu.Unlock()
	v.mu.Lock()
	defer v.mu.Unlock()
	v.frames = [3]Keyframe{}
	v.signature = [16 * 16 * 3]byte{}
	v.next, v.size = 0, 0
	// Keep lastAttempt: toggling the camera must not bypass the frame-rate limit.
}

func sampleSignature(img image.Image) (sig [16 * 16 * 3]byte) {
	b := img.Bounds()
	for y := 0; y < 16; y++ {
		for x := 0; x < 16; x++ {
			r, g, bv, _ := img.At(b.Min.X+(2*x+1)*b.Dx()/32, b.Min.Y+(2*y+1)*b.Dy()/32).RGBA()
			i := 3 * (16*y + x)
			sig[i], sig[i+1], sig[i+2] = byte(r>>8), byte(g>>8), byte(bv>>8)
		}
	}
	return sig
}

func changed(a, b [16 * 16 * 3]byte) bool {
	var total, large int
	for i := range a {
		d := int(a[i]) - int(b[i])
		if d < 0 {
			d = -d
		}
		total += d
		if d >= 24 {
			large++
		}
	}
	return total >= len(a)*3 || large >= 6
}

// InspectVisionFrame verifies a complete image received on the vision track.
func InspectVisionFrame(raw []byte, declared string) (boundary.ImageHeader, error) {
	if len(raw) == 0 || len(raw) > MaxVisionBytes {
		return boundary.ImageHeader{}, api.ErrInvalid
	}
	header, _, err := boundary.InspectImageStream(bytes.NewReader(raw), boundary.Policy{
		MaxBytes: MaxVisionBytes, MaxWidth: 4096, MaxHeight: 4096, MaxPixels: 4 << 20, AllowedMIME: []string{"image/jpeg", "image/png"},
	})
	if err != nil || header.MIME() != declared {
		return boundary.ImageHeader{}, fmt.Errorf("%w: invalid vision frame", api.ErrInvalid)
	}
	return header, nil
}

// FrameStatus distinguishes a verified duplicate from a frame dropped
// before sampling. A duplicate can be acknowledged without sending it
// upstream again.
type FrameStatus uint8

const (
	FrameSkipped FrameStatus = iota
	FrameUnchanged
	FrameStored
)

func (v *VisionFrameBuffer) Push(at time.Time, kind providers.MediaKind, mime string, raw []byte) (Keyframe, bool, error) {
	frame, status, err := v.Sample(at, kind, mime, raw)
	return frame, status == FrameStored, err
}

// Sample accepts JPEG and the older PNG wire format. A sampled frame is fully
// decoded and re-encoded before entering the ring or crossing a model boundary.
func (v *VisionFrameBuffer) Sample(at time.Time, kind providers.MediaKind, mime string, raw []byte) (Keyframe, FrameStatus, error) {
	if at.IsZero() || (kind != providers.VideoFrame && kind != providers.ScreenFrame) || len(raw) == 0 || len(raw) > MaxVisionBytes {
		return Keyframe{}, FrameSkipped, api.ErrInvalid
	}
	media, err := InspectVisionFrame(raw, mime)
	if err != nil {
		return Keyframe{}, FrameSkipped, err
	}
	width, height := media.Dimensions()
	if !v.encodeMu.TryLock() {
		return Keyframe{}, FrameSkipped, nil
	}
	defer v.encodeMu.Unlock()
	if !v.lastAttempt.IsZero() && at.Sub(v.lastAttempt) < time.Second {
		return Keyframe{}, FrameSkipped, nil
	}
	v.lastAttempt = at
	src, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return Keyframe{}, FrameSkipped, fmt.Errorf("%w: corrupt vision frame", api.ErrInvalid)
	}
	sig := sampleSignature(src)
	sameTrack := v.size > 0 && v.frames[(v.next+2)%3].Kind == kind
	if sameTrack && kind != providers.ScreenFrame && !changed(sig, v.signature) {
		return Keyframe{}, FrameUnchanged, nil
	}
	if longest := max(width, height); longest > maxVisionEdge {
		w, h := max(1, width*maxVisionEdge/longest), max(1, height*maxVisionEdge/longest)
		dst := image.NewRGBA(image.Rect(0, 0, w, h))
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				dst.Set(x, y, src.At(x*width/w, y*height/h))
			}
		}
		src = dst
	}
	var out bytes.Buffer
	if err := jpeg.Encode(&out, src, &jpeg.Options{Quality: 78}); err != nil {
		return Keyframe{}, FrameSkipped, err
	}
	if out.Len() > MaxVisionBytes {
		return Keyframe{}, FrameSkipped, api.ErrInvalid
	}
	// A one-character edit on a shared terminal can fall between signature
	// samples. Compare the normalized transmitted image exactly for screens.
	if sameTrack && kind == providers.ScreenFrame && bytes.Equal(v.frames[(v.next+2)%3].JPEG, out.Bytes()) {
		return Keyframe{}, FrameUnchanged, nil
	}
	frame := Keyframe{At: at, Kind: kind, JPEG: out.Bytes()}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.signature = sig
	v.frames[v.next] = frame
	v.next = (v.next + 1) % len(v.frames)
	v.size = min(v.size+1, len(v.frames))
	frame.JPEG = bytes.Clone(frame.JPEG)
	return frame, FrameStored, nil
}

// LatestAt returns the most recent retained sample at or before the cutoff.
// Passing a zero cutoff returns the latest sample.
func (v *VisionFrameBuffer) LatestAt(at time.Time) (Keyframe, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for n := 1; n <= v.size; n++ {
		frame := v.frames[(v.next+len(v.frames)-n)%len(v.frames)]
		if at.IsZero() || !frame.At.After(at) {
			frame.JPEG = bytes.Clone(frame.JPEG)
			return frame, true
		}
	}
	return Keyframe{}, false
}

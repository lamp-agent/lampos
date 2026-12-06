package realtime

import (
	"bytes"
	"errors"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"image/png"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

func testVisionImage(t *testing.T, w, h int, c color.Color) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	draw.Draw(img, img.Bounds(), image.NewUniform(c), image.Point{}, draw.Src)
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestVisionFrameSamplingAndRing(t *testing.T) {
	var v VisionFrameBuffer
	start := time.Unix(100, 0)
	raw := testVisionImage(t, 1024, 256, color.White)
	for i := 0; i < 20; i++ {
		f, ok, err := v.Push(start.Add(time.Duration(i)*50*time.Millisecond), providers.VideoFrame, "image/png", raw)
		if err != nil || ok != (i == 0) {
			t.Fatalf("frame %d accepted=%v err=%v", i, ok, err)
		}
		if ok {
			cfg, err := jpeg.DecodeConfig(bytes.NewReader(f.JPEG))
			if err != nil || cfg.Width != 768 || cfg.Height != 192 {
				t.Fatal(cfg, err)
			}
			f.JPEG[0] = 0
		}
	}
	if _, ok, err := v.Push(start.Add(time.Second), providers.VideoFrame, "image/png", raw); err != nil || ok {
		t.Fatal("unchanged frame", ok, err)
	}
	for i, c := range []color.Color{color.Black, color.White, color.Black} {
		_, ok, err := v.Push(start.Add(time.Duration(i+2)*time.Second), providers.VideoFrame, "image/png", testVisionImage(t, 16, 16, c))
		if !ok || err != nil {
			t.Fatal("changed scene", i, err)
		}
	}
	if _, ok := v.LatestAt(start); ok {
		t.Fatal("evicted frame survived")
	}
	f, ok := v.LatestAt(start.Add(2500 * time.Millisecond))
	if !ok || !f.At.Equal(start.Add(2*time.Second)) {
		t.Fatal("selected a future frame")
	}
	v.Reset()
	if _, ok := v.LatestAt(time.Time{}); ok {
		t.Fatal("old mode survived reset")
	}
	if _, ok, err := v.Push(start.Add(4200*time.Millisecond), providers.ScreenFrame, "image/png", raw); ok || err != nil {
		t.Fatal("toggle bypassed rate limit", ok, err)
	}
}

func TestVisionFrameRejectsUnusableMedia(t *testing.T) {
	raw := testVisionImage(t, 32, 32, color.Black)
	for _, q := range []struct {
		mime string
		raw  []byte
	}{
		{"image/jpeg", raw}, {"image/png", raw[:len(raw)/2]}, {"image/png", []byte("frame")}, {"image/png", make([]byte, MaxVisionBytes+1)},
	} {
		var v VisionFrameBuffer
		if _, ok, err := v.Push(time.Unix(1, 0), providers.VideoFrame, q.mime, q.raw); ok || !errors.Is(err, api.ErrInvalid) {
			t.Fatal("accepted bad frame", q.mime, len(q.raw), err)
		}
		if _, ok := v.LatestAt(time.Time{}); ok {
			t.Fatal("corrupt frame entered ring")
		}
	}
}

func TestVisionFrameKeepsSmallScreenEdit(t *testing.T) {
	var v VisionFrameBuffer
	img := image.NewRGBA(image.Rect(0, 0, 256, 256))
	draw.Draw(img, img.Bounds(), image.White, image.Point{}, draw.Src)
	encode := func() []byte {
		var b bytes.Buffer
		if err := png.Encode(&b, img); err != nil {
			t.Fatal(err)
		}
		return b.Bytes()
	}
	start := time.Unix(5, 0)
	if _, ok, err := v.Push(start, providers.ScreenFrame, "image/png", encode()); !ok || err != nil {
		t.Fatal(err)
	}
	draw.Draw(img, image.Rect(1, 1, 4, 4), image.Black, image.Point{}, draw.Src)
	edit := encode()
	if _, ok, err := v.Push(start.Add(time.Second), providers.ScreenFrame, "image/png", edit); !ok || err != nil {
		t.Fatal("small text edit missed", err)
	}
	if _, ok, err := v.Push(start.Add(2*time.Second), providers.ScreenFrame, "image/png", edit); ok || err != nil {
		t.Fatal("static screen repeated", err)
	}
}

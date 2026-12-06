package verif_test

import (
	"bytes"
	"errors"
	"image"
	"image/png"
	"io"
	"testing"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/pkg/boundary"
)

func pngFixture(t testing.TB, w, h int) []byte {
	t.Helper()
	var data bytes.Buffer
	if err := png.Encode(&data, image.NewGray(image.Rect(0, 0, w, h))); err != nil {
		t.Fatal(err)
	}
	return data.Bytes()
}

func FuzzInspectAndSanitize(f *testing.F) {
	f.Add(pngFixture(f, 4, 2), uint16(512))
	f.Add(pngFixture(f, 9, 8), uint16(512))
	f.Add([]byte("a note, not a picture"), uint16(24))
	f.Add([]byte("re\u0301sume\u0301"), uint16(30))
	f.Add([]byte("\x89PNG\r\n\x1a\n"), uint16(48))
	f.Add([]byte{0xff, 0xfe}, uint16(128))
	f.Add(bytes.Repeat([]byte{'x'}, 4097), uint16(1024))
	f.Fuzz(func(t *testing.T, data []byte, limit uint16) {
		if len(data) > 64<<10 {
			t.Skip()
		}
		capacity := int64(limit%4096 + 1)
		policy := boundary.Policy{MaxBytes: capacity, MaxPixels: 64, MaxWidth: 32, MaxHeight: 32,
			AllowedMIME: []string{"text/plain", "image/png", "image/jpeg", "image/gif", "image/webp"}}
		r := bytes.NewReader(data)
		first, err := boundary.InspectAndSanitize(r, policy)
		if int64(len(data)-r.Len()) > capacity+1 {
			t.Fatal("read beyond limit plus one lookahead byte")
		}
		next, retry := boundary.InspectAndSanitize(bytes.NewReader(data), policy)
		if (err == nil) != (retry == nil) || err != nil && err.Error() != retry.Error() {
			t.Fatal("non-deterministic decision")
		}
		if err != nil {
			if len(first.Bytes()) != 0 || len(next.Bytes()) != 0 {
				t.Fatal("rejected data released")
			}
			return
		}
		if int64(len(data)) > capacity || first.Size() > capacity || first.Size() != int64(len(first.Bytes())) {
			t.Fatal("unbounded accepted payload")
		}
		raw := first.Bytes()
		if !bytes.Equal(raw, next.Bytes()) || first.MIME() != next.MIME() {
			t.Fatal("non-deterministic result")
		}
		w, h := first.Dimensions()
		switch first.MIME() {
		case "text/plain":
			if !utf8.Valid(raw) {
				t.Fatal("invalid UTF-8 released")
			}
		case "image/png", "image/jpeg", "image/gif", "image/webp":
			if w < 1 || h < 1 || w > 32 || h > 32 || w*h > 64 {
				t.Fatal("image dimensions exceed policy")
			}
		default:
			t.Fatal("unapproved MIME")
		}
		if len(raw) > 0 {
			raw[0] ^= 0xff
		}
		reRead, err := io.ReadAll(first.Reader())
		if err != nil || !bytes.Equal(reRead, next.Bytes()) {
			t.Fatal("verified payload was mutable")
		}
	})
}

func TestMediaPolicyChecksContentAndPixelProduct(t *testing.T) {
	onlyPNG := boundary.Policy{MaxBytes: 4096, MaxPixels: 20, MaxWidth: 10, MaxHeight: 10, AllowedMIME: []string{"image/png"}}
	if _, err := boundary.InspectAndSanitize(bytes.NewReader([]byte("plain text")), onlyPNG); !errors.Is(err, boundary.ErrUnsupportedMedia) {
		t.Fatal("a PNG declaration permitted plain text", err)
	}
	if _, err := boundary.InspectAndSanitize(bytes.NewReader(pngFixture(t, 5, 5)), onlyPNG); err == nil {
		t.Fatal("individual dimensions fit, but their product exceeds policy")
	}
	if _, err := boundary.InspectAndSanitize(bytes.NewReader(pngFixture(t, 5, 4)), onlyPNG); err != nil {
		t.Fatal("legal image at the pixel limit rejected", err)
	}
}

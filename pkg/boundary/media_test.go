package boundary

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"errors"
	"image"
	"image/png"
	"io"
	"strings"
	"testing"
)

func TestMediaOwnsBytesAndBoundsDimensions(t *testing.T) {
	var file bytes.Buffer
	if err := png.Encode(&file, image.NewRGBA(image.Rect(0, 0, 7, 5))); err != nil {
		t.Fatal(err)
	}
	policy := Policy{MaxBytes: int64(file.Len()), MaxPixels: 35, AllowedMIME: []string{"image/png"}}
	p, err := InspectAndSanitize(bytes.NewReader(file.Bytes()), policy)
	if err != nil {
		t.Fatal(err)
	}
	if w, h := p.Dimensions(); w != 7 || h != 5 || p.MIME() != "image/png" {
		t.Fatal("incorrect media header")
	}
	expected := bytes.Clone(file.Bytes())
	retry := func(limits Policy, want error) {
		t.Helper()
		_, err := InspectAndSanitize(bytes.NewReader(file.Bytes()), limits)
		if !errors.Is(err, want) {
			t.Fatalf("got %v want %v", err, want)
		}
	}
	policy.MaxPixels--
	retry(policy, ErrTooLarge)
	policy.MaxPixels++
	policy.MaxBytes--
	retry(policy, ErrTooLarge)
	p.Bytes()[0] = 0
	file.Bytes()[0] = 0
	actual, err := io.ReadAll(p.Reader())
	if err != nil || !bytes.Equal(expected, actual) {
		t.Fatal("verified bytes were modified")
	}
	_, err = InspectAndSanitize(bytes.NewReader(expected[:8]), Policy{MaxBytes: 8, MaxPixels: 35, AllowedMIME: []string{"image/png"}})
	if !errors.Is(err, ErrInvalidPayload) {
		t.Fatal("signature-only image accepted", err)
	}
}

func TestTextNormalizationIsSizeBounded(t *testing.T) {
	for _, tc := range []struct {
		in, want string
		limit    int64
		err      error
	}{
		{"\ufeffe\u0301", "é", 6, nil},
		{"\u0344", "", 2, ErrTooLarge},
		{"a\xff", "", 2, ErrInvalidPayload},
	} {
		p, err := InspectAndSanitize(strings.NewReader(tc.in), Policy{MaxBytes: tc.limit, AllowedMIME: []string{"text/plain"}})
		if !errors.Is(err, tc.err) || string(p.Bytes()) != tc.want {
			t.Fatalf("got %q, %v", p.Bytes(), err)
		}
	}
	r := strings.NewReader(strings.Repeat("x", 1000))
	_, err := InspectAndSanitize(r, Policy{MaxBytes: 10, AllowedMIME: []string{"text/plain"}})
	if !errors.Is(err, ErrTooLarge) || r.Len() != 989 {
		t.Fatal("read past the sentinel byte", r.Len(), err)
	}
}

func TestImageGateRejectsBeforeReadingFileBody(t *testing.T) {
	const size = 1 << 20
	policy := Policy{MaxBytes: size, MaxPixels: 16, AllowedMIME: []string{"image/png", "image/jpeg", "image/gif", "image/webp"}}
	text := strings.NewReader(strings.Repeat("x", size))
	if _, err := InspectAndSanitize(text, policy); !errors.Is(err, ErrUnsupportedMedia) || size-text.Len() > 512 {
		t.Fatalf("wrong type consumed %d bytes: %v", size-text.Len(), err)
	}
	var file bytes.Buffer
	if err := png.Encode(&file, image.NewRGBA(image.Rect(0, 0, 8, 8))); err != nil {
		t.Fatal(err)
	}
	wire := make([]byte, size)
	copy(wire, file.Bytes())
	r := bytes.NewReader(wire)
	if _, err := InspectAndSanitize(r, policy); !errors.Is(err, ErrTooLarge) || size-r.Len() > 512 {
		t.Fatalf("large image dimensions consumed %d bytes: %v", size-r.Len(), err)
	}
	policy.MaxPixels = 64
	policy.MaxBytes = 513
	r = bytes.NewReader(wire)
	header, stream, err := InspectImageStream(r, policy)
	if err != nil || header.MIME() != "image/png" || r.Len() < size-512 {
		t.Fatal("image stream buffered full body", err)
	}
	if n, err := io.Copy(io.Discard, stream); n != 513 || !errors.Is(err, ErrTooLarge) || r.Len() != size-514 {
		t.Fatal(n, err, r.Len())
	}
}

func TestMediaContainerSubtypes(t *testing.T) {
	box := func(kind string, body []byte) []byte {
		b := make([]byte, 8+len(body))
		binary.BigEndian.PutUint32(b, uint32(len(b)))
		copy(b[4:], kind)
		copy(b[8:], body)
		return b
	}
	ispe := make([]byte, 12)
	binary.BigEndian.PutUint32(ispe[4:], 8)
	binary.BigEndian.PutUint32(ispe[8:], 7)
	properties := box("meta", append(make([]byte, 4), box("iprp", box("ipco", box("ispe", ispe)))...))
	avif := append(box("ftyp", []byte("avif\x00\x00\x00\x00avif")), properties...)
	opus := append([]byte("OggS\x00"), make([]byte, 22)...)
	opus[26] = 1
	opus = append(append(opus, 8), []byte("OpusHead")...)
	ebml := []byte{0x1a, 0x45, 0xdf, 0xa3, 0x87, 0x42, 0x82, 0x84, 'w', 'e', 'b', 'm', 0x18, 0x53, 0x80, 0x67, 0xff, 0x16, 0x54, 0xae, 0x6b, 0x85, 0xae, 0x83, 0x83, 0x81, 2}
	mp4 := box("ftyp", []byte("isom\x00\x00\x00\x00mp42"))
	hdlr := append(make([]byte, 8), []byte("soun")...)
	mp4 = append(mp4, box("moov", box("trak", box("mdia", box("hdlr", hdlr))))...)
	archive := func(contentTypes string) []byte {
		var b bytes.Buffer
		z := zip.NewWriter(&b)
		for _, part := range []struct{ name, body string }{{"xl/workbook.xml", "<workbook/>"}, {"[Content_Types].xml", contentTypes}} {
			w, err := z.Create(part.name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = io.WriteString(w, part.body); err != nil {
				t.Fatal(err)
			}
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		return b.Bytes()
	}
	const manifest = `<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/></Types>`
	for _, tc := range []struct {
		b      []byte
		mime   string
		pixels int64
		err    error
	}{
		{avif, "image/avif", 56, nil}, {avif, "image/avif", 55, ErrTooLarge},
		{avif[:20], "image/avif", 56, ErrInvalidPayload},
		{mp4, "audio/mp4", 0, nil}, {mp4, "video/mp4", 0, ErrUnsupportedMedia},
		{opus, "audio/ogg", 0, nil}, {ebml, "audio/webm", 0, nil},
		{archive(manifest), spreadsheetMIME, 0, nil},
		{archive("<Types/>"), spreadsheetMIME, 0, ErrUnsupportedMedia},
		{archive(manifest), "application/zip", 0, nil},
		{[]byte("PK\x03\x04"), "application/zip", 0, ErrUnsupportedMedia},
		{[]byte("city,area\nParis,105\n"), "text/csv", 0, nil},
	} {
		p, err := InspectAndSanitize(bytes.NewReader(tc.b), Policy{MaxBytes: 2048, MaxPixels: tc.pixels, AllowedMIME: []string{tc.mime}})
		if !errors.Is(err, tc.err) || err == nil && p.MIME() != tc.mime {
			t.Errorf("%s: got %q %v, expected %v", tc.mime, p.MIME(), err, tc.err)
		}
	}
}

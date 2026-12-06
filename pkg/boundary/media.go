package boundary

import (
	"bufio"
	"bytes"
	"errors"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	_ "golang.org/x/image/webp"
	"golang.org/x/text/unicode/norm"
)

var (
	ErrTooLarge         = errors.New("payload exceeds configured limit")
	ErrInvalidPayload   = errors.New("invalid payload")
	ErrUnsupportedMedia = errors.New("unsupported media type")
)

// Policy selects permitted content types and bounds both the bytes on the
// wire and the normalized result. Images require a positive pixel budget.
// Optional edge limits apply in addition to the pixel budget.
type Policy struct {
	MaxBytes    int64
	MaxPixels   int64
	MaxWidth    int
	MaxHeight   int
	AllowedMIME []string
}

// VerifiedPayload owns the inspected bytes. Its zero value has no media type.
// An immutable string also keeps a Reader's optional WriteTo method from
// exposing writable backing storage.
type VerifiedPayload struct {
	content string
	mime    string
	width   int
	height  int
}

type VerifiedMedia = VerifiedPayload

func (p VerifiedPayload) MIME() string           { return p.mime }
func (p VerifiedPayload) Size() int64            { return int64(len(p.content)) }
func (p VerifiedPayload) Dimensions() (int, int) { return p.width, p.height }
func (p VerifiedPayload) Reader() io.Reader      { return strings.NewReader(p.content) }
func (p VerifiedPayload) Bytes() []byte          { return []byte(p.content) }

func (p Policy) dimensions(width, height int64) error {
	if p.MaxPixels <= 0 || width <= 0 || height <= 0 {
		return ErrInvalidPayload
	}
	if width > p.MaxPixels/height || width > math.MaxInt || height > math.MaxInt ||
		p.MaxWidth > 0 && width > int64(p.MaxWidth) || p.MaxHeight > 0 && height > int64(p.MaxHeight) {
		return ErrTooLarge
	}
	return nil
}

// limitReader preserves an oversize error for streaming consumers. A normal
// EOF certifies that no bytes were silently truncated.
type limitReader struct {
	source    io.Reader
	remaining int64
}

func (r *limitReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.remaining == 0 {
		var extra [1]byte
		n, err := r.source.Read(extra[:])
		if n > 0 {
			return 0, ErrTooLarge
		}
		return 0, err
	}
	n, err := r.source.Read(p[:min(int64(len(p)), r.remaining)])
	r.remaining -= int64(n)
	return n, err
}

func sniffReader(r io.Reader, limits Policy) (*bufio.Reader, string, error) {
	if r == nil || limits.MaxBytes <= 0 || limits.MaxBytes >= math.MaxInt || limits.MaxWidth < 0 || limits.MaxHeight < 0 || limits.MaxPixels < 0 || len(limits.AllowedMIME) == 0 {
		return nil, "", ErrInvalidPayload
	}
	br := bufio.NewReaderSize(&limitReader{source: r, remaining: limits.MaxBytes}, 512)
	head, err := br.Peek(512)
	if err != nil && err != io.EOF {
		return nil, "", err
	}
	if len(head) == 0 {
		return nil, "", ErrInvalidPayload
	}
	mime := sniffPrefix(head)
	if !permitsPrefix(mime, limits.AllowedMIME) {
		return nil, "", ErrUnsupportedMedia
	}
	return br, mime, nil
}

func raster(mime string) bool {
	switch mime {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
		return true
	}
	return false
}

// ImageHeader contains the verified dimensions of a bounded raster stream.
type ImageHeader struct {
	mime          string
	width, height int
}

func (h ImageHeader) MIME() string           { return h.mime }
func (h ImageHeader) Dimensions() (int, int) { return h.width, h.height }

// InspectImageStream verifies the content type and dimensions before exposing
// bytes to a streaming consumer. Reading to EOF verifies the wire byte limit.
func InspectImageStream(r io.Reader, limits Policy) (ImageHeader, io.Reader, error) {
	br, mime, err := sniffReader(r, limits)
	if err != nil {
		return ImageHeader{}, nil, err
	}
	return inspectRaster(br, mime, limits)
}

func inspectRaster(br *bufio.Reader, mime string, limits Policy) (ImageHeader, io.Reader, error) {
	if !raster(mime) || !slices.Contains(limits.AllowedMIME, mime) {
		return ImageHeader{}, nil, ErrUnsupportedMedia
	}
	var prefix bytes.Buffer
	config, kind, err := image.DecodeConfig(io.TeeReader(br, &prefix))
	if errors.Is(err, ErrTooLarge) {
		return ImageHeader{}, nil, err
	}
	if err != nil || "image/"+kind != mime {
		return ImageHeader{}, nil, ErrInvalidPayload
	}
	if err = limits.dimensions(int64(config.Width), int64(config.Height)); err != nil {
		return ImageHeader{}, nil, err
	}
	return ImageHeader{mime, config.Width, config.Height}, io.MultiReader(&prefix, br), nil
}

// InspectAndSanitize accepts no client metadata. It consumes at most one
// byte beyond MaxBytes to distinguish an exact fit from a truncated prefix.
func InspectAndSanitize(r io.Reader, limits Policy) (VerifiedPayload, error) {
	var empty VerifiedPayload
	br, detected, err := sniffReader(r, limits)
	if err != nil {
		return empty, err
	}
	var p VerifiedPayload
	var stream io.Reader = br
	if raster(detected) {
		header, verified, err := inspectRaster(br, detected, limits)
		if err != nil {
			return empty, err
		}
		p.mime, p.width, p.height = header.mime, header.width, header.height
		stream = verified
	}
	data, err := io.ReadAll(stream)
	if err != nil {
		return empty, err
	}
	if p.mime != "" {
		p.content = string(data)
		return p, nil
	}
	mime := sniffContainer(data, detected, limits.AllowedMIME)
	if mime == "" || !slices.Contains(limits.AllowedMIME, mime) {
		return empty, ErrUnsupportedMedia
	}
	p.mime = mime
	switch {
	case mime == "image/avif":
		p.width, p.height, err = avifDimensions(data, limits)
	case strings.HasPrefix(mime, "text/"):
		if !utf8.Valid(data) || bytes.IndexByte(data, 0) >= 0 {
			return empty, ErrInvalidPayload
		}
		data = bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf})
		data, err = io.ReadAll(io.LimitReader(norm.NFC.Reader(bytes.NewReader(data)), limits.MaxBytes+1))
		if int64(len(data)) > limits.MaxBytes {
			return empty, ErrTooLarge
		}
	}
	if err != nil {
		return empty, err
	}
	p.content = string(data)
	return p, nil
}

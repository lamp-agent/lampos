package mediagen

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// Mock is the explicit offline provider. A submitted video can be collected
// by any replica on the first poll. SVG selects a small vector image fixture.
type Mock struct{ SVG bool }

//go:embed testdata/mock.mp4
var mockVideo []byte

func mockAsset(mime string, content []byte) Asset {
	return Asset{MIMEType: mime, Body: io.NopCloser(bytes.NewReader(content))}
}

func (m Mock) GenerateImage(ctx context.Context, q Request) (Asset, error) {
	return m.image(ctx, q, "image")
}

func (m Mock) EditImage(ctx context.Context, q Request) (Asset, error) {
	return m.image(ctx, q, "image_edit")
}

func (m Mock) image(ctx context.Context, q Request, kind string) (asset Asset, err error) {
	ctx, span := startMedia(ctx, "loopback", "media-mock", kind, q.Prompt)
	defer func() { telemetry.End(span, err) }()
	if err := validateRequest(q, kind); err != nil {
		return Asset{}, err
	}
	hash := sha256.New()
	io.WriteString(hash, q.Prompt)
	for _, ref := range q.References {
		if err := ctx.Err(); err != nil {
			return Asset{}, err
		}
		hashed := sha256.New()
		n, err := io.Copy(hashed, io.LimitReader(ref.Body, maxReference+1))
		if err != nil {
			return Asset{}, err
		}
		if n == 0 || n > maxReference {
			return Asset{}, api.ErrInvalid
		}
		hash.Write(hashed.Sum(nil))
	}
	if err := ctx.Err(); err != nil {
		return Asset{}, err
	}
	sum := hash.Sum(nil)
	if m.SVG {
		svg := fmt.Sprintf(`<svg xmlns="http://www.w3.org/2000/svg" width="32" height="24"><rect width="32" height="24" fill="#%x"/></svg>`, sum[:3])
		return mockAsset("image/svg+xml", []byte(svg)), nil
	}
	img := image.NewPaletted(image.Rect(0, 0, 32, 24), color.Palette{color.RGBA{sum[0], sum[1], sum[2], 255}})
	var b bytes.Buffer
	if err := png.Encode(&b, img); err != nil {
		return Asset{}, err
	}
	return mockAsset("image/png", b.Bytes()), nil
}

func (Mock) GenerateAudioClip(ctx context.Context, q Request) (asset Asset, err error) {
	ctx, span := startMedia(ctx, "loopback", "media-mock", "audio", q.Prompt)
	defer func() { telemetry.End(span, err) }()
	if err := validateRequest(q, "audio"); err != nil {
		return Asset{}, err
	}
	if err := ctx.Err(); err != nil {
		return Asset{}, err
	}
	// Mono PCM16, 8 kHz, one tenth of a second.
	const rate, samples = 8000, 800
	b := make([]byte, 44+2*samples)
	copy(b, "RIFF")
	binary.LittleEndian.PutUint32(b[4:], uint32(len(b)-8))
	copy(b[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(b[16:], 16)
	binary.LittleEndian.PutUint16(b[20:], 1)
	binary.LittleEndian.PutUint16(b[22:], 1)
	binary.LittleEndian.PutUint32(b[24:], rate)
	binary.LittleEndian.PutUint32(b[28:], 2*rate)
	binary.LittleEndian.PutUint16(b[32:], 2)
	binary.LittleEndian.PutUint16(b[34:], 16)
	copy(b[36:], "data")
	binary.LittleEndian.PutUint32(b[40:], 2*samples)
	sum := sha256.Sum256([]byte(q.Prompt))
	halfPeriod := 8 + int(sum[0])%12
	for i := 0; i < samples; i++ {
		amplitude := int16(1200)
		if (i/halfPeriod)%2 != 0 {
			amplitude = -amplitude
		}
		binary.LittleEndian.PutUint16(b[44+2*i:], uint16(amplitude))
	}
	return mockAsset("audio/wav", b), nil
}

func (Mock) SubmitVideoJob(ctx context.Context, q Request) (job string, err error) {
	ctx, span := startMedia(ctx, "loopback", "media-mock", "video", q.Prompt)
	defer func() { telemetry.End(span, err) }()
	if err := validateRequest(q, "video"); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	id := sha256.Sum256([]byte(q.OperationID))
	return "mock-" + hex.EncodeToString(id[:]), nil
}

func (Mock) GetVideoJobStatus(ctx context.Context, id string) (status VideoStatus, err error) {
	ctx, span := startMedia(ctx, "loopback", "media-mock", "video_poll", "")
	defer func() { telemetry.End(span, err) }()
	if err := ctx.Err(); err != nil {
		return VideoStatus{}, err
	}
	digest, ok := strings.CutPrefix(id, "mock-")
	if !ok || len(digest) != 2*sha256.Size || strings.ToLower(digest) != digest {
		return VideoStatus{}, api.ErrInvalid
	}
	if _, err := hex.DecodeString(digest); err != nil {
		return VideoStatus{}, api.ErrInvalid
	}
	asset := mockAsset("video/mp4", mockVideo)
	return VideoStatus{State: Succeeded, Asset: &asset}, nil
}

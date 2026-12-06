package mediagen

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"image/png"
	"io"
	"strings"
	"testing"
)

func TestOfflineGeneratedAssets(t *testing.T) {
	ctx := t.Context()
	q := Request{Prompt: "private fixture prompt", OperationID: "fixture-1"}
	mock := Mock{}
	read := func(asset Asset, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		defer asset.Body.Close()
		b, err := io.ReadAll(asset.Body)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	original := read(mock.GenerateImage(ctx, q))
	if decoded, err := png.Decode(bytes.NewReader(original)); err != nil || decoded.Bounds().Dx() != 32 {
		t.Fatal("invalid PNG", err)
	}
	edit := q
	edit.References = []Reference{{Name: "original.png", MIMEType: "image/png", Body: bytes.NewReader(original)}}
	changed := read(mock.EditImage(ctx, edit))
	if _, err := png.Decode(bytes.NewReader(changed)); err != nil || bytes.Equal(original, changed) {
		t.Fatal("expected a distinct, decodable edited image", err)
	}
	vector := read((Mock{SVG: true}).GenerateImage(ctx, q))
	var svg struct{ XMLName xml.Name }
	if err := xml.Unmarshal(vector, &svg); err != nil || svg.XMLName.Local != "svg" || bytes.Contains(vector, []byte(q.Prompt)) {
		t.Fatal("invalid vector fixture", err)
	}
	audio := read(mock.GenerateAudioClip(ctx, q))
	if len(audio) < 46 || string(audio[:4]) != "RIFF" || string(audio[8:12]) != "WAVE" || int(binary.LittleEndian.Uint32(audio[40:44]))+44 != len(audio) {
		t.Fatal("invalid PCM WAV")
	}
	id, err := mock.SubmitVideoJob(ctx, q)
	if err != nil || strings.Contains(id, q.Prompt) {
		t.Fatal("invalid video handle", err)
	}
	if again, err := (Mock{}).SubmitVideoJob(ctx, q); err != nil || again != id {
		t.Fatal("submission did not replay on another instance", err)
	}
	status, err := (Mock{}).GetVideoJobStatus(ctx, id)
	if err != nil || status.State != Succeeded || status.Asset == nil || status.Asset.MIMEType != "video/mp4" {
		t.Fatal("could not collect video from a fresh instance", err)
	}
	video := read(*status.Asset, nil)
	boxes := map[string]bool{}
	for len(video) > 0 {
		if len(video) < 8 {
			t.Fatal("truncated MP4 box")
		}
		size := int(binary.BigEndian.Uint32(video))
		if size < 8 || size > len(video) {
			t.Fatal("invalid MP4 box size")
		}
		boxes[string(video[4:8])] = true
		video = video[size:]
	}
	if !boxes["ftyp"] || !boxes["moov"] || !boxes["mdat"] {
		t.Fatal("incomplete video fixture")
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := mock.GetVideoJobStatus(canceled, id); !errors.Is(err, context.Canceled) {
		t.Fatal("ignored cancellation", err)
	}
}

package artifacts

import (
	"bytes"
	"encoding/binary"
	"image"
	"image/png"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestMediaMeasurementsBoundToStoredBytes(t *testing.T) {
	var img bytes.Buffer
	if err := png.Encode(&img, image.NewRGBA(image.Rect(0, 0, 3, 2))); err != nil {
		t.Fatal(err)
	}
	wav := make([]byte, 44+1600)
	copy(wav, "RIFF")
	binary.LittleEndian.PutUint32(wav[4:], uint32(len(wav)-8))
	copy(wav[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(wav[16:], 16)
	binary.LittleEndian.PutUint16(wav[20:], 1)
	binary.LittleEndian.PutUint16(wav[22:], 1)
	binary.LittleEndian.PutUint32(wav[24:], 8000)
	binary.LittleEndian.PutUint32(wav[28:], 16000)
	binary.LittleEndian.PutUint16(wav[32:], 2)
	binary.LittleEndian.PutUint16(wav[34:], 16)
	copy(wav[36:], "data")
	binary.LittleEndian.PutUint32(wav[40:], 1600)
	box := func(kind string, data []byte) []byte {
		b := make([]byte, len(data)+8)
		binary.BigEndian.PutUint32(b, uint32(len(b)))
		copy(b[4:8], kind)
		copy(b[8:], data)
		return b
	}
	mvhd := make([]byte, 100)
	binary.BigEndian.PutUint32(mvhd[12:], 1000)
	binary.BigEndian.PutUint32(mvhd[16:], 1500)
	tkhd := make([]byte, 84)
	binary.BigEndian.PutUint32(tkhd[76:], 320<<16)
	binary.BigEndian.PutUint32(tkhd[80:], 240<<16)
	mov := append(box("ftyp", []byte("isom0000")), box("mdat", make([]byte, 600<<10))...)
	mov = append(mov, box("moov", append(box("mvhd", mvhd), box("trak", box("tkhd", tkhd))...))...)
	webp := make([]byte, 30)
	copy(webp, "RIFF")
	binary.LittleEndian.PutUint32(webp[4:], 22)
	copy(webp[8:], "WEBPVP8X")
	binary.LittleEndian.PutUint32(webp[16:], 10)
	webp[24] = 3
	webp[27] = 1
	for _, v := range []struct {
		mime string
		data []byte
		info MediaInfo
	}{{"image/png", img.Bytes(), MediaInfo{Width: 3, Height: 2}}, {"audio/wav", wav, MediaInfo{DurationMS: 100}}, {"video/mp4", mov, MediaInfo{Width: 320, Height: 240, DurationMS: 1500}}, {"image/webp", webp, MediaInfo{Width: 4, Height: 2}}, {"image/gif", img.Bytes(), MediaInfo{}}, {"video/mp4", mov[:5], MediaInfo{}}} {
		repo := NewMemory()
		owner := api.Scope{TenantID: "a", UserID: "b"}
		ref, err := repo.Put(t.Context(), owner, "session", v.mime, v.data)
		if err != nil || ref.MediaInfo != v.info {
			t.Fatal(v.mime, ref.MediaInfo, err)
		}
		streamed, e := repo.PutReader(t.Context(), owner, "session", v.mime, bytes.NewReader(v.data), int64(len(v.data)))
		if e != nil || streamed != ref {
			t.Fatal("stream and byte publication disagree", streamed, ref, e)
		}
		meta, err := repo.Inspect(t.Context(), owner, "session", ref.ID)
		if err != nil || meta.MediaInfo != v.info {
			t.Fatal(meta, err)
		}
	}
}

func FuzzInspectMediaBounded(f *testing.F) {
	f.Add([]byte("RIFF\x0a\x00\x00\x00WEBP"))
	f.Add([]byte("\x00\x00\x00\x01moov\xff\xff\xff\xff\xff\xff\xff\xff"))
	f.Fuzz(func(t *testing.T, b []byte) {
		for _, typ := range []string{"image/webp", "audio/wav", "video/mp4", "image/png"} {
			m := InspectMedia(typ, bytes.NewReader(b), int64(len(b)))
			if m.Width < 0 || m.Height < 0 || m.DurationMS < 0 {
				t.Fatal(m)
			}
		}
	})
}

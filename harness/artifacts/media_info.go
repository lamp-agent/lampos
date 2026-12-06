package artifacts

import (
	"bytes"
	"encoding/binary"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"math"
)

// MediaInfo is optional presentation metadata recovered from the immutable
// object's headers. Zero denotes an unavailable measurement.
type MediaInfo struct {
	Width      int   `json:"width,omitempty"`
	Height     int   `json:"height,omitempty"`
	DurationMS int64 `json:"duration_ms,omitempty"`
}

func dimensions(w, h int) MediaInfo {
	if w <= 0 || h <= 0 || w > 1<<24 || h > 1<<24 {
		return MediaInfo{}
	}
	return MediaInfo{Width: w, Height: h}
}

// InspectMedia reads bounded headers and never decompresses pixels, samples,
// or movie frames. ReaderAt allows a movie index after a large mdat box.
func InspectMedia(mime string, r io.ReaderAt, size int64) MediaInfo {
	if size < 1 || r == nil {
		return MediaInfo{}
	}
	switch mime {
	case "image/png", "image/jpeg", "image/gif":
		v, kind, e := image.DecodeConfig(io.NewSectionReader(r, 0, min(size, 1<<20)))
		if e == nil && mime == "image/"+kind {
			return dimensions(v.Width, v.Height)
		}
	case "image/webp", "audio/wav", "audio/x-wav":
		return riffInfo(mime, r, size)
	case "video/mp4", "video/quicktime", "audio/mp4":
		return movieInfo(r, size)
	}
	return MediaInfo{}
}

func riffInfo(mime string, r io.ReaderAt, size int64) MediaInfo {
	var header [12]byte
	if _, e := r.ReadAt(header[:], 0); e != nil || string(header[:4]) != "RIFF" {
		return MediaInfo{}
	}
	end := int64(binary.LittleEndian.Uint32(header[4:])) + 8
	webp := mime == "image/webp"
	if end > size || webp && string(header[8:]) != "WEBP" || !webp && string(header[8:]) != "WAVE" {
		return MediaInfo{}
	}
	var byteRate int64
	for off, n := int64(12), 0; n < 512 && end-off >= 8; n++ {
		if _, e := r.ReadAt(header[:8], off); e != nil {
			break
		}
		chunk := string(header[:4])
		length := int64(binary.LittleEndian.Uint32(header[4:]))
		off += 8
		if length > end-off {
			break
		}
		var buf [16]byte
		if _, e := r.ReadAt(buf[:min(length, 16)], off); e != nil {
			break
		}
		if webp {
			switch chunk {
			case "VP8X":
				if length == 10 {
					return dimensions(1+u24(buf[4:7]), 1+u24(buf[7:10]))
				}
			case "VP8L":
				if length >= 5 && buf[0] == 0x2f {
					bits := binary.LittleEndian.Uint32(buf[1:])
					if bits>>29 == 0 {
						return dimensions(int(bits&0x3fff)+1, int((bits>>14)&0x3fff)+1)
					}
				}
			case "VP8 ":
				if length >= 10 && buf[0]&1 == 0 && bytes.Equal(buf[3:6], []byte{0x9d, 0x01, 0x2a}) {
					return dimensions(int(binary.LittleEndian.Uint16(buf[6:])&0x3fff), int(binary.LittleEndian.Uint16(buf[8:])&0x3fff))
				}
			}
		} else {
			switch chunk {
			case "fmt ":
				if length >= 16 {
					typ := binary.LittleEndian.Uint16(buf[:])
					rate := int64(binary.LittleEndian.Uint32(buf[4:]))
					align := int64(binary.LittleEndian.Uint16(buf[12:]))
					bytesPerSec := int64(binary.LittleEndian.Uint32(buf[8:]))
					if (typ == 1 || typ == 3) && rate*align == bytesPerSec {
						byteRate = bytesPerSec
					}
				}
			case "data":
				if byteRate > 0 {
					return MediaInfo{DurationMS: length * 1000 / byteRate}
				}
			}
		}
		off += length + length%2
	}
	return MediaInfo{}
}
func u24(b []byte) int { return int(b[0]) | int(b[1])<<8 | int(b[2])<<16 }

type movieHeader struct {
	kind      string
	body, end int64
}

func movieBox(r io.ReaderAt, off, end int64) (movieHeader, bool) {
	var head [16]byte
	if end-off < 8 {
		return movieHeader{}, false
	}
	if _, e := r.ReadAt(head[:8], off); e != nil {
		return movieHeader{}, false
	}
	n := uint64(binary.BigEndian.Uint32(head[:4]))
	body := off + 8
	switch n {
	case 0:
		n = uint64(end - off)
	case 1:
		if end-off < 16 {
			return movieHeader{}, false
		}
		if _, e := r.ReadAt(head[8:], body); e != nil {
			return movieHeader{}, false
		}
		n = binary.BigEndian.Uint64(head[8:])
		body += 8
	}
	if n < uint64(body-off) || n > uint64(end-off) {
		return movieHeader{}, false
	}
	return movieHeader{string(head[4:8]), body, off + int64(n)}, true
}

func movieInfo(r io.ReaderAt, size int64) MediaInfo {
	var out MediaInfo
	left := 1024
	var scan func(parent string, off, end int64)
	scan = func(parent string, off, end int64) {
		for off < end && left > 0 {
			box, ok := movieBox(r, off, end)
			if !ok {
				return
			}
			left--
			off = box.end
			switch {
			case parent == "" && box.kind == "moov", parent == "moov" && box.kind == "trak":
				scan(box.kind, box.body, box.end)
			case parent == "moov" && box.kind == "mvhd", parent == "trak" && box.kind == "tkhd":
				var h [96]byte
				b := h[:min(int64(len(h)), box.end-box.body)]
				if len(b) < 20 {
					continue
				}
				if _, e := r.ReadAt(b, box.body); e != nil {
					continue
				}
				if b[0] > 1 {
					continue
				}
				if box.kind == "mvhd" {
					var ticks, scale uint64
					if b[0] == 0 {
						scale = uint64(binary.BigEndian.Uint32(b[12:]))
						ticks = uint64(binary.BigEndian.Uint32(b[16:]))
						if ticks == math.MaxUint32 {
							continue
						}
					} else {
						if len(b) < 32 {
							continue
						}
						scale = uint64(binary.BigEndian.Uint32(b[20:]))
						ticks = binary.BigEndian.Uint64(b[24:])
					}
					if scale > 0 && ticks <= math.MaxInt64/1000 {
						out.DurationMS = int64(ticks * 1000 / scale)
					}
				} else {
					start := 76
					if b[0] == 1 {
						start = 88
					}
					if len(b) >= start+8 {
						d := dimensions(int(binary.BigEndian.Uint16(b[start:])), int(binary.BigEndian.Uint16(b[start+4:])))
						if int64(d.Width)*int64(d.Height) > int64(out.Width)*int64(out.Height) {
							out.Width, out.Height = d.Width, d.Height
						}
					}
				}
			}
		}
	}
	scan("", 0, size)
	return out
}

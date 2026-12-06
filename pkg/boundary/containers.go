package boundary

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"encoding/csv"
	"encoding/xml"
	"io"
	"net/http"
	"slices"
	"strings"
)

// isoFamily represents the shared ISO media container until a brand or
// handler can identify its precise content type.
const isoFamily = "iso-bmff"

func sniffPrefix(head []byte) string {
	mime, _, _ := strings.Cut(http.DetectContentType(head), ";")
	switch {
	case len(head) >= 16 && string(head[4:8]) == "ftyp":
		return isoFamily
	case bytes.HasPrefix(head, []byte("PK\x05\x06")):
		return "application/zip"
	case len(head) >= 12 && string(head[:4]) == "RIFF" && string(head[8:12]) == "WAVE":
		return "audio/wav"
	case bytes.HasPrefix(head, []byte("OggS\x00")):
		return "application/ogg"
	case bytes.HasPrefix(head, []byte("ADIF")) || len(head) > 1 && head[0] == 0xff && head[1]&0xf6 == 0xf0:
		return "audio/aac"
	case bytes.HasPrefix(head, []byte("ID3")) || len(head) > 1 && head[0] == 0xff && head[1]&0xe0 == 0xe0 && head[1]&6 != 0:
		return "audio/mpeg"
	case bytes.HasPrefix(head, []byte("fLaC")):
		return "audio/flac"
	}
	return mime
}

// Accept provisional container families only when at least one permitted
// subtype remains possible. Complete artifact validation follows the peek.
func permitsPrefix(family string, allowed []string) bool {
	for _, mime := range allowed {
		if family == mime {
			return true
		}
		switch family {
		case isoFamily:
			if mime == "image/avif" || mime == "video/mp4" || mime == "audio/mp4" || mime == "video/quicktime" {
				return true
			}
		case "application/zip":
			if mime == spreadsheetMIME {
				return true
			}
		case "application/ogg":
			if mime == "audio/ogg" || mime == "video/ogg" {
				return true
			}
		case "video/webm":
			if mime == "audio/webm" {
				return true
			}
		case "text/plain":
			if mime == "text/csv" {
				return true
			}
		}
	}
	return false
}

// Derive container subtypes from metadata before releasing the result.
func sniffContainer(data []byte, mime string, allowed []string) string {
	switch {
	case mime == isoFamily:
		return isoMIME(data)
	case mime == "application/zip":
		z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return ""
		}
		if slices.Contains(allowed, spreadsheetMIME) && isSpreadsheet(z) {
			return spreadsheetMIME
		}
		return "application/zip"
	case mime == "text/plain" && slices.Contains(allowed, "text/csv"):
		// A one-column file is a valid CSV. Select this more specific text
		// representation only when requested and its grammar is satisfied.
		reader := csv.NewReader(bytes.NewReader(data))
		reader.ReuseRecord = true
		for count := 0; ; count++ {
			_, err := reader.Read()
			if err == io.EOF && count > 0 {
				return "text/csv"
			}
			if err != nil {
				break
			}
		}
	case mime == "application/ogg" && len(data) >= 27:
		head := data[:min(512, len(data))]
		start := 27 + int(head[26])
		if start < len(head) {
			packet := head[start:]
			if bytes.HasPrefix(packet, []byte("\x80theora")) {
				return "video/ogg"
			}
			if bytes.HasPrefix(packet, []byte("OpusHead")) || bytes.HasPrefix(packet, []byte("\x01vorbis")) ||
				bytes.HasPrefix(packet, []byte("\x7fFLAC")) || bytes.HasPrefix(packet, []byte("Speex   ")) {
				return "audio/ogg"
			}
		}
	case mime == "video/webm":
		return webmMIME(data)
	}
	return mime
}

const spreadsheetMIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

// Inspect only the package manifest. Sheet contents remain compressed.
func isSpreadsheet(z *zip.Reader) bool {
	const maxManifest = 1 << 20
	var manifest *zip.File
	var workbook bool
	for _, f := range z.File {
		switch f.Name {
		case "[Content_Types].xml":
			if manifest != nil || f.UncompressedSize64 > maxManifest {
				return false
			}
			manifest = f
		case "xl/workbook.xml":
			if workbook || f.UncompressedSize64 == 0 {
				return false
			}
			workbook = true
		}
	}
	if !workbook || manifest == nil {
		return false
	}
	file, err := manifest.Open()
	if err != nil {
		return false
	}
	defer file.Close()
	body, err := io.ReadAll(io.LimitReader(file, maxManifest+1))
	if err != nil || len(body) > maxManifest {
		return false
	}
	var types struct {
		XMLName   xml.Name `xml:"http://schemas.openxmlformats.org/package/2006/content-types Types"`
		Overrides []struct {
			Part string `xml:"PartName,attr"`
			Type string `xml:"ContentType,attr"`
		} `xml:"http://schemas.openxmlformats.org/package/2006/content-types Override"`
	}
	if xml.Unmarshal(body, &types) != nil {
		return false
	}
	for _, o := range types.Overrides {
		if o.Part == "/xl/workbook.xml" && o.Type == spreadsheetMIME+".main+xml" {
			return true
		}
	}
	return false
}

// nextBox bounds each ISO BMFF record to its parent. The supplied bytes have
// already passed the wire-size limit.
func nextBox(data []byte) (kind string, body, rest []byte, ok bool) {
	if len(data) < 8 {
		return
	}
	size := uint64(binary.BigEndian.Uint32(data))
	header := uint64(8)
	switch size {
	case 0:
		size = uint64(len(data))
	case 1:
		if len(data) < 16 {
			return
		}
		size, header = binary.BigEndian.Uint64(data[8:]), 16
	}
	if size < header || size > uint64(len(data)) {
		return
	}
	return string(data[4:8]), data[header:size], data[size:], true
}

// Walk only the named container path and cap parsed metadata records.
func visitBoxes(data []byte, path []string, left *int, f func([]byte) bool) bool {
	for len(data) > 0 {
		if *left <= 0 {
			return false
		}
		*left--
		kind, body, rest, ok := nextBox(data)
		if !ok {
			return false
		}
		data = rest
		if kind != path[0] {
			continue
		}
		if len(path) == 1 {
			if !f(body) {
				return false
			}
			continue
		}
		if kind == "meta" { // meta is an ISO full box with version and flags.
			if len(body) < 4 {
				return false
			}
			body = body[4:]
		}
		if !visitBoxes(body, path[1:], left, f) {
			return false
		}
	}
	return true
}

func isoMIME(data []byte) string {
	kind, brands, _, ok := nextBox(data)
	if !ok || kind != "ftyp" || len(brands) < 8 || len(brands)%4 != 0 {
		return ""
	}
	for i := 0; i+4 <= min(504, len(brands)); i += 4 {
		if i != 4 && (string(brands[i:i+4]) == "avif" || string(brands[i:i+4]) == "avis") {
			return "image/avif"
		}
	}
	if string(brands[:4]) == "qt  " {
		return "video/quicktime"
	}
	var audio, video bool
	left := 4096
	if !visitBoxes(data, []string{"moov", "trak", "mdia", "hdlr"}, &left, func(b []byte) bool {
		if len(b) < 12 {
			return false
		}
		audio = audio || string(b[8:12]) == "soun"
		video = video || string(b[8:12]) == "vide"
		return true
	}) {
		return ""
	}
	if video {
		return "video/mp4"
	}
	if audio {
		return "audio/mp4"
	}
	// An initialization segment can declare its media family in the brand.
	if string(brands[:4]) == "M4A " {
		return "audio/mp4"
	}
	for i := 0; i+4 <= min(504, len(brands)); i += 4 {
		if i != 4 && (string(brands[i:i+3]) == "mp4" || string(brands[i:i+3]) == "iso") {
			return "video/mp4"
		}
	}
	return ""
}

// libavif stores spatial extents in item properties. Bound all advertised
// extents, including tiled image and auxiliary item dimensions.
func avifDimensions(data []byte, limits Policy) (int, int, error) {
	var width, height int64
	var err error
	left := 4096
	ok := visitBoxes(data, []string{"meta", "iprp", "ipco", "ispe"}, &left, func(b []byte) bool {
		if len(b) != 12 || binary.BigEndian.Uint32(b) != 0 {
			return false
		}
		w, h := int64(binary.BigEndian.Uint32(b[4:])), int64(binary.BigEndian.Uint32(b[8:]))
		if err = limits.dimensions(w, h); err != nil {
			return false
		}
		if w*h > width*height {
			width, height = w, h
		}
		return true
	})
	if err != nil {
		return 0, 0, err
	}
	if !ok || width == 0 {
		return 0, 0, ErrInvalidPayload
	}
	return int(width), int(height), nil
}

// EBML variable-length IDs retain the size marker. Lengths strip it and
// reserve the all-ones value for unknown-size streaming segments.
func ebmlNumber(data []byte, id bool) (uint64, int, bool) {
	if len(data) == 0 || data[0] == 0 {
		return 0, 0, false
	}
	mask, n := byte(0x80), 1
	for data[0]&mask == 0 {
		mask >>= 1
		n++
	}
	if n > len(data) || id && n > 4 {
		return 0, 0, false
	}
	first := data[0]
	if !id {
		first &^= mask
	}
	v := uint64(first)
	for _, b := range data[1:n] {
		v = v<<8 | uint64(b)
	}
	return v, n, true
}

func webmMIME(data []byte) string {
	const (
		header  = 0x1a45dfa3
		segment = 0x18538067
		tracks  = 0x1654ae6b
		entry   = 0xae
	)
	var webm, audio, video bool
	left := 4096
	var scan func(uint64, []byte) bool
	scan = func(parent uint64, b []byte) bool {
		for len(b) > 0 {
			left--
			id, n, ok := ebmlNumber(b, true)
			if !ok || left < 0 {
				return false
			}
			length, m, ok := ebmlNumber(b[n:], false)
			if !ok {
				return false
			}
			b = b[n+m:]
			if length == (uint64(1)<<(7*m))-1 && (id == segment || id == 0x1f43b675) {
				length = uint64(len(b))
			}
			if length > uint64(len(b)) {
				return false
			}
			body := b[:length]
			b = b[length:]
			switch {
			case parent == 0 && (id == header || id == segment), parent == segment && id == tracks, parent == tracks && id == entry:
				if !scan(id, body) {
					return false
				}
			case parent == header && id == 0x4282:
				webm = string(body) == "webm"
			case parent == entry && id == 0x83:
				if len(body) == 0 || len(body) > 8 {
					return false
				}
				k := bytes.TrimLeft(body, "\x00")
				audio = audio || len(k) == 1 && k[0] == 2
				video = video || len(k) == 1 && k[0] == 1
			}
			if webm && parent == segment && id == tracks && (audio || video) {
				return true
			}
		}
		return true
	}
	if !scan(0, data) || !webm {
		return ""
	}
	if video {
		return "video/webm"
	}
	if audio {
		return "audio/webm"
	}
	return ""
}

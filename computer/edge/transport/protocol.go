// Package transport carries individually authorized workspace RPCs
// over an outbound edge connection. Each request uses its own framed stream.
package transport

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"io/fs"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

type Request = edge.Request
type Response = edge.Response

// Trace metadata belongs to a single multiplexed request, outside its signed
// operation and passport. The device never receives the caller's baggage.
type streamRequest struct {
	Request
	Preview     *edge.PreviewStream `json:"preview_stream,omitempty"`
	TraceParent string              `json:"traceparent,omitempty"`
	TraceState  string              `json:"tracestate,omitempty"`
}

const (
	// JSON base64 encodes file bytes and captured command output.
	requestLimit  = 3 << 20
	responseLimit = 1 << 20
)

// ErrDisconnected permits the router to wait for a new authenticated generation.
// Device rejections and malformed packets must not be retried as disconnects.
var ErrDisconnected = errors.New("edge connection interrupted")

type reply struct {
	Result *Response `json:"result,omitempty"`
	Code   string    `json:"error,omitempty"`
}

func validRequest(r Request) bool {
	return r.Validate() == nil && r.Passport != "" && len(r.Passport) <= 16<<10
}

func readFrame(r io.Reader, dst any, limit uint32) error {
	var h [4]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint32(h[:])
	if n == 0 || n > limit {
		return api.ErrInvalid
	}
	data := make([]byte, n)
	if _, err := io.ReadFull(r, data); err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil || d.Decode(&struct{}{}) != io.EOF {
		return api.ErrInvalid
	}
	return nil
}

func writeFrame(w io.Writer, body any, limit int) error {
	data, err := json.Marshal(body)
	if err != nil || len(data) > limit {
		return api.ErrInvalid
	}
	var h [4]byte
	binary.BigEndian.PutUint32(h[:], uint32(len(data)))
	if _, err := w.Write(h[:]); err != nil {
		return err
	}
	_, err = w.Write(data)
	return err
}

func encodeError(err error) string {
	switch {
	case errors.Is(err, api.ErrInvalid):
		return "invalid"
	case errors.Is(err, api.ErrForbidden):
		return "forbidden"
	case errors.Is(err, api.ErrConflict):
		return "conflict"
	case errors.Is(err, fs.ErrNotExist):
		return "missing"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		// Never transfer OS errors containing absolute paths or device details.
		return "failed"
	}
}

func decodeError(code string) error {
	switch code {
	case "invalid":
		return api.ErrInvalid
	case "forbidden":
		return api.ErrForbidden
	case "conflict":
		return api.ErrConflict
	case "missing":
		return fs.ErrNotExist
	case "timeout":
		return context.DeadlineExceeded
	case "canceled":
		return context.Canceled
	case "failed":
		return errors.New("edge workspace read failed")
	default:
		return api.ErrInvalid
	}
}

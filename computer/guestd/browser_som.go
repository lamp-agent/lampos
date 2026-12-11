package guestd

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"math"

	"github.com/coder/websocket"
	wire "github.com/lamp-agent/lampos/api/hands"
	"golang.org/x/image/font"
	"golang.org/x/image/font/basicfont"
	"golang.org/x/image/math/fixed"
)

func (s *Server) browserObservation(ctx context.Context, page *websocket.Conn, q wire.DesktopRequest, command cdpCommand) (json.RawMessage, error) {
	if q.Action != "snapshot" && !q.AnnotateSoM {
		if q.Action == "screenshot" {
			unlock, err := s.tabs.lockCapture(ctx)
			if err != nil {
				return nil, err
			}
			defer unlock()
			if _, err := browserCall(ctx, page, cdpCommand{ID: 3, Method: "Page.bringToFront", Params: json.RawMessage("{}")}); err != nil {
				return nil, err
			}
		}
		out, err := browserCall(ctx, page, command)
		if err != nil {
			return nil, err
		}
		if q.Action != "screenshot" {
			return out.Result, nil
		}
		encoded, _, err := screenshotData(out.Result)
		if err != nil {
			return nil, err
		}
		return json.Marshal(map[string]string{"mime_type": "image/png", "data": encoded})
	}

	c := &groundingCDP{ctx: ctx, page: page}
	p, err := c.pageGrounding(true)
	if err != nil {
		return nil, err
	}
	if q.Action == "snapshot" {
		snapshot, refs := p.snapshot(q)
		raw, err := json.Marshal(snapshot)
		if err == nil {
			s.tabs.setGrounding(q, refs)
		}
		return raw, err
	}
	refs, hasSnapshot := s.tabs.getGrounding(q, p.frames[0].cdpFrame)
	snapshot := groundingSnapshot{Viewport: p.viewport}
	if hasSnapshot {
		// Keep the exact numbering of the latest snapshot. Omit elements
		// that have disappeared or are no longer visible.
		snapshot.Elements = make(map[string]wire.BrowserElement, len(refs.refs))
		for ref, node := range refs.refs {
			for _, f := range p.frames {
				if f.ID == node.frame && f.LoaderID == node.loader {
					box := p.box(f, node.backend)
					meta, err := p.targetInfo(f, node.backend, 0, "", false)
					if err == nil && meta.Visible && !meta.Sensitive && box.Width > 0 && box.Height > 0 {
						snapshot.Elements[ref] = wire.BrowserElement{BBox: box, Visible: true}
					}
					break
				}
			}
		}
	} else {
		snapshot, refs = p.snapshot(q)
	}
	unlock, err := s.tabs.lockCapture(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if _, err := browserCall(ctx, page, cdpCommand{ID: 3, Method: "Page.bringToFront", Params: json.RawMessage("{}")}); err != nil {
		return nil, err
	}
	out, err := browserCall(ctx, page, command)
	if err != nil {
		return nil, err
	}
	_, raw, err := screenshotData(out.Result)
	if err != nil {
		return nil, err
	}
	marked, err := markBrowserPNG(raw, snapshot)
	if err != nil {
		return nil, err
	}
	if !hasSnapshot {
		s.tabs.setGrounding(q, refs)
	}
	return json.Marshal(struct {
		MIMEType  string `json:"mime_type"`
		Data      string `json:"data"`
		Annotated bool   `json:"annotate_som"`
	}{"image/png", base64.StdEncoding.EncodeToString(marked), true})
}

func markBrowserPNG(raw []byte, snapshot groundingSnapshot) ([]byte, error) {
	config, err := png.DecodeConfig(bytes.NewReader(raw))
	if err != nil || config.Width > 8192 || config.Height > 8192 || config.Width*config.Height > 16_777_216 {
		return nil, errBrowser
	}
	source, err := png.Decode(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	bounds := source.Bounds()
	imageCopy := image.NewRGBA(bounds)
	draw.Draw(imageCopy, bounds, source, bounds.Min, draw.Src)
	sx, sy := float64(bounds.Dx())/snapshot.Viewport.Width, float64(bounds.Dy())/snapshot.Viewport.Height
	black := image.NewUniform(color.Black)
	yellow := image.NewUniform(color.RGBA{R: 255, G: 229, A: 255})
	drawBorder := func(r image.Rectangle, width int, pigment image.Image) {
		for _, edge := range []image.Rectangle{
			{Min: r.Min, Max: image.Pt(r.Max.X, r.Min.Y+width)},
			{Min: image.Pt(r.Min.X, r.Max.Y-width), Max: r.Max},
			{Min: r.Min, Max: image.Pt(r.Min.X+width, r.Max.Y)},
			{Min: image.Pt(r.Max.X-width, r.Min.Y), Max: r.Max},
		} {
			draw.Draw(imageCopy, edge, pigment, image.Point{}, draw.Src)
		}
	}
	rectangles := make([]image.Rectangle, browserMarkLimit)
	for i := range rectangles {
		element := snapshot.Elements[fmt.Sprintf("@e%d", i+1)]
		if !element.Visible {
			continue
		}
		b := element.BBox
		r := image.Rect(int(math.Floor(b.X*sx)), int(math.Floor(b.Y*sy)), int(math.Ceil((b.X+b.Width)*sx)), int(math.Ceil((b.Y+b.Height)*sy))).Intersect(bounds)
		if r.Empty() {
			continue
		}
		rectangles[i] = r
		drawBorder(r, 3, black)
		drawBorder(r.Inset(1), 1, yellow)
	}
	for i, r := range rectangles {
		if r.Empty() {
			continue
		}
		label := fmt.Sprintf("[e%d]", i+1)
		width := len(label)*basicfont.Face7x13.Advance + 4
		x, y := min(r.Min.X, max(0, bounds.Max.X-width)), max(0, r.Min.Y-15)
		draw.Draw(imageCopy, image.Rect(x, y, x+width, y+15), black, image.Point{}, draw.Src)
		d := font.Drawer{Dst: imageCopy, Src: yellow, Face: basicfont.Face7x13, Dot: fixed.P(x+2, y+11)}
		d.DrawString(label)
	}
	var out bytes.Buffer
	err = png.Encode(&out, imageCopy)
	return out.Bytes(), err
}

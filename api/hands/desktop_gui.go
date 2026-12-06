package hands

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"image/png"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
)

const (
	DesktopSnapshotAction   = "desktop_snapshot"
	DesktopInputAction      = "desktop_action"
	DesktopGUIScope         = "computer:personal:gui"
	MaxDesktopSnapshotBytes = 6 << 20
	MaxDesktopImageBytes    = 4 << 20
	MaxDesktopScreenSide    = 8192
	MaxDesktopImageSide     = 4096
	MaxDesktopTextBytes     = 4096
	MaxDesktopUnicodeRunes  = 1400
	MaxDesktopWaitMS        = 3000
	MaxDesktopScroll        = 20
)

// DesktopSnapshotOptions sets optional limits on the encoded image. All
// observation bounds and action coordinates are in native screen pixels.
type DesktopSnapshotOptions struct {
	Width                int  `json:"width,omitempty"`
	Height               int  `json:"height,omitempty"`
	IncludeAccessibility bool `json:"include_accessibility,omitempty"`
	AnnotateGrid         bool `json:"annotate_grid,omitempty"`
	AnnotateSoM          bool `json:"annotate_som,omitempty"`
}

func (q DesktopSnapshotOptions) Validate() error {
	if q.Width < 0 || q.Width > MaxDesktopImageSide || q.Height < 0 || q.Height > MaxDesktopImageSide {
		return api.ErrInvalid
	}
	return nil
}

type DesktopActionRequest struct {
	Action     string   `json:"action"`
	X          *int     `json:"x,omitempty"`
	Y          *int     `json:"y,omitempty"`
	ToX        *int     `json:"to_x,omitempty"`
	ToY        *int     `json:"to_y,omitempty"`
	DeltaX     *int     `json:"delta_x,omitempty"`
	DeltaY     *int     `json:"delta_y,omitempty"`
	Text       string   `json:"text,omitempty"`
	Keys       []string `json:"keys,omitempty"`
	DurationMS int      `json:"duration_ms,omitempty"`
}

func validDesktopPoint(x, y *int) bool {
	return x != nil && y != nil && *x >= 0 && *x < MaxDesktopScreenSide && *y >= 0 && *y < MaxDesktopScreenSide
}

func validDesktopHotkey(keys []string) bool {
	if len(keys) < 1 || len(keys) > 4 {
		return false
	}
	modifiers := keys[:len(keys)-1]
	seen := map[string]bool{}
	for _, key := range modifiers {
		if key != "ctrl" && key != "alt" && key != "shift" && key != "super" || seen[key] {
			return false
		}
		seen[key] = true
	}
	key := keys[len(keys)-1]
	if len(key) == 1 && (key[0] >= 'a' && key[0] <= 'z' || key[0] >= '0' && key[0] <= '9') {
		return true
	}
	switch key {
	case "f1", "f2", "f3", "f4", "f5", "f6", "f7", "f8", "f9", "f10", "f11", "f12",
		"enter", "tab", "escape", "backspace", "delete", "home", "end", "page_up", "page_down",
		"left", "right", "up", "down", "space", "insert":
		return true
	}
	return false
}

func (q DesktopActionRequest) Validate() error {
	hasPosition := q.X != nil || q.Y != nil
	if hasPosition && !validDesktopPoint(q.X, q.Y) ||
		q.Action != "drag" && (q.ToX != nil || q.ToY != nil) ||
		q.Action != "scroll" && (q.DeltaX != nil || q.DeltaY != nil) ||
		q.Action != "type" && q.Text != "" || q.Action != "hotkey" && q.Keys != nil || q.Action != "wait" && q.DurationMS != 0 {
		return api.ErrInvalid
	}
	var valid bool
	switch q.Action {
	case "click", "double_click", "right_click", "move":
		valid = hasPosition
	case "drag":
		valid = hasPosition && validDesktopPoint(q.ToX, q.ToY)
	case "scroll":
		var dx, dy int
		if q.DeltaX != nil {
			dx = *q.DeltaX
		}
		if q.DeltaY != nil {
			dy = *q.DeltaY
		}
		valid = (dx != 0 || dy != 0) && dx >= -MaxDesktopScroll && dx <= MaxDesktopScroll && dy >= -MaxDesktopScroll && dy <= MaxDesktopScroll
	case "type":
		valid = !hasPosition && len(q.Text) > 0 && len(q.Text) <= MaxDesktopTextBytes && utf8.ValidString(q.Text) && !strings.ContainsRune(q.Text, 0)
		if valid {
			runes := utf8.RuneCountInString(q.Text)
			valid = runes == len(q.Text) || runes <= MaxDesktopUnicodeRunes
		}
	case "hotkey":
		valid = !hasPosition && validDesktopHotkey(q.Keys)
	case "wait":
		valid = !hasPosition && q.DurationMS > 0 && q.DurationMS <= MaxDesktopWaitMS
	}
	if !valid {
		return api.ErrInvalid
	}
	return nil
}

type DesktopBounds struct {
	X      int `json:"x"`
	Y      int `json:"y"`
	Width  int `json:"width"`
	Height int `json:"height"`
}

type DesktopWidget struct {
	Ref    string        `json:"ref"`
	Role   string        `json:"role"`
	Name   string        `json:"name"`
	Bounds DesktopBounds `json:"bounds"`
}

type DesktopAccessibility struct {
	WindowTitle    string          `json:"window_title"`
	FocusedControl *DesktopWidget  `json:"focused_control,omitempty"`
	Widgets        []DesktopWidget `json:"widgets"`
}

type DesktopSnapshotResult struct {
	MIMEType      string                `json:"mime_type"`
	Data          string                `json:"data"`
	Width         int                   `json:"width"`
	Height        int                   `json:"height"`
	ScreenWidth   int                   `json:"screen_width"`
	ScreenHeight  int                   `json:"screen_height"`
	Accessibility *DesktopAccessibility `json:"accessibility,omitempty"`
}

type DesktopActionResult struct {
	OK bool `json:"ok"`
}

func IsDesktopGUIAction(action string) bool {
	return action == DesktopSnapshotAction || action == DesktopInputAction
}

// MarshalDesktopGUI validates and serializes only the arguments understood by
// the image-owned desktop helper. The helper never receives run credentials.
func (q DesktopRequest) MarshalDesktopGUI() ([]byte, error) {
	if q.RunID != "" || q.OperationID != "" || q.Command != "" || len(q.Args) > 0 || q.URL != "" || q.Method != "" ||
		len(q.Params) > 0 || q.Selector != "" || q.Text != "" || q.LeaseID != "" || q.Ref != "" || q.X != nil || q.Y != nil ||
		q.DeltaX != 0 || q.DeltaY != 0 || q.AnnotateSoM {
		return nil, api.ErrInvalid
	}
	switch q.Action {
	case DesktopSnapshotAction:
		if q.DesktopSnapshot == nil || q.DesktopAction != nil || q.DesktopSnapshot.Validate() != nil {
			return nil, api.ErrInvalid
		}
		return json.Marshal(struct {
			Action string `json:"action"`
			DesktopSnapshotOptions
		}{"snapshot", *q.DesktopSnapshot})
	case DesktopInputAction:
		if q.DesktopAction == nil || q.DesktopSnapshot != nil || q.DesktopAction.Validate() != nil {
			return nil, api.ErrInvalid
		}
		return json.Marshal(q.DesktopAction)
	default:
		return nil, api.ErrInvalid
	}
}

func (q DesktopRequest) ValidateDesktopGUIResult(raw []byte) error {
	switch q.Action {
	case DesktopSnapshotAction:
		var shot DesktopSnapshotResult
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if len(raw) > MaxDesktopSnapshotBytes || dec.Decode(&shot) != nil || dec.Decode(&struct{}{}) != io.EOF || shot.MIMEType != "image/png" ||
			shot.ScreenWidth < 1 || shot.ScreenWidth > MaxDesktopScreenSide || shot.ScreenHeight < 1 || shot.ScreenHeight > MaxDesktopScreenSide ||
			shot.ScreenWidth*shot.ScreenHeight > 16<<20 || shot.Width < 1 || shot.Width > shot.ScreenWidth || shot.Height < 1 || shot.Height > shot.ScreenHeight ||
			len(shot.Data) > base64.StdEncoding.EncodedLen(MaxDesktopImageBytes) {
			return api.ErrInvalid
		}
		if opts := q.DesktopSnapshot; opts != nil && (opts.Width > 0 && shot.Width > opts.Width || opts.Height > 0 && shot.Height > opts.Height ||
			shot.Accessibility != nil && !opts.IncludeAccessibility && !opts.AnnotateSoM) {
			return api.ErrInvalid
		}
		data, err := base64.StdEncoding.DecodeString(shot.Data)
		if err != nil || len(data) > MaxDesktopImageBytes {
			return api.ErrInvalid
		}
		cfg, err := png.DecodeConfig(bytes.NewReader(data))
		if err != nil || cfg.Width != shot.Width || cfg.Height != shot.Height {
			return api.ErrInvalid
		}
	case DesktopInputAction:
		var compact bytes.Buffer
		if len(raw) > 1024 || json.Compact(&compact, raw) != nil || compact.String() != `{"ok":true}` {
			return api.ErrInvalid
		}
	default:
		return api.ErrInvalid
	}
	return nil
}

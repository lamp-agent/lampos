package hands

import (
	"math"
	"regexp"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/browserflow"
)

var browserRef = regexp.MustCompile(`^@e[1-9][0-9]{0,3}$`)

type BrowserBox struct {
	X      float64 `json:"x"`
	Y      float64 `json:"y"`
	Width  float64 `json:"width"`
	Height float64 `json:"height"`
}

type BrowserViewport struct {
	Width  float64 `json:"width"`
	Height float64 `json:"height"`
}

// BrowserElement is a transient observation in top-level viewport CSS pixels.
type BrowserElement struct {
	Role       string     `json:"role"`
	Name       string     `json:"name"`
	BBox       BrowserBox `json:"bbox"`
	FramePath  []string   `json:"frame_path"`
	ShadowPath []string   `json:"shadow_path"`
	Visible    bool       `json:"visible"`
}

// ValidateBrowserTarget rejects mixed and incomplete locators before dispatch.
func (q DesktopRequest) ValidateBrowserTarget() error {
	if q.DesktopSnapshot != nil || q.DesktopAction != nil || (q.X == nil) != (q.Y == nil) || q.X != nil && (!browserNumber(*q.X, 0, 32768) || !browserNumber(*q.Y, 0, 32768)) ||
		q.Ref != "" && !browserRef.MatchString(q.Ref) || q.Selector != "" && (len(q.Selector) > 4096 || strings.TrimSpace(q.Selector) == "" || strings.ContainsRune(q.Selector, 0)) ||
		len(q.Text) > 64<<10 || strings.ContainsRune(q.Text, 0) || q.AnnotateSoM && q.Action != "screenshot" ||
		(q.DeltaX != 0 || q.DeltaY != 0) && q.Action != "scroll" {
		return api.ErrInvalid
	}
	n := 0
	for _, present := range []bool{q.X != nil, q.Ref != "", q.Selector != ""} {
		if present {
			n++
		}
	}
	switch q.Action {
	case "press":
		if n <= 1 && browserflow.ValidKey(q.Text) {
			return nil
		}
	case "select":
		if n == 1 && q.Text != "" {
			return nil
		}
	case "click", "type", "fill", "hover":
		if n == 1 {
			return nil
		}
	case "scroll":
		if n == 1 && (q.DeltaX != 0 || q.DeltaY != 0) && browserNumber(q.DeltaX, -10000, 10000) && browserNumber(q.DeltaY, -10000, 10000) {
			return nil
		}
	case "download", "extract":
		if n == 1 && q.Selector != "" {
			return nil
		}
	default:
		if n == 0 {
			return nil
		}
	}
	return api.ErrInvalid
}

func browserNumber(value, lowest, highest float64) bool {
	return !math.IsNaN(value) && value >= lowest && value <= highest
}

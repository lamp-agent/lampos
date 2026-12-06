package specialists

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"io"
	"math"
	"strconv"
	"strings"
)

const analysisPrompt = `Group the supplied CSV or JSON records by group, and apply operation to column. Count includes numeric zero. Skip null or empty numeric cells and count them separately. For max, negative observations remain eligible. Return only {"values":{"group":12.5},"nulls":0,"chart_svg":"<svg ...>...</svg>"}. The SVG must contain exactly one rect per group, with data-group, data-value, positive height, nonnegative width proportional to absolute value with a common positive scale, and distinct nonoverlapping y coordinates. Use only svg and rect elements, simple numeric geometry and safe fill colors. Alternatively attach the same SVG bytes as chart.svg. The numeric tolerance is 1e-6 absolute.`

type tabular struct{ Format, Group, Column, Operation, Dataset string }
type analysisResult struct {
	Values map[string]float64 `json:"values"`
	Nulls  *int               `json:"nulls"`
	Chart  string             `json:"chart_svg,omitempty"`
}

func near(a, b float64) bool { return math.Abs(a-b) <= 1e-6 }
func safeNumber(s string) (float64, bool) {
	v, e := strconv.ParseFloat(s, 64)
	return v, e == nil && !math.IsNaN(v) && !math.IsInf(v, 0) && math.Abs(v) <= 1e9
}

func chartMatches(raw []byte, values map[string]float64) bool {
	if len(raw) == 0 || len(raw) > 16<<10 {
		return false
	}
	d := xml.NewDecoder(bytes.NewReader(raw))
	depth := 0
	root := false
	seen := map[string]bool{}
	var bands [][2]float64
	var scale float64
	// Standalone SVG defaults to a 300 by 150 viewport without a viewBox.
	bounds := [4]float64{0, 0, 300, 150}
	for {
		token, err := d.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return false
		}
		switch t := token.(type) {
		case xml.StartElement:
			if t.Name.Space != "" && t.Name.Space != "http://www.w3.org/2000/svg" {
				return false
			}
			depth++
			attrs := map[string]string{}
			for _, v := range t.Attr {
				k := v.Name.Local
				if _, dup := attrs[k]; dup || v.Name.Space != "" {
					return false
				}
				switch k {
				case "xmlns":
					if v.Value != "http://www.w3.org/2000/svg" {
						return false
					}
				case "x", "y", "width", "height":
					if _, ok := safeNumber(v.Value); !ok {
						return false
					}
				case "viewBox":
					if depth != 1 {
						return false
					}
					parts := strings.Fields(v.Value)
					if len(parts) != 4 {
						return false
					}
					for i, p := range parts {
						n, ok := safeNumber(p)
						if !ok || i >= 2 && n <= 0 {
							return false
						}
						bounds[i] = n
					}
				case "fill":
					if len(v.Value) != 7 || v.Value[0] != '#' {
						return false
					}
					if _, err = strconv.ParseUint(v.Value[1:], 16, 32); err != nil {
						return false
					}
				case "data-group", "data-value":
					if depth != 2 {
						return false
					}
				default:
					return false
				}
				attrs[k] = v.Value
			}
			if depth == 1 {
				if root || t.Name.Local != "svg" {
					return false
				}
				for i, k := range []string{"width", "height"} {
					if s, ok := attrs[k]; ok {
						n, _ := safeNumber(s)
						if n <= 0 {
							return false
						}
						if attrs["viewBox"] == "" {
							bounds[i+2] = n
						}
					}
				}
				root = true
				continue
			}
			if depth != 2 || t.Name.Local != "rect" {
				return false
			}
			name := attrs["data-group"]
			expected, ok := values[name]
			val, num := safeNumber(attrs["data-value"])
			y, yok := safeNumber(attrs["y"])
			ht, hok := safeNumber(attrs["height"])
			w, wok := safeNumber(attrs["width"])
			x := 0.0
			if s, ok := attrs["x"]; ok {
				x, _ = safeNumber(s)
			}
			if !ok || seen[name] || !num || !near(val, expected) || !yok || !hok || ht <= 0 || !wok || w < 0 ||
				x < bounds[0] || y < bounds[1] || x+w > bounds[0]+bounds[2]+1e-6 || y+ht > bounds[1]+bounds[3]+1e-6 {
				return false
			}
			for _, b := range bands {
				if y < b[1] && y+ht > b[0] {
					return false
				}
			}
			bands = append(bands, [2]float64{y, y + ht})
			if expected == 0 {
				if w != 0 {
					return false
				}
			} else {
				if w <= 0 {
					return false
				}
				if scale == 0 {
					scale = w / math.Abs(expected)
				} else if !near(w, scale*math.Abs(expected)) {
					return false
				}
			}
			seen[name] = true
		case xml.EndElement:
			depth--
		case xml.CharData:
			if len(bytes.TrimSpace(t)) != 0 {
				return false
			}
		default:
			return false
		}
	}
	return root && depth == 0 && len(seen) == len(values)
}

func (r trial) gradeAnalysis(a Answer) grade {
	var got, want analysisResult
	var g grade
	_ = json.Unmarshal(r.gold, &want)
	valid := decodeAnswer(a.Output, &got) && got.Nulls != nil
	g.check(valid)
	g.check(valid && *got.Nulls == *want.Nulls)
	for key, n := range want.Values {
		v, ok := got.Values[key]
		ok = ok && near(v, n)
		g.check(ok)
		if ok {
			g.tp++
		} else {
			g.fn++
		}
	}
	for key := range got.Values {
		if _, ok := want.Values[key]; !ok {
			g.fp++
		}
	}
	g.check(g.fp == 0)
	b := []byte(got.Chart)
	if file, ok := a.Artifacts["chart.svg"]; ok {
		if len(b) > 0 && !bytes.Equal(b, file) {
			valid = false
		}
		b = file
	}
	g.check(valid && chartMatches(b, want.Values))
	g.pass = g.satisfied == g.checks
	g.hallucination = !g.pass
	return g
}

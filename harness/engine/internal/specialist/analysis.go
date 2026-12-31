package specialist

import (
	"bytes"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"regexp"
	"strconv"

	"github.com/lamp-agent/lampos/api"
)

// Numbers preserves the analysis fields embedded in durable checkpoints.
type Numbers struct {
	SourceSHA    string `json:"source_sha256"`
	Count        int    `json:"count"`
	NullCount    int    `json:"null_count"`
	OutlierCount int    `json:"outlier_count"`
	Sum          string `json:"sum"`
	Min          string `json:"min"`
	Max          string `json:"max"`
	Mean         string `json:"mean"`
}

var finiteDecimal = regexp.MustCompile(`^-?[0-9]{1,27}(?:\.[0-9]{1,18})?$`)

// Report builds the host's table and chart from one verified script receipt.
// A malformed or mismatched result yields no artifacts.
func Report(raw json.RawMessage, sourceSHA string) (Numbers, []byte, []byte, error) {
	v, err := validateNumbers(raw, sourceSHA)
	if err != nil {
		return Numbers{}, nil, nil, err
	}
	table, chart := analysisArtifacts(v)
	return v, table, chart, nil
}

func validateNumbers(raw json.RawMessage, hash string) (Numbers, error) {
	var v Numbers
	if len(raw) > 4096 || len(hash) != 64 {
		return v, api.ErrInvalid
	}
	if _, err := hex.DecodeString(hash); err != nil {
		return v, api.ErrInvalid
	}
	if !fields(string(raw), map[string]any{
		"source_sha256": &v.SourceSHA, "count": &v.Count, "null_count": &v.NullCount,
		"outlier_count": &v.OutlierCount, "sum": &v.Sum, "min": &v.Min, "max": &v.Max, "mean": &v.Mean,
	}, "") || v.SourceSHA != hash {
		return v, api.ErrInvalid
	}
	if v.Count <= 0 || v.Count > 20000 || v.NullCount < 0 || v.NullCount > 20000-v.Count ||
		v.OutlierCount < 0 || v.OutlierCount > v.Count {
		return v, api.ErrInvalid
	}
	values := make([]*big.Rat, 0, 4)
	for _, f := range []string{v.Min, v.Mean, v.Max, v.Sum} {
		if !finiteDecimal.MatchString(f) {
			return v, api.ErrInvalid
		}
		n, ok := new(big.Rat).SetString(f)
		if !ok {
			return v, api.ErrInvalid
		}
		values = append(values, n)
	}
	if values[0].Cmp(values[1]) > 0 || values[1].Cmp(values[2]) > 0 {
		return v, api.ErrInvalid
	}
	n := big.NewRat(int64(v.Count), 1)
	mean := new(big.Rat).Quo(values[3], n)
	if mean.Cmp(values[0]) < 0 || mean.Cmp(values[2]) > 0 {
		return v, api.ErrInvalid
	}
	// The sandbox rounds the mean to 18 decimal places.
	diff := new(big.Rat).Sub(mean, values[1])
	diff.Abs(diff)
	if diff.Cmp(big.NewRat(1, 2000000000000000000)) > 0 {
		return v, api.ErrInvalid
	}
	return v, nil
}

// The chart has only fixed markup and host-checked decimal values. No SVG,
// spreadsheet formulas or labels from a model or an uploaded file are emitted.
func analysisArtifacts(v Numbers) ([]byte, []byte) {
	var table, chart bytes.Buffer
	w := csv.NewWriter(&table)
	_ = w.Write([]string{"statistic", "value"})
	for _, p := range [][2]string{{"count", strconv.Itoa(v.Count)}, {"null_count", strconv.Itoa(v.NullCount)}, {"outlier_count", strconv.Itoa(v.OutlierCount)}, {"min", v.Min}, {"mean", v.Mean}, {"max", v.Max}, {"sum", v.Sum}} {
		_ = w.Write(p[:])
	}
	w.Flush()
	lo, _ := new(big.Rat).SetString(v.Min)
	hi, _ := new(big.Rat).SetString(v.Max)
	if lo.Sign() > 0 {
		lo.SetInt64(0)
	}
	if hi.Sign() < 0 {
		hi.SetInt64(0)
	}
	scale := func(n *big.Rat) int {
		if hi.Cmp(lo) == 0 {
			return 80
		}
		d := new(big.Rat).Sub(n, lo)
		d.Quo(d, new(big.Rat).Sub(hi, lo))
		d.Mul(d, big.NewRat(300, 1))
		return 80 + int(new(big.Int).Quo(d.Num(), d.Denom()).Int64())
	}
	zero := scale(new(big.Rat))
	chart.WriteString(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 420 130" role="img"><title>Numeric summary</title>`)
	for i, p := range [][2]string{{"min", v.Min}, {"mean", v.Mean}, {"max", v.Max}} {
		val, _ := new(big.Rat).SetString(p[1])
		pos := scale(val)
		y := 12 + 36*i
		fmt.Fprintf(&chart, `<text x="4" y="%d">%s</text><rect x="%d" y="%d" width="%d" height="20" fill="#34629c"><title>%s</title></rect>`, y+16, p[0], min(pos, zero), y, max(pos, zero)-min(pos, zero), p[1])
	}
	chart.WriteString("</svg>")
	return table.Bytes(), chart.Bytes()
}

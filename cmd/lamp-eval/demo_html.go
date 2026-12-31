package main

import (
	_ "embed"
	"encoding/json"
	"html/template"
	"io"

	"github.com/lamp-agent/lampos/eval"
)

//go:embed demo/report.html.tmpl
var demoReport string

// Each panel is already graded when the page is written. The browser only
// switches panels. Keep this report specific to the public synthetic demo:
// it includes the private rules that ordinary trial reports must omit.
func writeDemoHTML(out io.Writer, runs []cancellationRun) error {
	t, err := template.New("demo").Option("missingkey=error").Parse(demoReport)
	if err != nil {
		return err
	}
	return t.Execute(out, runs)
}

func (r cancellationRun) Receipts() ([]eval.ToolObservation, error) {
	var calls []eval.ToolObservation
	for _, event := range r.Result.Trace {
		if event.Type != eval.ToolExecutedEvent {
			continue
		}
		var call eval.ToolObservation
		if err := json.Unmarshal(event.Data, &call); err != nil {
			return nil, err
		}
		calls = append(calls, call)
	}
	return calls, nil
}

func (r cancellationRun) Evidence() (string, error) {
	raw, err := json.MarshalIndent(struct {
		Output json.RawMessage `json:"output"`
		Grade  eval.Grade      `json:"grade"`
		Case   eval.Case       `json:"case"`
		Trace  eval.Trajectory `json:"trace"`
	}{r.Result.Output, r.Grade, r.Case, r.Result.Trace}, "", "  ")
	return string(raw), err
}

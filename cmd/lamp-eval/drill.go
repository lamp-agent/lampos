package main

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/lamp-agent/lampos/internal/evalhost"
)

func drillCommand(ctx context.Context, args []string, out, log io.Writer) error {
	f := flags("drill", log)
	format := f.String("format", "json", "scorecard output (json or markdown)")
	path := f.String("out", "-", "scorecard file or '-' for standard output")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || (*format != "json" && *format != "markdown") {
		return errors.New("usage: lamp-eval drill [--format json|markdown] [--out path]")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	card := evalhost.ResilienceDrillLab().Run(ctx)
	if err := export(*path, out, func(w io.Writer) error { return card.Write(w, *format) }); err != nil {
		return err
	}
	if !card.Passed {
		return errors.New("resilience drill failed; see the scorecard")
	}
	return nil
}

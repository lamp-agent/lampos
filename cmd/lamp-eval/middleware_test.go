package main

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/lamp-agent/lampos/api"
)

func TestMiddlewareMatrixSelection(t *testing.T) {
	m, err := readMatrix("", "default,disable:middleware.memory_recall")
	if err != nil || len(m.Variants) != 2 || len(m.Variants[0].DisabledMiddleware) != 0 || !slices.Equal(m.Variants[1].DisabledMiddleware, []string{api.MiddlewareMemory}) {
		t.Fatal(err, m)
	}
	if _, err := readMatrix("", "disable:middleware.taint_ifc"); !errors.Is(err, api.ErrForbidden) {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "matrix.json")
	for _, tt := range []struct {
		raw  string
		want error
	}{
		{`["middleware.speculative_cache","middleware.tail_pin_plan_and_canvas"]`, nil},
		{`["middleware.artifact_offload"]`, api.ErrForbidden},
		{`["middleware.memory_recall","middleware.memory_recall"]`, api.ErrInvalid},
	} {
		if err := os.WriteFile(path, []byte(`{"variants":[{"name":"trial","disabled_middleware":`+tt.raw+`}]}`), 0600); err != nil {
			t.Fatal(err)
		}
		matrix, err := readMatrix(path, "")
		if !errors.Is(err, tt.want) {
			t.Fatal(tt.raw, err)
		}
		if err == nil && !slices.Equal(matrix.Variants[0].DisabledMiddleware, []string{api.MiddlewareSpeculation, api.MiddlewareTail}) {
			t.Fatal(matrix)
		}
	}
}

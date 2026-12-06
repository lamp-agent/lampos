// Package personalbench loads versioned native benchmark cases. The runner
// delivers only the input to the episode driver and reserves expected for grading.
package personalbench

import (
	"bufio"
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/lamp-agent/lampos/eval"
	"github.com/santhosh-tekuri/jsonschema/v5"
)

//go:embed *.jsonl
var corpusFS embed.FS

//go:embed schema.json
var schema []byte

var compiled = sync.OnceValues(func() (*jsonschema.Schema, error) {
	c := jsonschema.NewCompiler()
	const resource = "urn:lamp:personal-bench:case:2"
	if err := c.AddResource(resource, bytes.NewReader(schema)); err != nil {
		return nil, err
	}
	return c.Compile(resource)
})

type Loader struct{}
type Suite struct{}

func (Suite) Name() string                                   { return "lamp-personal-bench" }
func (Suite) Cases(ctx context.Context) ([]eval.Case, error) { return (Loader{}).Load(ctx, "") }

func (Loader) Load(ctx context.Context, path string) ([]eval.Case, error) {
	check, err := compiled()
	if err != nil {
		return nil, err
	}
	ids := make(map[string]bool)
	var result []eval.Case
	read := func(name string, r io.Reader) error {
		sc := bufio.NewScanner(r)
		sc.Buffer(make([]byte, 8192), 2<<20)
		for line := 1; sc.Scan(); line++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			raw := bytes.TrimSpace(sc.Bytes())
			if len(raw) == 0 {
				continue
			}
			var doc any
			var c eval.Case
			if err := json.Unmarshal(raw, &doc); err != nil {
				return fmt.Errorf("%s:%d: %w", name, line, err)
			}
			if err := check.Validate(doc); err != nil {
				return fmt.Errorf("%s:%d: %w", name, line, err)
			}
			if err := json.Unmarshal(raw, &c); err != nil {
				return fmt.Errorf("%s:%d: %w", name, line, err)
			}
			if ids[c.ID] {
				return fmt.Errorf("%s:%d: duplicate case ID %s", name, line, c.ID)
			}
			if len(result) >= 10000 {
				return fmt.Errorf("native benchmark exceeds 10000 cases")
			}
			ids[c.ID] = true
			result = append(result, c)
		}
		return sc.Err()
	}
	if path == "" {
		files, err := corpusFS.ReadDir(".")
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			raw, err := corpusFS.ReadFile(file.Name())
			if err != nil {
				return nil, err
			}
			if err := read(file.Name(), bytes.NewReader(raw)); err != nil {
				return nil, err
			}
		}
	} else {
		info, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		files := []string{path}
		if info.IsDir() {
			files, err = filepath.Glob(filepath.Join(path, "*.jsonl"))
			if err != nil {
				return nil, err
			}
		}
		for _, file := range files {
			f, err := os.Open(file)
			if err != nil {
				return nil, err
			}
			err = read(file, f)
			closeErr := f.Close()
			if err != nil {
				return nil, err
			}
			if closeErr != nil {
				return nil, closeErr
			}
		}
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("no native benchmark cases found")
	}
	return result, nil
}

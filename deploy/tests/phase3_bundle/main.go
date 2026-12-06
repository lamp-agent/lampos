// Command phase3_bundle publishes a trusted local probe for the standalone smoke test.
package main

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/lamp-agent/lampos/api/skillbundle"
	"github.com/lamp-agent/lampos/harness/skills/bundler"
)

func publish(ctx context.Context, source io.Reader, directory string) (string, error) {
	probe, err := io.ReadAll(io.LimitReader(source, skillbundle.MaxFile+1))
	if err != nil {
		return "", err
	}
	bundle, err := bundler.Build(ctx, "smoke", map[string]string{"SKILL.md": "# Smoke\n", "scripts/probe.py": string(probe)})
	if err != nil {
		return "", err
	}
	store, err := skillbundle.NewDirectory(directory)
	if err != nil {
		return "", err
	}
	key, err := skillbundle.ObjectKey(bundle.Digest)
	if err != nil {
		return "", err
	}
	return bundle.Digest, store.Put(ctx, key, skillbundle.MediaType, bundle.Data)
}

func main() {
	digest, err := publish(context.Background(), os.Stdin, os.Getenv("LAMP_SKILL_BUNDLE_DIR"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(digest)
}

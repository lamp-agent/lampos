package bundler

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"maps"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api/skillbundle"
)

func TestReproducibleArchive(t *testing.T) {
	ctx := context.Background()
	files := map[string]string{"scripts/sub/run.sh": "#!/bin/sh\r\nprintf done\r\n", "references/layout.bin": "\xff\x00\r\n", "SKILL.md": "guide\r\n"}
	files["references/\u683c\u5f0f.md"] = "preserve reference bytes\r\n"
	files["scripts/"+strings.Repeat("s", 101)+".sh"] = "#!/bin/sh\r\n"
	first, err := Build(ctx, "demo", files)
	if err != nil {
		t.Fatal(err)
	}
	lf := maps.Clone(files)
	lf["scripts/sub/run.sh"] = strings.ReplaceAll(lf["scripts/sub/run.sh"], "\r\n", "\n")
	lf["SKILL.md"] = "guide\n"
	lf["scripts/"+strings.Repeat("s", 101)+".sh"] = "#!/bin/sh\n"
	second, err := Build(ctx, "demo", lf)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.Data, second.Data) || first.Digest != skillbundle.Digest(second.Data) {
		t.Fatal("archive depends on host line endings")
	}
	got := map[string]string{}
	name, err := skillbundle.ReadManifest(ctx, first.Digest, bytes.NewReader(first.Data), func(p string, _ int64, r io.Reader) error {
		body, err := io.ReadAll(r)
		got[p] = string(body)
		return err
	})
	if err != nil || name != "demo" || !maps.Equal(lf, got) {
		t.Fatalf("manifest %q: %v, unpacked %#v", name, err, got)
	}
	gzipReader, err := gzip.NewReader(bytes.NewReader(first.Data))
	if err != nil {
		t.Fatal(err)
	}
	defer gzipReader.Close()
	ar := tar.NewReader(gzipReader)
	for {
		h, err := ar.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		mode := int64(0444)
		if strings.HasPrefix(h.Name, "scripts/") {
			mode = 0555
		}
		if h.Mode != mode || h.Uid != 0 || h.Gid != 0 || h.ModTime.Unix() != 0 || h.Typeflag != tar.TypeReg {
			t.Fatalf("unstable metadata for %s", h.Name)
		}
	}
	other, err := Build(ctx, "other", lf)
	if err != nil || other.Digest == first.Digest {
		t.Fatal("skill identity not bound to digest", err)
	}
	lf["references/layout.bin"] += "x"
	version, err := Build(ctx, "demo", lf)
	if err != nil || version.Digest == first.Digest {
		t.Fatal("unchanged digest after sibling edit", err)
	}
}

func TestRejectAmbiguousOrUnboundedSources(t *testing.T) {
	for _, names := range [][]string{{"../etc"}, {"references/aa", "references/aa/bb"}, {"scripts/A/run", "scripts/a/other"}, {"scripts/.env"}, {"scripts/CON.txt"}, {`scripts/x\file.sh`}, {"unknown.txt"}} {
		files := map[string]string{"SKILL.md": "guide"}
		for _, p := range names {
			files[p] = "body"
		}
		if _, err := Build(context.Background(), "demo", files); err == nil {
			t.Errorf("accepted %v", names)
		}
	}
	for _, files := range []map[string]string{nil, {"SKILL.md": strings.Repeat("x", skillbundle.MaxFile+1)}} {
		if _, err := Build(context.Background(), "demo", files); err == nil {
			t.Fatal("accepted missing guide or oversized file")
		}
	}
}

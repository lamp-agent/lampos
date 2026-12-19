package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"strings"

	"github.com/lamp-agent/lampos/internal/host/allinone"
)

func runImportSkill(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("import-skill", flag.ContinueOnError)
	flags.SetOutput(stderr)
	out := flags.String("out", "skills", "destination skill directory")
	overwrite := flags.Bool("overwrite", false, "replace an existing SKILL.md")
	flags.Usage = func() {
		fmt.Fprintln(stderr, "usage: lampd import-skill <file-or-dir> [--out <skills-dir>] [--overwrite]")
	}
	// The documented syntax places the input file before options.
	source := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		source, args = args[0], args[1:]
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if source == "" && flags.NArg() == 1 {
		source = flags.Arg(0)
	} else if source == "" || flags.NArg() != 0 {
		flags.Usage()
		return 2
	}
	path, err := allinone.ImportSkillFile(source, *out, *overwrite)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			fmt.Fprintln(stderr, "skill already exists (pass --overwrite to replace its guide)")
		} else {
			fmt.Fprintf(stderr, "lampd import-skill: %v\n", err)
		}
		return 1
	}
	fmt.Fprintf(stdout, "Imported %s\n", path)
	return 0
}

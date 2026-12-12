// Command wehub-registry checks the WeHub interface registry in the protos repository.
//
//	wehub-registry lint --head <set> [--base <set>] [--error-format text|json]
//	wehub-registry version
//
// A set is a binary FileDescriptorSet, such as `buf build --as-file-descriptor-set -o head.binpb`
// writes. lint checks head's registry and, given a base (a PR's target), compares the two: what the
// registry's keys allow to change once an entry has merged. It writes one finding a line, as buf
// does, and exits 0 when it finds nothing, 100 when it reports findings, 1 when it can't read a set
// and 2 on a usage error.
//
// Install it with `go install github.com/wehubfusion/Icarus/cmd/wehub-registry@<version>`.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime/debug"

	"github.com/wehubfusion/Icarus/pkg/registry"
)

const usage = `usage:
  wehub-registry lint --head <set> [--base <set>] [--error-format text|json]
  wehub-registry version
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "lint":
		return lint(args[1:], stdout, stderr)
	case "version":
		fmt.Fprintln(stdout, version())
		return 0
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	}
	fmt.Fprintf(stderr, "wehub-registry: unknown command %q\n%s", args[0], usage)
	return 2
}

func lint(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("lint", flag.ContinueOnError)
	fs.SetOutput(stderr)
	head := fs.String("head", "", "the descriptor set to check")
	base := fs.String("base", "", "the descriptor set to compare it with, such as a PR's target")
	format := fs.String("error-format", "text", "text or json")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	switch {
	case *head == "":
		fmt.Fprintf(stderr, "wehub-registry lint: --head is required\n%s", usage)
		return 2
	case fs.NArg() > 0:
		fmt.Fprintf(stderr, "wehub-registry lint: unexpected argument %q\n%s", fs.Arg(0), usage)
		return 2
	case *format != "text" && *format != "json":
		fmt.Fprintf(stderr, "wehub-registry lint: --error-format is text or json, not %q\n", *format)
		return 2
	}
	h, err := registry.Load(*head)
	if err != nil {
		fmt.Fprintf(stderr, "wehub-registry lint: %v\n", err)
		return 1
	}
	var b *registry.Set
	if *base != "" {
		if b, err = registry.Load(*base); err != nil {
			fmt.Fprintf(stderr, "wehub-registry lint: %v\n", err)
			return 1
		}
	}
	findings := registry.Lint(h, b)
	enc := json.NewEncoder(stdout)
	for _, f := range findings {
		if *format == "json" {
			if err := enc.Encode(f); err != nil {
				fmt.Fprintf(stderr, "wehub-registry lint: %v\n", err)
				return 1
			}
			continue
		}
		fmt.Fprintln(stdout, f)
	}
	if len(findings) > 0 {
		return 100
	}
	return 0
}

// version is the module version the binary was built from, as go install records it.
func version() string {
	if bi, ok := debug.ReadBuildInfo(); ok {
		return bi.Main.Version
	}
	return "unknown"
}

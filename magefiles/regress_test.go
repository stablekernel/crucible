//go:build mage

// SPDX-License-Identifier: Apache-2.0

package main

import (
	"slices"
	"testing"
)

// TestParseGoWorkUses covers the go.work use-directive parser that decides which
// modules the workspace owns: the parenthesized block this repo's go.work uses,
// a single use on its own line, comments (whole-line and inline), quoted paths,
// the root path, and the other directives a go.work can carry.
func TestParseGoWorkUses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		gowork string
		want   map[string]bool
	}{
		{
			name:   "block form, the repo's shape",
			gowork: "go 1.27.5\n\nuse (\n\t./state\n\t./examples/dispatch\n)\n",
			want:   map[string]bool{"state": true, "examples/dispatch": true},
		},
		{
			name:   "single use on its own line",
			gowork: "go 1.27.5\nuse ./state\n",
			want:   map[string]bool{"state": true},
		},
		{
			name:   "comments are ignored, whole-line and inline",
			gowork: "go 1.27.5\n\n// each module keeps its own graph\nuse (\n\t./state // the kernel\n)\n",
			want:   map[string]bool{"state": true},
		},
		{
			name:   "quoted paths",
			gowork: "use (\n\t\"./state\"\n)\n",
			want:   map[string]bool{"state": true},
		},
		{
			name:   "the root itself is not a module",
			gowork: "use .\nuse ./state\n",
			want:   map[string]bool{"state": true},
		},
		{
			name:   "other directives are ignored",
			gowork: "go 1.27.5\nuse ./state\nreplace github.com/x/y => ../y\n",
			want:   map[string]bool{"state": true},
		},
		{
			name:   "no use directives at all",
			gowork: "go 1.27.5\n",
			want:   map[string]bool{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := parseGoWorkUses(tc.gowork)
			if len(got) != len(tc.want) {
				t.Fatalf("parseGoWorkUses(%q) = %v, want %v", tc.gowork, got, tc.want)
			}
			for k, v := range tc.want {
				if got[k] != v {
					t.Fatalf("parseGoWorkUses(%q)[%q] = %v, want %v", tc.gowork, k, got[k], v)
				}
			}
		})
	}
}

// TestStandaloneExamples pins the derivation against the real tree: the two
// standalone example modules are picked up, and the two the workspace uses are
// not, so Regress owns exactly the example modules mage test never sees. A new
// standalone example under examples/ joins the list on its own.
func TestStandaloneExamples(t *testing.T) {
	t.Parallel()
	examples, err := standaloneExamples()
	if err != nil {
		t.Fatalf("standaloneExamples: %v", err)
	}
	for _, want := range []string{"examples/sinkflow", "examples/sourcedrive"} {
		if !slices.Contains(examples, want) {
			t.Fatalf("standaloneExamples = %v, want %q included", examples, want)
		}
	}
	for _, not := range []string{"examples/dispatch", "examples/fooddelivery"} {
		if slices.Contains(examples, not) {
			t.Fatalf("standaloneExamples = %v, want %q excluded (the workspace uses it)", examples, not)
		}
	}
}

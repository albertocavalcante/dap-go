package pathmap_test

import (
	"testing"

	"github.com/albertocavalcante/dap-go/pathmap"
)

func TestMapperRoundTrip(t *testing.T) {
	m := pathmap.New(
		pathmap.Rule{Client: "/Users/dev/repo", Server: "/execroot/_main"},
		pathmap.Rule{Client: "/Users/dev/ext", Server: "/execroot/external/+repo"},
	)

	gotServer := m.ToServer("/Users/dev/repo/pkg/defs.bzl")
	if gotServer != "/execroot/_main/pkg/defs.bzl" {
		t.Fatalf("ToServer = %q, want /execroot/_main/pkg/defs.bzl", gotServer)
	}

	gotClient := m.ToClient("/execroot/_main/pkg/defs.bzl")
	if gotClient != "/Users/dev/repo/pkg/defs.bzl" {
		t.Fatalf("ToClient = %q, want /Users/dev/repo/pkg/defs.bzl", gotClient)
	}

	// Segment boundary check: /Users/dev/repo2 must NOT match /Users/dev/repo.
	unmatched := m.ToServer("/Users/dev/repo2/file.star")
	if unmatched != "/Users/dev/repo2/file.star" {
		t.Fatalf("segment boundary broken: got %q", unmatched)
	}
}

func TestMapperMutate(t *testing.T) {
	m := pathmap.New()
	m.Add("/a", "/b")
	m.Add("/a", "/c")
	if rules := m.Rules(); len(rules) != 1 || rules[0].Server != "/c" {
		t.Fatalf("unexpected rules after update: %+v", rules)
	}
	if !m.Remove("/a") {
		t.Fatal("expected Remove(/a) to return true")
	}
	if m.Remove("/a") {
		t.Fatal("expected second Remove(/a) to return false")
	}
	m.Add("/x", "/y")
	m.Clear()
	if len(m.Rules()) != 0 {
		t.Fatalf("expected empty rules after Clear, got %+v", m.Rules())
	}
}

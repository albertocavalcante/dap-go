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

	// Unmatched URI paths must be preserved byte-for-byte.
	const uri = "file:///Users/dev/other/a.star"
	if got := m.ToServer(uri); got != uri {
		t.Fatalf("ToServer corrupted URI: got %q, want %q", got, uri)
	}
	if got := m.ToClient(uri); got != uri {
		t.Fatalf("ToClient corrupted URI: got %q, want %q", got, uri)
	}
}

func TestMapperCrossPlatform(t *testing.T) {
	m := pathmap.New(
		pathmap.Rule{Client: `C:\src\repo`, Server: "/workspace"},
	)

	if got := m.ToServer(`C:\src\repo\pkg\defs.bzl`); got != "/workspace/pkg/defs.bzl" {
		t.Fatalf("Win->POSIX = %q, want /workspace/pkg/defs.bzl", got)
	}
	if got := m.ToClient("/workspace/pkg/defs.bzl"); got != `C:\src\repo\pkg\defs.bzl` {
		t.Fatalf("POSIX->Win = %q, want C:\\src\\repo\\pkg\\defs.bzl", got)
	}
	if got := m.ToServer(`C:\src\repo2\defs.bzl`); got != `C:\src\repo2\defs.bzl` {
		t.Fatalf("Win segment boundary broken: got %q", got)
	}

	// Case-insensitive Windows rule update & UNC root preservation.
	m.Add(`c:\src\repo`, "/workspace2")
	if len(m.Rules()) != 1 || m.ToServer(`C:\src\repo\a.star`) != "/workspace2/a.star" {
		t.Fatalf("expected case-insensitive Windows update, got rules=%+v", m.Rules())
	}

	unc := pathmap.New(pathmap.Rule{Client: `\\host\share\repo`, Server: "/work"})
	if got := unc.ToServer(`\\host\share\repo\a.star`); got != "/work/a.star" {
		t.Fatalf("UNC ToServer = %q", got)
	}
	if got := unc.ToClient("/work/a.star"); got != `\\host\share\repo\a.star` {
		t.Fatalf("UNC ToClient = %q", got)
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

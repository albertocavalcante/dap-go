package console_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/albertocavalcante/dap-go/console"
)

func TestRouterDispatch(t *testing.T) {
	r := console.New(":sky")
	r.Register(console.Command{
		Name:    "sources",
		Aliases: []string{"src"},
		Summary: "List loaded sources",
		Run: func(_ context.Context, args []string) (string, error) {
			return "sources:" + strings.Join(args, ","), nil
		},
	})

	if _, err := r.Dispatch(context.Background(), "x + 1"); !errors.Is(err, console.ErrNotCommand) {
		t.Fatalf("expected ErrNotCommand, got %v", err)
	}

	out, err := r.Dispatch(context.Background(), `:sky src "foo bar" baz`)
	if err != nil {
		t.Fatalf("Dispatch error: %v", err)
	}
	if out != "sources:foo bar,baz" {
		t.Fatalf("got %q, want %q", out, "sources:foo bar,baz")
	}

	help, err := r.Dispatch(context.Background(), ":sky help")
	if err != nil {
		t.Fatalf("help error: %v", err)
	}
	if !strings.Contains(help, ":sky sources") {
		t.Fatalf("help output missing command: %s", help)
	}

	if _, err := r.Dispatch(context.Background(), ":sky unknown"); err == nil {
		t.Fatal("expected error for unknown command")
	}
}

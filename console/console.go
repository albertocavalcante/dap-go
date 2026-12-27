// Package console provides a prefixed Debug Console meta-command router for
// DAP evaluate(context="repl") requests (analogous to Delve's "dlv ..." console
// commands).
package console

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
)

// ErrNotCommand indicates the input did not start with the router's prefix and
// should be evaluated as a normal target-language expression.
var ErrNotCommand = errors.New("not a console command")

// HandlerFunc executes a registered console subcommand and returns output text.
type HandlerFunc func(ctx context.Context, args []string) (string, error)

// Command describes one meta-command registered with a Router.
type Command struct {
	Name    string
	Aliases []string
	Usage   string
	Summary string
	Run     HandlerFunc
}

// Router dispatches prefixed Debug Console commands (such as ":sky sources").
type Router struct {
	prefix   string
	commands []Command
}

// New creates a Router for the given command prefix (e.g. ":sky" or "dlv").
func New(prefix string) *Router {
	return &Router{prefix: strings.TrimSpace(prefix)}
}

// Register adds a command to the router.
func (r *Router) Register(cmd Command) {
	r.commands = append(r.commands, cmd)
}

// Dispatch checks whether input invokes a prefixed command. If it does not
// match the prefix, ErrNotCommand is returned.
func (r *Router) Dispatch(ctx context.Context, input string) (string, error) {
	trimmed := strings.TrimSpace(input)
	if r.prefix == "" {
		return "", ErrNotCommand
	}
	if trimmed != r.prefix && !strings.HasPrefix(trimmed, r.prefix+" ") && !strings.HasPrefix(trimmed, r.prefix+"\t") {
		return "", ErrNotCommand
	}

	rest := strings.TrimSpace(strings.TrimPrefix(trimmed, r.prefix))
	if rest == "" {
		return r.Help(), nil
	}

	fields, err := SplitArgs(rest)
	if err != nil {
		return "", err
	}
	if len(fields) == 0 {
		return r.Help(), nil
	}

	name := fields[0]
	args := fields[1:]
	if name == "help" || name == "?" {
		return r.Help(), nil
	}

	for _, cmd := range r.commands {
		if cmd.Name == name || slices.Contains(cmd.Aliases, name) {
			return cmd.Run(ctx, args)
		}
	}
	return "", fmt.Errorf("unknown %s command %q (try %q)", r.prefix, name, r.prefix+" help")
}

// Help formats a sorted usage summary of all registered commands.
func (r *Router) Help() string {
	sorted := make([]Command, len(r.commands))
	copy(sorted, r.commands)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	var sb strings.Builder
	fmt.Fprintf(&sb, "Available %s commands:\n", r.prefix)
	fmt.Fprintf(&sb, "  %s help — Show this help message\n", r.prefix)
	for _, cmd := range sorted {
		usage := cmd.Usage
		if usage == "" {
			usage = cmd.Name
		}
		if cmd.Summary != "" {
			fmt.Fprintf(&sb, "  %s %s — %s\n", r.prefix, usage, cmd.Summary)
		} else {
			fmt.Fprintf(&sb, "  %s %s\n", r.prefix, usage)
		}
	}
	return strings.TrimRight(sb.String(), "\n")
}

// SplitArgs splits a command line into arguments, honoring single and double quotes.
func SplitArgs(s string) ([]string, error) {
	var args []string
	var cur strings.Builder
	var quote rune
	inToken := false

	for _, r := range s {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '"' || r == '\'':
			quote = r
			inToken = true
		case r == ' ' || r == '\t':
			if inToken {
				args = append(args, cur.String())
				cur.Reset()
				inToken = false
			}
		default:
			cur.WriteRune(r)
			inToken = true
		}
	}
	if quote != 0 {
		return nil, fmt.Errorf("unterminated quote %q", quote)
	}
	if inToken {
		args = append(args, cur.String())
	}
	return args, nil
}

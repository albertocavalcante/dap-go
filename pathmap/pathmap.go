// Package pathmap implements bi-directional client <-> server source path
// substitution for Debug Adapter Protocol (DAP) sessions (analogous to Delve's
// substitutePath rules), supporting both POSIX and Windows path styles.
package pathmap

import (
	"path"
	"slices"
	"strings"
	"sync"
)

// Rule maps a client-side path prefix to a server-side path prefix.
type Rule struct {
	Client string `json:"from"`
	Server string `json:"to"`
}

// Mapper translates source paths between DAP client and debuggee server
// path spaces. It is safe for concurrent use. Unmatched paths (including
// URI-style paths such as file:///...) are returned byte-for-byte unchanged.
type Mapper struct {
	mu    sync.RWMutex
	rules []Rule
}

// New returns a Mapper initialized with the provided ordered rules.
func New(rules ...Rule) *Mapper {
	m := &Mapper{}
	for _, r := range rules {
		m.Add(r.Client, r.Server)
	}
	return m
}

// Add appends or updates a client -> server prefix rule.
func (m *Mapper) Add(clientPrefix, serverPrefix string) {
	c := cleanRulePrefix(clientPrefix)
	s := cleanRulePrefix(serverPrefix)
	if c == "" || s == "" {
		return
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	for i := range m.rules {
		if equalPrefix(m.rules[i].Client, c, isWindowsStyle(c)) {
			m.rules[i].Client = c
			m.rules[i].Server = s
			return
		}
	}
	m.rules = append(m.rules, Rule{Client: c, Server: s})
}

// Remove deletes the rule matching clientPrefix. It reports whether a rule was removed.
func (m *Mapper) Remove(clientPrefix string) bool {
	c := cleanRulePrefix(clientPrefix)

	m.mu.Lock()
	defer m.mu.Unlock()

	for i := range m.rules {
		if equalPrefix(m.rules[i].Client, c, isWindowsStyle(c)) {
			m.rules = slices.Delete(m.rules, i, i+1)
			return true
		}
	}
	return false
}

// Clear removes all path substitution rules.
func (m *Mapper) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.rules = nil
}

// Rules returns a copy of the configured substitution rules.
func (m *Mapper) Rules() []Rule {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]Rule, len(m.rules))
	copy(out, m.rules)
	return out
}

// ToServer translates a client-side file path into the server's path space.
// Unmatched inputs are returned unchanged.
func (m *Mapper) ToServer(clientPath string) string {
	if clientPath == "" {
		return ""
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, r := range m.rules {
		if mapped, ok := replacePrefix(clientPath, r.Client, r.Server); ok {
			return mapped
		}
	}
	return clientPath
}

// ToClient translates a server-side file path into the client's path space.
// Unmatched inputs are returned unchanged.
func (m *Mapper) ToClient(serverPath string) string {
	if serverPath == "" {
		return ""
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, r := range m.rules {
		if mapped, ok := replacePrefix(serverPath, r.Server, r.Client); ok {
			return mapped
		}
	}
	return serverPath
}

func isWindowsStyle(p string) bool {
	if strings.ContainsRune(p, '\\') {
		return true
	}
	return len(p) >= 2 && p[1] == ':' && ((p[0] >= 'A' && p[0] <= 'Z') || (p[0] >= 'a' && p[0] <= 'z'))
}

func cleanRulePrefix(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if isWindowsStyle(p) {
		slash := strings.ReplaceAll(p, "\\", "/")
		cleaned := cleanSlashPath(slash)
		return strings.ReplaceAll(cleaned, "/", "\\")
	}
	return cleanSlashPath(p)
}

func cleanSlashPath(p string) string {
	// Preserve leading UNC double-slash (//host/share/...) which path.Clean collapses.
	isUNC := strings.HasPrefix(p, "//") && !strings.HasPrefix(p, "///")
	if isUNC {
		cleaned := path.Clean(p[1:])
		return "/" + cleaned
	}
	cleaned := path.Clean(p)
	// Preserve drive-letter root such as "C:/" when path.Clean strips trailing slash.
	if len(cleaned) == 2 && cleaned[1] == ':' && strings.HasSuffix(p, "/") {
		return cleaned + "/"
	}
	return cleaned
}

func replacePrefix(input, from, to string) (string, bool) {
	srcWin := isWindowsStyle(from)
	dstWin := isWindowsStyle(to)

	normInput := input
	normFrom := from
	if srcWin {
		normInput = cleanSlashPath(strings.ReplaceAll(normInput, "\\", "/"))
		normFrom = cleanSlashPath(strings.ReplaceAll(normFrom, "\\", "/"))
	} else {
		// Reject URI inputs such as file:///... when matching plain POSIX prefixes.
		if strings.Contains(normInput, "://") {
			return input, false
		}
		normInput = cleanSlashPath(normInput)
		normFrom = cleanSlashPath(normFrom)
	}

	var (
		rel     string
		matched bool
	)
	if equalPrefix(normInput, normFrom, srcWin) {
		matched = true
	} else {
		prefix := normFrom
		if !strings.HasSuffix(prefix, "/") {
			prefix += "/"
		}
		if hasPrefix(normInput, prefix, srcWin) {
			rel = normInput[len(prefix):]
			matched = true
		}
	}
	if !matched {
		return input, false
	}

	normTo := strings.ReplaceAll(to, "\\", "/")
	var joined string
	switch {
	case rel == "":
		joined = normTo
	case strings.HasSuffix(normTo, "/"):
		joined = normTo + rel
	default:
		joined = normTo + "/" + rel
	}
	if dstWin {
		return strings.ReplaceAll(joined, "/", "\\"), true
	}
	return joined, true
}

func equalPrefix(a, b string, caseInsensitive bool) bool {
	if caseInsensitive {
		return strings.EqualFold(a, b)
	}
	return a == b
}

func hasPrefix(s, prefix string, caseInsensitive bool) bool {
	if len(s) < len(prefix) {
		return false
	}
	if caseInsensitive {
		return strings.EqualFold(s[:len(prefix)], prefix)
	}
	return s[:len(prefix)] == prefix
}

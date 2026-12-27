// Package pathmap implements bi-directional client <-> server source path
// substitution for Debug Adapter Protocol (DAP) sessions (analogous to Delve's
// substitutePath rules).
package pathmap

import (
	"path/filepath"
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
// path spaces. It is safe for concurrent use.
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
	c := cleanPrefix(clientPrefix)
	s := cleanPrefix(serverPrefix)
	if c == "" || s == "" {
		return
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	for i := range m.rules {
		if m.rules[i].Client == c {
			m.rules[i].Server = s
			return
		}
	}
	m.rules = append(m.rules, Rule{Client: c, Server: s})
}

// Remove deletes the rule matching clientPrefix. It reports whether a rule was removed.
func (m *Mapper) Remove(clientPrefix string) bool {
	c := cleanPrefix(clientPrefix)

	m.mu.Lock()
	defer m.mu.Unlock()

	for i := range m.rules {
		if m.rules[i].Client == c {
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
func (m *Mapper) ToServer(clientPath string) string {
	if clientPath == "" {
		return ""
	}
	cleaned := filepath.Clean(clientPath)

	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, r := range m.rules {
		if mapped, ok := replacePrefix(cleaned, r.Client, r.Server); ok {
			return mapped
		}
	}
	return cleaned
}

// ToClient translates a server-side file path into the client's path space.
func (m *Mapper) ToClient(serverPath string) string {
	if serverPath == "" {
		return ""
	}
	cleaned := filepath.Clean(serverPath)

	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, r := range m.rules {
		if mapped, ok := replacePrefix(cleaned, r.Server, r.Client); ok {
			return mapped
		}
	}
	return cleaned
}

func cleanPrefix(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	return filepath.Clean(p)
}

func replacePrefix(p, from, to string) (string, bool) {
	if p == from {
		return to, true
	}
	sep := string(filepath.Separator)
	prefix := from
	if !strings.HasSuffix(prefix, sep) {
		prefix += sep
	}
	if strings.HasPrefix(p, prefix) {
		rel := strings.TrimPrefix(p, prefix)
		return filepath.Join(to, rel), true
	}
	return p, false
}

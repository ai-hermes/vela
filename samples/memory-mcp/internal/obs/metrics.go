// Package obs provides lightweight structured observability helpers for the
// sample: Prometheus text metrics plus safe logger constructors.
package obs

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"

	"log/slog"
)

type opKey struct {
	tool   string
	result string
}

// Metrics tracks memory_ops_total{tool,result}.
type Metrics struct {
	mu  sync.Mutex
	ops map[opKey]uint64
}

// NewMetrics returns an empty metrics registry.
func NewMetrics() *Metrics {
	return &Metrics{ops: make(map[opKey]uint64)}
}

// Inc increments memory_ops_total for (tool, result).
func (m *Metrics) Inc(tool, result string) {
	if m == nil {
		return
	}
	if tool == "" {
		tool = "unknown"
	}
	if result == "" {
		result = "unknown"
	}
	m.mu.Lock()
	m.ops[opKey{tool: tool, result: result}]++
	m.mu.Unlock()
}

// Value returns the current counter value (used by tests).
func (m *Metrics) Value(tool, result string) uint64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ops[opKey{tool: tool, result: result}]
}

func escapeLabel(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return v
}

// WritePrometheus renders the metrics in Prometheus text exposition format.
func (m *Metrics) WritePrometheus(w io.Writer) {
	m.mu.Lock()
	keys := make([]opKey, 0, len(m.ops))
	values := make(map[opKey]uint64, len(m.ops))
	for k, v := range m.ops {
		keys = append(keys, k)
		values[k] = v
	}
	m.mu.Unlock()
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].tool != keys[j].tool {
			return keys[i].tool < keys[j].tool
		}
		return keys[i].result < keys[j].result
	})
	fmt.Fprintln(w, "# HELP memory_ops_total Total Memory MCP operations by tool and result.")
	fmt.Fprintln(w, "# TYPE memory_ops_total counter")
	for _, k := range keys {
		fmt.Fprintf(w, "memory_ops_total{tool=\"%s\",result=\"%s\"} %d\n",
			escapeLabel(k.tool), escapeLabel(k.result), values[k])
	}
}

// NewLogger creates a JSON structured logger at the given level.
func NewLogger(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level}))
}

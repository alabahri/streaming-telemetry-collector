package cardinality

import (
	"sort"
	"strings"
	"sync"
)

const OverflowLabelValue = "__overflow__"

// Guard bounds unique metric label-set cardinality to prevent TSDB OOM explosions.
type Guard struct {
	mu               sync.Mutex
	maxSeriesPerName int
	series           map[string]map[string]struct{}
	overflowTotal    uint64
}

// NewGuard creates a cardinality guard enforcing maxSeriesPerName unique label combinations.
func NewGuard(maxSeriesPerName int) *Guard {
	if maxSeriesPerName < 1 {
		maxSeriesPerName = 100
	}
	return &Guard{
		maxSeriesPerName: maxSeriesPerName,
		series:           make(map[string]map[string]struct{}),
	}
}

// Sanitize returns labels unchanged if the series is already known or under capacity;
// otherwise rewrites label values to __overflow__ and increments OverflowTotal.
func (g *Guard) Sanitize(metricName string, labels map[string]string) (map[string]string, bool) {
	if len(labels) == 0 {
		return labels, false
	}
	sig := canonicalSignature(labels)

	g.mu.Lock()
	defer g.mu.Unlock()
	known, ok := g.series[metricName]
	if !ok {
		known = make(map[string]struct{})
		g.series[metricName] = known
	}
	if _, exists := known[sig]; exists {
		return labels, false
	}
	if len(known) >= g.maxSeriesPerName {
		g.overflowTotal++
		out := make(map[string]string, len(labels))
		for k := range labels {
			out[k] = OverflowLabelValue
		}
		return out, true
	}
	known[sig] = struct{}{}
	return labels, false
}

// OverflowTotal returns the number of metric samples rewritten to __overflow__.
func (g *Guard) OverflowTotal() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.overflowTotal
}

func canonicalSignature(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('|')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(labels[k])
	}
	return b.String()
}

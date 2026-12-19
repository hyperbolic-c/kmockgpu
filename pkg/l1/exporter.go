package l1

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// UnifiedExporter renders Prometheus text exposition format (0.0.4) from an ImmutableView
// across all kmockgpu-owned vendor MetricsProviders.
type UnifiedExporter struct {
	mu        sync.RWMutex
	providers []model.MetricsProvider
	view      model.ImmutableView
}

// NewUnifiedExporter creates a Unified L1 Exporter wired to vendor MetricsProviders.
func NewUnifiedExporter(providers ...model.MetricsProvider) *UnifiedExporter {
	return &UnifiedExporter{
		providers: append([]model.MetricsProvider(nil), providers...),
	}
}

// UpdateView atomically publishes a newer ImmutableView snapshot (monotonic revision guard).
func (e *UnifiedExporter) UpdateView(view model.ImmutableView) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if view.Revision < e.view.Revision {
		return
	}
	e.view = view
}

// RenderMetrics formats all current vendor L1 metrics in deterministic Prometheus exposition format.
func (e *UnifiedExporter) RenderMetrics() (string, error) {
	e.mu.RLock()
	view := e.view
	providers := append([]model.MetricsProvider(nil), e.providers...)
	e.mu.RUnlock()

	var all []model.MetricSample
	// Always expose agent revision & epoch health telemetry.
	all = append(all,
		model.MetricSample{
			Name:   "kmockgpu_agent_revision",
			Help:   "Current published state revision of kmockgpu-agent",
			Type:   "gauge",
			Labels: map[string]string{"node": view.NodeName},
			Value:  float64(view.Revision),
		},
		model.MetricSample{
			Name:   "kmockgpu_agent_epoch",
			Help:   "Monotonic agent startup epoch",
			Type:   "gauge",
			Labels: map[string]string{"node": view.NodeName},
			Value:  float64(view.AgentEpoch),
		},
	)

	for _, p := range providers {
		samples, err := p.Collect(view)
		if err != nil {
			return "", err
		}
		all = append(all, samples...)
	}

	// Group samples by metric name in deterministic sorted order.
	byName := make(map[string][]model.MetricSample)
	var names []string
	for _, s := range all {
		if _, seen := byName[s.Name]; !seen {
			names = append(names, s.Name)
		}
		byName[s.Name] = append(byName[s.Name], s)
	}
	sort.Strings(names)

	var sb strings.Builder
	for _, name := range names {
		samples := byName[name]
		first := samples[0]
		if first.Help != "" {
			fmt.Fprintf(&sb, "# HELP %s %s\n", name, first.Help)
		}
		mtype := first.Type
		if mtype == "" {
			mtype = "gauge"
		}
		fmt.Fprintf(&sb, "# TYPE %s %s\n", name, mtype)
		for _, s := range samples {
			if len(s.Labels) == 0 {
				fmt.Fprintf(&sb, "%s %g\n", name, s.Value)
				continue
			}
			keys := make([]string, 0, len(s.Labels))
			for k := range s.Labels {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			parts := make([]string, 0, len(keys))
			for _, k := range keys {
				parts = append(parts, fmt.Sprintf(`%s=%q`, k, s.Labels[k]))
			}
			fmt.Fprintf(&sb, "%s{%s} %g\n", name, strings.Join(parts, ","), s.Value)
		}
	}
	return sb.String(), nil
}

// ServeHTTP serves `/metrics` over HTTP.
func (e *UnifiedExporter) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	body, err := e.RenderMetrics()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(body))
}

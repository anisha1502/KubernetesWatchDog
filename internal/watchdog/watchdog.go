// Package watchdog is the concurrent engine: it polls the Source, classifies
// what it sees, updates Prometheus metrics and emits de-duplicated alerts.
//
// Concurrency model:
//
//	pod poller  ──┐
//	              ├─► findings channel ─► processor (single owner of state/metrics)
//	job poller  ──┘
//
// Two independent poller goroutines tick on their own intervals and fan results
// into one buffered channel. A single processor goroutine owns all mutable state
// (the alert de-dup table) and the metrics registry, so no locks are needed on
// that state. context.Context cancellation propagates to every goroutine for a
// clean shutdown; a sync.WaitGroup makes Run block until they've all stopped.
package watchdog

import (
	"context"
	"encoding/json"
	"io"
	"sync"
	"time"

	"pipeline-watchdog/internal/classify"
	"pipeline-watchdog/internal/metrics"
	"pipeline-watchdog/internal/source"
)

// Metric names (also documented in the README).
const (
	MFailuresTotal     = "watchdog_failures_total"
	MRetryRecsTotal    = "watchdog_retry_recommendations_total"
	MAlertsTotal       = "watchdog_alerts_emitted_total"
	MPollCyclesTotal   = "watchdog_poll_cycles_total"
	MPodsWatched       = "watchdog_pods_watched"
	MJobsWatched       = "watchdog_jobs_watched"
	MActiveConditions  = "watchdog_active_conditions"
	MPodRuntimeSeconds = "watchdog_pod_runtime_seconds"
	MJobRuntimeSeconds = "watchdog_job_runtime_seconds"
	MContainerMemUsage = "watchdog_container_memory_usage_bytes"
	MContainerMemLimit = "watchdog_container_memory_limit_bytes"
	MContainerRestarts = "watchdog_container_restarts_total"
)

// Alert is the structured, alert-friendly output emitted for an SRE workflow.
type Alert struct {
	Time                time.Time         `json:"time"`
	Kind                string            `json:"kind"`
	Namespace           string            `json:"namespace"`
	Name                string            `json:"name"`
	Container           string            `json:"container,omitempty"`
	Role                string            `json:"role"`
	Category            classify.Category `json:"category"`
	Severity            classify.Severity `json:"severity"`
	Retryable           bool              `json:"retryable"`
	RetryRecommendation string            `json:"retry_recommendation"`
	RunbookHint         string            `json:"runbook_hint"`
	Summary             string            `json:"summary"`
}

// Config configures the engine.
type Config struct {
	PollInterval time.Duration
	Thresholds   classify.Thresholds
	// AlertSink receives every newly emitted alert. If nil, alerts are only
	// reflected in metrics.
	AlertSink func(Alert)
	// Now is the clock (injectable for tests). Defaults to time.Now.
	Now func() time.Time
}

// Engine wires a Source to the classifier and metrics.
type Engine struct {
	src source.Source
	cfg Config
	reg *metrics.Registry
	now func() time.Time
}

// New constructs an Engine and registers metric families.
func New(src source.Source, cfg Config) *Engine {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 5 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if (cfg.Thresholds == classify.Thresholds{}) {
		cfg.Thresholds = classify.DefaultThresholds()
	}
	reg := metrics.NewRegistry()
	reg.Register(MFailuresTotal, metrics.Counter, "Total failures detected, by category and namespace.")
	reg.Register(MRetryRecsTotal, metrics.Counter, "Retry recommendations issued, by category.")
	reg.Register(MAlertsTotal, metrics.Counter, "Alerts emitted, by severity.")
	reg.Register(MPollCyclesTotal, metrics.Counter, "Poll cycles completed, by source (pods/jobs).")
	reg.Register(MContainerRestarts, metrics.Gauge, "Container restart count, by pod and container.")
	reg.Register(MPodsWatched, metrics.Gauge, "Pods currently being watched.")
	reg.Register(MJobsWatched, metrics.Gauge, "Jobs currently being watched.")
	reg.Register(MActiveConditions, metrics.Gauge, "Currently-active (unresolved) problem conditions.")
	reg.Register(MPodRuntimeSeconds, metrics.Gauge, "Per-pod runtime in seconds.")
	reg.Register(MJobRuntimeSeconds, metrics.Gauge, "Per-job runtime in seconds.")
	reg.Register(MContainerMemUsage, metrics.Gauge, "Per-container memory usage in bytes.")
	reg.Register(MContainerMemLimit, metrics.Gauge, "Per-container memory limit in bytes.")
	return &Engine{src: src, cfg: cfg, reg: reg, now: cfg.Now}
}

// Registry exposes the metrics registry (for serving /metrics).
func (e *Engine) Registry() *metrics.Registry { return e.reg }

// findingMsg carries one classifier finding plus the time it was observed.
type findingMsg struct {
	f  classify.Finding
	at time.Time
}

// Run starts the pollers and processor and blocks until ctx is cancelled.
func (e *Engine) Run(ctx context.Context) {
	findings := make(chan findingMsg, 128)
	var wg sync.WaitGroup

	// Pod poller.
	wg.Add(1)
	go func() {
		defer wg.Done()
		e.pollLoop(ctx, "pods", func(now time.Time) {
			pods, err := e.src.PollPods(ctx)
			if err != nil {
				return
			}
			e.reg.Set(MPodsWatched, float64(len(pods)), nil)
			for _, p := range pods {
				if !p.StartTime.IsZero() {
					e.reg.Set(MPodRuntimeSeconds, now.Sub(p.StartTime).Seconds(),
						map[string]string{"namespace": p.Namespace, "pod": p.Name})
				}
				for _, c := range p.Containers {
					lbl := map[string]string{"namespace": p.Namespace, "pod": p.Name, "container": c.Name}
					if c.MemoryLimitBytes > 0 {
						e.reg.Set(MContainerMemUsage, float64(c.MemoryUsageBytes), lbl)
						e.reg.Set(MContainerMemLimit, float64(c.MemoryLimitBytes), lbl)
					}
					e.reg.Set(MContainerRestarts, float64(c.RestartCount), lbl)
				}
				for _, f := range classify.ClassifyPod(p, e.cfg.Thresholds, now) {
					send(ctx, findings, findingMsg{f: f, at: now})
				}
			}
		})
	}()

	// Job poller.
	wg.Add(1)
	go func() {
		defer wg.Done()
		e.pollLoop(ctx, "jobs", func(now time.Time) {
			jobs, err := e.src.PollJobs(ctx)
			if err != nil {
				return
			}
			e.reg.Set(MJobsWatched, float64(len(jobs)), nil)
			for _, j := range jobs {
				if !j.StartTime.IsZero() {
					e.reg.Set(MJobRuntimeSeconds, now.Sub(j.StartTime).Seconds(),
						map[string]string{"namespace": j.Namespace, "job": j.Name})
				}
				if f, ok := classify.ClassifyJob(j, e.cfg.Thresholds, now); ok {
					send(ctx, findings, findingMsg{f: f, at: now})
				}
			}
		})
	}()

	// Processor: single owner of the de-dup table.
	procDone := make(chan struct{})
	go func() {
		defer close(procDone)
		e.process(ctx, findings)
	}()

	// Close findings once pollers stop, so the processor drains and exits.
	wg.Wait()
	close(findings)
	<-procDone
}

// pollLoop runs fn immediately, then on every tick until ctx is done.
func (e *Engine) pollLoop(ctx context.Context, sourceName string, fn func(now time.Time)) {
	t := time.NewTicker(e.cfg.PollInterval)
	defer t.Stop()
	run := func() {
		fn(e.now())
		e.reg.Inc(MPollCyclesTotal, map[string]string{"source": sourceName})
	}
	run() // poll once up front rather than waiting a full interval
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			run()
		}
	}
}

// process consumes findings, de-duplicates ongoing conditions, updates metrics
// and emits alerts. It owns all mutable state, so it needs no locks.
func (e *Engine) process(ctx context.Context, findings <-chan findingMsg) {
	// active maps a condition key -> the category currently alerted, so we only
	// alert when a condition first appears or changes category, not on every
	// poll. seen tracks which keys appeared in the current sweep to expire
	// resolved conditions.
	active := map[string]classify.Category{}

	for msg := range findings {
		key := condKey(msg.f)
		prev, known := active[key]
		if known && prev == msg.f.Category {
			continue // same ongoing condition; suppress duplicate alert
		}
		active[key] = msg.f.Category
		e.reg.Set(MActiveConditions, float64(len(active)), nil)

		e.reg.Inc(MFailuresTotal, map[string]string{
			"category": string(msg.f.Category), "namespace": msg.f.Namespace,
		})
		if msg.f.Retryable {
			e.reg.Inc(MRetryRecsTotal, map[string]string{"category": string(msg.f.Category)})
		}
		e.reg.Inc(MAlertsTotal, map[string]string{"severity": string(msg.f.Severity)})

		if e.cfg.AlertSink != nil {
			e.cfg.AlertSink(toAlert(msg))
		}
	}
	_ = ctx
}

func condKey(f classify.Finding) string {
	return f.Kind + "/" + f.Namespace + "/" + f.Name + "/" + f.Container
}

func toAlert(msg findingMsg) Alert {
	f := msg.f
	return Alert{
		Time: msg.at, Kind: f.Kind, Namespace: f.Namespace, Name: f.Name,
		Container: f.Container, Role: string(f.Role), Category: f.Category,
		Severity: f.Severity, Retryable: f.Retryable,
		RetryRecommendation: f.RetryRecommendation, RunbookHint: f.RunbookHint,
		Summary: f.Summary,
	}
}

func send(ctx context.Context, ch chan<- findingMsg, m findingMsg) {
	select {
	case ch <- m:
	case <-ctx.Done():
	}
}

// JSONAlertSink returns an AlertSink that writes each alert as a JSON line.
func JSONAlertSink(w io.Writer) func(Alert) {
	enc := json.NewEncoder(w)
	var mu sync.Mutex
	return func(a Alert) {
		mu.Lock()
		defer mu.Unlock()
		_ = enc.Encode(a)
	}
}

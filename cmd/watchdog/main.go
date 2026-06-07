// Command watchdog runs the Kubernetes data-pipeline watchdog.
//
// By default it runs against the built-in simulator (no cluster required),
// prints categorized alerts with retry recommendations and runbook hints, and
// serves Prometheus metrics on /metrics. Point it at a real cluster by swapping
// the Source for a client-go-backed implementation (see internal/source).
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"pipeline-watchdog/internal/classify"
	"pipeline-watchdog/internal/source"
	"pipeline-watchdog/internal/watchdog"
)

func main() {
	var (
		pollInterval = flag.Duration("poll", 3*time.Second, "poll interval for pods and jobs")
		metricsAddr  = flag.String("metrics-addr", ":9090", "address to serve Prometheus /metrics on")
		runFor       = flag.Duration("duration", 0, "stop after this long (0 = run until Ctrl-C)")
		jsonOut      = flag.Bool("json", false, "emit alerts as JSON lines instead of formatted text")
		stuckAfter   = flag.Duration("stuck-job-after", 2*time.Hour, "flag still-active jobs older than this as stuck")
	)
	flag.Parse()

	src := source.NewSimulator()

	th := classify.DefaultThresholds()
	th.StuckJobAfter = *stuckAfter

	var sink func(watchdog.Alert)
	if *jsonOut {
		sink = watchdog.JSONAlertSink(os.Stdout)
	} else {
		sink = textSink(os.Stdout)
	}

	eng := watchdog.New(src, watchdog.Config{
		PollInterval: *pollInterval,
		Thresholds:   th,
		AlertSink:    sink,
	})

	// Serve metrics.
	mux := http.NewServeMux()
	mux.Handle("/metrics", eng.Registry().Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	srv := &http.Server{Addr: *metricsAddr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Fprintf(os.Stderr, "metrics server: %v\n", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *runFor > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *runFor)
		defer cancel()
	}

	fmt.Fprintf(os.Stderr, "watchdog: polling every %s, metrics on %s/metrics\n", *pollInterval, *metricsAddr)
	eng.Run(ctx)

	shutCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	fmt.Fprintln(os.Stderr, "watchdog: stopped")
}

// textSink prints alerts in a compact, human-readable, on-call-friendly form.
func textSink(w *os.File) func(watchdog.Alert) {
	icon := map[classify.Severity]string{
		classify.SevCritical: "CRIT", classify.SevMajor: "MAJR",
		classify.SevWarning: "WARN", classify.SevInfo: "INFO",
	}
	return func(a watchdog.Alert) {
		retry := "no-retry"
		if a.Retryable {
			retry = "retryable"
		}
		var b strings.Builder
		fmt.Fprintf(&b, "[%s] %-4s %-22s %s/%s",
			a.Time.Format("15:04:05"), icon[a.Severity], a.Category, a.Namespace, a.Name)
		if a.Container != "" {
			fmt.Fprintf(&b, " (%s)", a.Container)
		}
		fmt.Fprintf(&b, " [%s]\n", retry)
		fmt.Fprintf(&b, "       what:    %s\n", a.Summary)
		fmt.Fprintf(&b, "       retry:   %s\n", a.RetryRecommendation)
		fmt.Fprintf(&b, "       runbook: %s\n", a.RunbookHint)
		fmt.Fprint(w, b.String())
	}
}

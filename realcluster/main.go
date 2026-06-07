// Command watchdog-k8s runs the pipeline watchdog against a real Kubernetes
// cluster. It reuses the exact classifier, metrics and concurrent engine from
// the parent module; only the data Source changes (informers instead of the
// simulator).
//
//	# out-of-cluster (uses your kubeconfig)
//	go run . -namespace data-eng -stuck-job-after 1m
//
//	# in-cluster (as a Deployment): no -kubeconfig; InClusterConfig is used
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

	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"

	"pipeline-watchdog/internal/classify"
	"pipeline-watchdog/internal/watchdog"
)

func main() {
	var (
		kubeconfig   = flag.String("kubeconfig", "", "path to kubeconfig (empty = in-cluster, then default loading rules)")
		namespace    = flag.String("namespace", "", "namespace to watch (empty = all namespaces)")
		pollInterval = flag.Duration("poll", 5*time.Second, "poll interval (reads from the informer cache, not the API server)")
		metricsAddr  = flag.String("metrics-addr", ":9090", "address to serve Prometheus /metrics on")
		stuckAfter   = flag.Duration("stuck-job-after", 2*time.Hour, "flag still-active jobs older than this as stuck")
		jsonOut      = flag.Bool("json", false, "emit alerts as JSON lines instead of formatted text")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := restConfig(*kubeconfig)
	if err != nil {
		fatal("build rest config: %v", err)
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		fatal("kubernetes client: %v", err)
	}
	// Metrics client is optional; memory gauges are simply omitted without it.
	// Declared as the interface type so the "unavailable" case is a true nil
	// interface (not a non-nil interface wrapping a nil pointer).
	var mcs metricsclient.Interface
	if c, e := metricsclient.NewForConfig(cfg); e != nil {
		fmt.Fprintf(os.Stderr, "warning: metrics client unavailable, memory usage disabled: %v\n", e)
	} else {
		mcs = c
	}

	// Shared informers: one watch per resource, cache kept warm in the
	// background. Scope to a namespace if requested.
	var opts []informers.SharedInformerOption
	if *namespace != "" {
		opts = append(opts, informers.WithNamespace(*namespace))
	}
	factory := informers.NewSharedInformerFactoryWithOptions(clientset, 30*time.Second, opts...)
	podInformer := factory.Core().V1().Pods()
	jobInformer := factory.Batch().V1().Jobs()
	podInformer.Informer() // register so factory.Start() actually starts them
	jobInformer.Informer()

	factory.Start(ctx.Done())
	fmt.Fprintln(os.Stderr, "watchdog-k8s: syncing informer caches...")
	for typ, ok := range factory.WaitForCacheSync(ctx.Done()) {
		if !ok {
			fatal("failed to sync informer cache for %v", typ)
		}
	}
	fmt.Fprintln(os.Stderr, "watchdog-k8s: caches synced")

	src := NewRealSource(podInformer.Lister(), jobInformer.Lister(), mcs, *namespace)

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

	mux := http.NewServeMux()
	mux.Handle("/metrics", eng.Registry().Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	srv := &http.Server{Addr: *metricsAddr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Fprintf(os.Stderr, "metrics server: %v\n", err)
		}
	}()

	scope := *namespace
	if scope == "" {
		scope = "all namespaces"
	}
	fmt.Fprintf(os.Stderr, "watchdog-k8s: watching %s, polling every %s, metrics on %s/metrics\n",
		scope, *pollInterval, *metricsAddr)

	eng.Run(ctx)

	shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	fmt.Fprintln(os.Stderr, "watchdog-k8s: stopped")
}

// restConfig resolves cluster credentials: explicit kubeconfig, else in-cluster,
// else the default loading rules (KUBECONFIG env / ~/.kube/config).
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	if cfg, err := rest.InClusterConfig(); err == nil {
		return cfg, nil
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
}

// textSink prints alerts in a compact, on-call-friendly form.
func textSink(w *os.File) func(watchdog.Alert) {
	label := map[classify.Severity]string{
		classify.SevCritical: "CRIT", classify.SevMajor: "MAJR",
		classify.SevWarning: "WARN", classify.SevInfo: "INFO",
	}
	return func(a watchdog.Alert) {
		retry := "no-retry"
		if a.Retryable {
			retry = "retryable"
		}
		var b strings.Builder
		fmt.Fprintf(&b, "[%s] %-4s %-24s %s/%s", a.Time.Format("15:04:05"), label[a.Severity], a.Category, a.Namespace, a.Name)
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

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "watchdog-k8s: "+format+"\n", args...)
	os.Exit(1)
}

# Kubernetes Data Pipeline Watchdog

A Go monitoring service that watches Kubernetes Jobs, Pods, and Spark
driver/executor pods to detect failed batch runs, OOMKilled pods,
CrashLoopBackOff failures, and long-running data-pipeline jobs. It turns raw
cluster state into **alert-friendly output for Data SRE workflows**: each problem
is categorized and shipped with a retry recommendation and a lightweight runbook
hint, and everything is exposed as Prometheus metrics.

It ships with a built-in simulator, so you can run the whole thing locally with
**no Kubernetes cluster required**.

## Quick start

```bash
# Build (Go 1.22+). No external dependencies — standard library only.
go build -o watchdog ./cmd/watchdog

# Run the simulation for 30s, polling every 2s, metrics on :9090
./watchdog -poll 2s -duration 30s

# In another terminal, scrape the metrics
curl localhost:9090/metrics
```

Run `go test ./...` to execute the unit tests.

### Flags

| Flag | Default | Meaning |
|------|---------|---------|
| `-poll` | `3s` | Poll interval for pods and jobs |
| `-metrics-addr` | `:9090` | Address to serve Prometheus `/metrics` |
| `-duration` | `0` | Stop after this long (`0` = run until Ctrl-C) |
| `-json` | `false` | Emit alerts as JSON lines instead of formatted text |
| `-stuck-job-after` | `2h` | Flag still-active jobs older than this as stuck |

## What it detects

The classifier maps observed state to a category, a severity, a retry verdict and
operator guidance:

| Category | Trigger | Retryable? | Example runbook hint |
|----------|---------|-----------|----------------------|
| `OOMKilled` | terminated reason `OOMKilled` or exit `137` | yes, after raising memory | Compare peak RSS to limit; check data skew / unbounded `collect()` |
| `CrashLoopBackOff` | container waiting in `CrashLoopBackOff` | no — fix first | Inspect `--previous` logs, recent config/secret changes |
| `ImagePullBackOff` | waiting `ImagePullBackOff` / `ErrImagePull` | yes, after fixing image ref | Bad tag / digest / expired registry creds |
| `ReadinessProbeFailure` | Running but never Ready | no | Wrong probe path/port or too-short `initialDelaySeconds` |
| `NonZeroExit` | terminated `Error` / non-zero exit | yes, once | Distinguish transient vs deterministic failure |
| `JobBackoffLimitExceeded` | Job failed past `backoffLimit` | yes, after root cause | Triage a failed pod's logs, fix, resubmit |
| `StuckJob` | active Job older than threshold | no | Hung stage / data growth; set `activeDeadlineSeconds` |

Severity is **role-aware**: a failure on a Spark *driver* escalates to critical
(it tears down the whole application), and executor OOMs carry Spark-specific
sizing advice.

### Sample alert

```
[20:01:22] CRIT OOMKilled              data-eng/spark-exec-sessionize-3 (executor) [retryable]
       what:    container "executor" OOMKilled (exit 137), restarts=1, mem 2GiB/2GiB
       retry:   Retry only after raising memory: bump the container's memory limit/request ~50%
                (and spark.executor.memoryOverhead for Spark). A blind retry will OOM again. ...
       runbook: Memory pressure: the container exceeded its memory limit and was SIGKILLed (exit 137).
                Compare peak RSS to the limit, check for skewed partitions or an unbounded collect()...
```

## Architecture

```
                 ┌──────────────┐
   Source  ◄──── │ pod poller   │ ──┐
 (interface)     └──────────────┘   │   findings        ┌───────────┐
                 ┌──────────────┐   ├── channel ──────► │ processor │ ──► metrics
                 │ job poller   │ ──┘                    │ (dedup)   │ ──► alert sink
                 └──────────────┘                        └───────────┘
```

Concurrency is the core of the design and maps directly to the resume bullets:

- **Goroutines** — independent pod and job pollers tick on their own intervals.
- **Channels** — both pollers fan their findings into one buffered channel; a
  single processor goroutine consumes it. Because the processor is the *sole
  owner* of the de-duplication table and metrics writes, that state needs no
  locks.
- **`context` cancellation** — a single `ctx` propagates shutdown to every
  goroutine; a `sync.WaitGroup` makes `Run` block until they've drained cleanly.
- **Alert de-duplication** — an ongoing condition (e.g. a pod stuck in
  CrashLoopBackOff across many polls) fires **once**, not on every cycle. A new
  alert is emitted only when a condition first appears or changes category.

### Packages

| Package | Responsibility |
|---------|----------------|
| `internal/model` | Minimal projection of Pods/Jobs/containers — no client-go dependency |
| `internal/source` | `Source` interface + deterministic `Simulator` |
| `internal/classify` | Failure categorization, retry verdicts, runbook hints, thresholds |
| `internal/metrics` | Dependency-free Prometheus text-exposition registry |
| `internal/watchdog` | Concurrent engine (pollers, processor, dedup, metrics) |
| `cmd/watchdog` | CLI: wires the simulator, serves `/metrics`, prints alerts |

## Metrics

Served at `/metrics` in Prometheus text format:

| Metric | Type | Labels |
|--------|------|--------|
| `watchdog_failures_total` | counter | `category`, `namespace` |
| `watchdog_retry_recommendations_total` | counter | `category` |
| `watchdog_alerts_emitted_total` | counter | `severity` |
| `watchdog_poll_cycles_total` | counter | `source` |
| `watchdog_active_conditions` | gauge | — |
| `watchdog_pods_watched` / `watchdog_jobs_watched` | gauge | — |
| `watchdog_pod_runtime_seconds` | gauge | `namespace`, `pod` |
| `watchdog_job_runtime_seconds` | gauge | `namespace`, `job` |
| `watchdog_container_memory_usage_bytes` | gauge | `namespace`, `pod`, `container` |
| `watchdog_container_memory_limit_bytes` | gauge | `namespace`, `pod`, `container` |
| `watchdog_container_restarts_total` | gauge | `namespace`, `pod`, `container` |

## Connecting to a real cluster

The engine depends only on the `source.Source` interface, so swapping the
simulator for a live cluster is a drop-in change — nothing in the classifier,
metrics, or engine changes:

```go
type Source interface {
    PollPods(ctx context.Context) ([]model.PodSnapshot, error)
    PollJobs(ctx context.Context) ([]model.JobSnapshot, error)
}
```

This adapter is **implemented** in the `realcluster/` module: `RealSource`
backs the calls with **client-go shared informers / listers** rather than naive
polling. A single watch connection per resource keeps a local cache warm, and
`PollPods`/`PollJobs` read from the lister (`podLister.List(...)`) and map
`corev1.Pod` / `batchv1.Job` onto the `model` structs. That keeps API-server
load flat as the cluster grows, instead of issuing N list calls per interval.
Container memory usage comes from the metrics API (`metrics.k8s.io`).

`realcluster/` is a **separate Go module** (with `replace pipeline-watchdog =>
../`), so all the client-go dependencies live there and the simulator module
above stays dependency-free.

### Run it on a local cluster (kind)

Requires Docker, [`kind`](https://kind.sigs.k8s.io/), and `kubectl`.

```bash
# 1. Create a throwaway cluster and deploy chaos workloads that reproduce
#    OOMKilled, CrashLoopBackOff, ImagePullBackOff and a stuck Job.
./deploy/kind-setup.sh
#    (use  WITH_METRICS=1 ./deploy/kind-setup.sh  to also install metrics-server)

# 2. Run the watchdog out-of-cluster against it.
cd realcluster
go mod tidy        # first run only: resolves client-go (needs internet)
go run . -namespace data-eng -stuck-job-after 30s

# 3. In another terminal, watch the workloads and scrape metrics.
kubectl get pods,jobs -n data-eng -w
curl localhost:9090/metrics

# 4. Tear down.
kind delete cluster --name watchdog-demo
```

### Run it in-cluster (Deployment)

```bash
(cd realcluster && go mod tidy)                 # generate go.sum once
docker build -t pipeline-watchdog:latest -f deploy/Dockerfile .
kind load docker-image pipeline-watchdog:latest --name watchdog-demo
kubectl apply -f deploy/watchdog.yaml           # SA + read-only RBAC + Deployment + Service
kubectl -n watchdog logs deploy/pipeline-watchdog -f
kubectl -n watchdog port-forward deploy/pipeline-watchdog 9090:9090
```

The `realcluster` code reuses the **exact** classifier, metrics and concurrent
engine from the parent module; only the data `Source` changes (informers instead
of the simulator), out-of-cluster (kubeconfig) or in-cluster (`InClusterConfig`)
selected automatically.

> Note: the `realcluster` module isn't compiled in this repo's offline CI/build
> (the simulator module is dependency-free by design). Run `go build ./...`
> inside `realcluster/` after `go mod tidy` on a machine with module access for
> the first compile.

## Design notes / trade-offs

- **No third-party dependencies.** The Prometheus exposition format is
  implemented by hand so the project builds with only the standard library. A
  production build would substitute `prometheus/client_golang` and `client-go`.
- **The simulator is deterministic.** Snapshots are pure functions of elapsed
  time, so failure conditions emerge on a predictable schedule (e.g. the Spark
  executor OOMs ~4s in) — handy for demos and for pinning exact state in tests
  via an injected clock.
- **Stateless classification, stateful alerting.** Classification is a pure
  function of a single snapshot; the only mutable state is the engine's
  de-duplication table, owned by one goroutine.
```

// Package classify turns raw pod/job snapshots into actionable findings:
// a failure category, a severity, whether a retry is sensible, a concrete retry
// recommendation and a lightweight runbook hint. This is the "operational
// intelligence" layer that distinguishes the watchdog from a raw metrics scrape.
package classify

import (
	"fmt"
	"time"

	"pipeline-watchdog/internal/model"
)

// Category is a coarse classification of a failure or risk condition.
type Category string

const (
	CatHealthy           Category = "Healthy"
	CatOOMKilled         Category = "OOMKilled"
	CatCrashLoopBackOff  Category = "CrashLoopBackOff"
	CatImagePullBackOff  Category = "ImagePullBackOff"
	CatReadinessProbe    Category = "ReadinessProbeFailure"
	CatNonZeroExit       Category = "NonZeroExit"
	CatJobBackoffExpired Category = "JobBackoffLimitExceeded"
	CatStuckJob          Category = "StuckJob"
)

// Severity ranks how much a finding should worry an on-call engineer.
type Severity string

const (
	SevInfo     Severity = "info"
	SevWarning  Severity = "warning"
	SevMajor    Severity = "major"
	SevCritical Severity = "critical"
)

// Finding is the verdict for one object (or container).
type Finding struct {
	Kind      string // "pod" or "job"
	Namespace string
	Name      string
	Container string // empty for job-level findings
	Role      model.Role
	Category  Category
	Severity  Severity
	Retryable bool
	// RetryRecommendation tells the operator whether/how to re-run the work.
	RetryRecommendation string
	// RunbookHint is a short, copy-pasteable triage note for the category.
	RunbookHint string
	// Summary is a one-line human description with the key evidence.
	Summary string
}

// Thresholds tune the risk heuristics.
type Thresholds struct {
	// StuckJobAfter is how long a still-active Job may run before it is flagged
	// as stuck / long-running.
	StuckJobAfter time.Duration
	// CrashLoopRestarts is the restart count above which a waiting container is
	// treated as a hard CrashLoopBackOff rather than a transient restart.
	CrashLoopRestarts int32
}

// DefaultThresholds returns sensible defaults for a batch/data workload.
func DefaultThresholds() Thresholds {
	return Thresholds{
		StuckJobAfter:     2 * time.Hour,
		CrashLoopRestarts: 3,
	}
}

// ClassifyPod returns one finding per problematic container. A healthy pod
// yields no findings (callers treat "no findings" as healthy).
func ClassifyPod(p model.PodSnapshot, _ Thresholds, _ time.Time) []Finding {
	var out []Finding
	for _, c := range p.Containers {
		if f, ok := classifyContainer(p, c); ok {
			out = append(out, f)
		}
	}
	return out
}

func classifyContainer(p model.PodSnapshot, c model.ContainerStatus) (Finding, bool) {
	base := Finding{
		Kind: "pod", Namespace: p.Namespace, Name: p.Name,
		Container: c.Name, Role: p.Role,
	}

	switch {
	// OOMKilled: SIGKILL on memory limit. exit 137 == 128+9 (SIGKILL).
	case c.TerminatedReason == "OOMKilled" || c.ExitCode == 137:
		base.Category = CatOOMKilled
		base.Severity = SevCritical
		base.Retryable = true
		base.RetryRecommendation = "Retry only after raising memory: bump the container's memory limit/request ~50% (and spark.executor.memoryOverhead for Spark). A blind retry will OOM again."
		base.RunbookHint = "Memory pressure: the container exceeded its memory limit and was SIGKILLed (exit 137). Compare peak RSS to the limit, check for skewed partitions or an unbounded collect()/toPandas(), and right-size memory."
		base.Summary = fmt.Sprintf("container %q OOMKilled (exit 137), restarts=%d, mem %s/%s",
			c.Name, c.RestartCount, humanBytes(c.MemoryUsageBytes), humanBytes(c.MemoryLimitBytes))
		return roleAdjust(base, p), true

	// CrashLoopBackOff: kubelet is already backing off restarts; a manual
	// re-run won't help until the root cause is fixed.
	case c.WaitingReason == "CrashLoopBackOff":
		base.Category = CatCrashLoopBackOff
		base.Severity = SevCritical
		base.Retryable = false
		base.RetryRecommendation = "Do not re-run yet: the kubelet is already restarting it and backing off. Fix the crash first, then redeploy."
		base.RunbookHint = "CrashLoopBackOff: container keeps exiting on startup. Inspect previous-instance logs (kubectl logs --previous), recent config/secret changes, failing migrations, or a missing dependency."
		base.Summary = fmt.Sprintf("container %q in CrashLoopBackOff, restarts=%d, lastExit=%d",
			c.Name, c.RestartCount, c.ExitCode)
		return roleAdjust(base, p), true

	// Bad image deploy.
	case c.WaitingReason == "ImagePullBackOff" || c.WaitingReason == "ErrImagePull":
		base.Category = CatImagePullBackOff
		base.Severity = SevCritical
		base.Retryable = true
		base.RetryRecommendation = "Retry after fixing the image reference: verify the tag exists, the registry path is correct, and imagePullSecrets are valid/unexpired."
		base.RunbookHint = "Bad image deploy: the image can't be pulled. Most often a typo in the tag, a non-existent digest, or expired registry credentials. The pod will never start until the reference is fixed."
		base.Summary = fmt.Sprintf("container %q cannot pull image (%s)", c.Name, c.WaitingReason)
		return roleAdjust(base, p), true

	// Misconfigured readiness probe: Running but never Ready.
	case p.Phase == model.PodRunning && c.ProbeFailing && c.WaitingReason == "" && c.TerminatedReason == "":
		base.Category = CatReadinessProbe
		base.Severity = SevMajor
		base.Retryable = false
		base.RetryRecommendation = "No retry needed: the process is up but failing its readiness probe. Fix the probe or the warm-up, don't restart blindly."
		base.RunbookHint = "Misconfigured readiness probe: container runs but never reports Ready, so it gets no traffic / blocks rollout. Check the probe path, port and initialDelaySeconds — the app may need a longer warm-up or the probe targets the wrong endpoint."
		base.Summary = fmt.Sprintf("container %q Running but never Ready (readiness probe failing)", c.Name)
		return roleAdjust(base, p), true

	// Generic non-zero exit / Error termination.
	case c.TerminatedReason == "Error" || (c.ExitCode != 0 && c.ExitCode != 143 && c.TerminatedReason != "" && c.TerminatedReason != "Completed"):
		base.Category = CatNonZeroExit
		base.Severity = SevMajor
		base.Retryable = true
		base.RetryRecommendation = "Retry once: if it was transient (dependency timeout, network blip) it'll pass. If it recurs deterministically, treat it as a code or data bug, not flakiness."
		base.RunbookHint = "Non-zero exit: inspect application logs and the exit code. Distinguish transient causes (downstream timeout, throttling) from deterministic ones (assertion, bad input partition)."
		base.Summary = fmt.Sprintf("container %q exited non-zero (code=%d, reason=%s)", c.Name, c.ExitCode, c.TerminatedReason)
		return roleAdjust(base, p), true
	}

	return Finding{}, false
}

// roleAdjust sharpens severity and messaging based on the pod's pipeline role.
func roleAdjust(f Finding, p model.PodSnapshot) Finding {
	switch p.Role {
	case model.RoleDriver:
		// A driver failure tears down the whole Spark application.
		if f.Severity != SevCritical {
			f.Severity = SevCritical
		}
		f.Summary += " [Spark driver — failure fails the whole application]"
	case model.RoleExecutor:
		if f.Category == CatOOMKilled {
			f.RetryRecommendation += " Spark may retry the task on another executor, but repeated executor OOM means under-provisioned executors or data skew — fix sizing, not just retries."
		}
	}
	return f
}

// ClassifyJob inspects a batch Job and returns a finding if it is failed,
// stuck, or otherwise risky. Healthy/complete jobs return ok=false.
func ClassifyJob(j model.JobSnapshot, t Thresholds, now time.Time) (Finding, bool) {
	base := Finding{
		Kind: "job", Namespace: j.Namespace, Name: j.Name, Role: model.RoleJobPod,
	}

	// Failed and out of retries.
	if j.Status == model.JobFailed || j.Failed > j.BackoffLimit {
		base.Category = CatJobBackoffExpired
		base.Severity = SevCritical
		base.Retryable = true
		base.RetryRecommendation = fmt.Sprintf("Re-submit only after root-causing the pod failures: the Job exhausted its backoffLimit (%d) with %d failed pods. Re-running unchanged will just fail again.", j.BackoffLimit, j.Failed)
		base.RunbookHint = "Batch job failed permanently: backoffLimit exhausted. The failed pods carry the real cause (often the same OOM/crash). Triage one failed pod's logs, fix, then resubmit."
		base.Summary = fmt.Sprintf("job failed: %d failed pods, backoffLimit=%d", j.Failed, j.BackoffLimit)
		return base, true
	}

	// Active but running far longer than expected.
	if j.Active > 0 && j.Succeeded < j.Completions && j.Age(now) > t.StuckJobAfter {
		base.Category = CatStuckJob
		base.Severity = SevMajor
		base.Retryable = false
		base.RetryRecommendation = fmt.Sprintf("Don't blindly kill/retry: the job has run %s (expected < %s). Investigate the stalled stage first; consider setting activeDeadlineSeconds so future runs fail fast.", round(j.Age(now)), round(t.StuckJobAfter))
		base.RunbookHint = "Long-running pipeline job: exceeds expected runtime. Could be data-volume growth, a hung Spark stage, or resource starvation. Check the Spark UI / pod logs for a stalled stage and set activeDeadlineSeconds to bound runtime."
		base.Summary = fmt.Sprintf("job stuck/long-running: active=%d, age=%s (> %s)", j.Active, round(j.Age(now)), round(t.StuckJobAfter))
		return base, true
	}

	return Finding{}, false
}

func round(d time.Duration) time.Duration { return d.Round(time.Second) }

func humanBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%dB", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.0f%ciB", float64(b)/float64(div), "KMGTPE"[exp])
}

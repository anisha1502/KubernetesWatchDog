// Package model defines the cluster objects the watchdog observes.
//
// These types are a deliberately small projection of the Kubernetes API: just
// the fields the watchdog needs to detect failed batch runs, OOMKills,
// CrashLoopBackOff and stuck pipeline jobs. Keeping the model independent of
// client-go means the rest of the codebase (classifier, metrics, engine) has no
// Kubernetes dependency and is trivially unit-testable. A real adapter maps
// corev1.Pod / batchv1.Job onto these structs.
package model

import "time"

// Phase mirrors the high-level lifecycle phase of a pod.
type Phase string

const (
	PodPending   Phase = "Pending"
	PodRunning   Phase = "Running"
	PodSucceeded Phase = "Succeeded"
	PodFailed    Phase = "Failed"
	PodUnknown   Phase = "Unknown"
)

// Role describes what a pod is doing in a data pipeline. The watchdog uses this
// to tune severity (a failed Spark driver kills the whole application, whereas a
// single failed executor is often recoverable).
type Role string

const (
	RoleGeneric  Role = "generic"
	RoleJobPod   Role = "job-pod"
	RoleDriver   Role = "spark-driver"
	RoleExecutor Role = "spark-executor"
)

// ContainerStatus is the subset of a container's status the watchdog inspects.
//
// In Kubernetes a container is in exactly one of three states (waiting,
// running, terminated). We flatten that into reason strings plus an exit code,
// which is all the classifier needs.
type ContainerStatus struct {
	Name         string
	RestartCount int32

	// WaitingReason is set when the container is waiting, e.g.
	// "CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull".
	WaitingReason string
	// TerminatedReason is set when the container last terminated, e.g.
	// "OOMKilled", "Error", "Completed".
	TerminatedReason string
	// ExitCode of the last termination. 137 == SIGKILL (typically OOM),
	// 143 == SIGTERM, 0 == clean exit.
	ExitCode int32

	// Ready reflects the latest readiness-probe result.
	Ready bool
	// ProbeFailing is true when the container is Running but its readiness
	// probe has been failing (used to flag misconfigured probes).
	ProbeFailing bool

	// Resource accounting, surfaced as Prometheus gauges.
	MemoryUsageBytes int64
	MemoryLimitBytes int64
}

// PodSnapshot is a point-in-time view of a pod.
type PodSnapshot struct {
	Namespace  string
	Name       string
	Phase      Phase
	Role       Role
	StartTime  time.Time
	Containers []ContainerStatus
	Labels     map[string]string
}

// Age returns how long the pod has been running as of now.
func (p PodSnapshot) Age(now time.Time) time.Duration {
	if p.StartTime.IsZero() {
		return 0
	}
	return now.Sub(p.StartTime)
}

// JobStatus is the terminal/active state of a batch Job.
type JobStatus string

const (
	JobRunning  JobStatus = "Running"
	JobComplete JobStatus = "Complete"
	JobFailed   JobStatus = "Failed"
)

// JobSnapshot is a point-in-time view of a batch/v1 Job.
type JobSnapshot struct {
	Namespace string
	Name      string
	Status    JobStatus
	StartTime time.Time

	Active    int32 // running pods
	Succeeded int32 // pods that completed successfully
	Failed    int32 // pods that terminated with failure

	Completions  int32 // desired successful completions (.spec.completions)
	BackoffLimit int32 // .spec.backoffLimit
}

// Age returns how long the job has been running as of now.
func (j JobSnapshot) Age(now time.Time) time.Duration {
	if j.StartTime.IsZero() {
		return 0
	}
	return now.Sub(j.StartTime)
}

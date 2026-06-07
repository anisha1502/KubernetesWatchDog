package main

import (
	"context"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"

	"pipeline-watchdog/internal/model"
)

// RealSource implements source.Source against a live cluster.
//
// Reads are served from informer-backed listers (a warm local cache kept in
// sync by a single watch per resource), so PollPods/PollJobs do NOT hit the API
// server on every cycle — they read from memory. Container memory usage comes
// from the metrics.k8s.io API (metrics-server); if that API is unavailable the
// adapter degrades gracefully and simply omits usage gauges.
type RealSource struct {
	podLister corelisters.PodLister
	jobLister batchlisters.JobLister
	metrics   metricsclient.Interface // may be nil if metrics-server is absent
	namespace string                  // "" means all namespaces
}

// NewRealSource builds the adapter from informer listers and an optional metrics
// client. namespace == "" watches the whole cluster.
func NewRealSource(pods corelisters.PodLister, jobs batchlisters.JobLister, metrics metricsclient.Interface, namespace string) *RealSource {
	return &RealSource{podLister: pods, jobLister: jobs, metrics: metrics, namespace: namespace}
}

// PollPods lists pods from the informer cache and maps them to model snapshots.
func (s *RealSource) PollPods(ctx context.Context) ([]model.PodSnapshot, error) {
	var (
		pods []*corev1.Pod
		err  error
	)
	if s.namespace == "" {
		pods, err = s.podLister.List(labels.Everything())
	} else {
		pods, err = s.podLister.Pods(s.namespace).List(labels.Everything())
	}
	if err != nil {
		return nil, err
	}

	usage := s.memoryUsage(ctx) // map["ns/pod/container"] -> bytes (best effort)

	out := make([]model.PodSnapshot, 0, len(pods))
	for _, p := range pods {
		out = append(out, mapPod(p, usage))
	}
	return out, nil
}

// PollJobs lists jobs from the informer cache and maps them to model snapshots.
func (s *RealSource) PollJobs(_ context.Context) ([]model.JobSnapshot, error) {
	var (
		jobs []*batchv1.Job
		err  error
	)
	if s.namespace == "" {
		jobs, err = s.jobLister.List(labels.Everything())
	} else {
		jobs, err = s.jobLister.Jobs(s.namespace).List(labels.Everything())
	}
	if err != nil {
		return nil, err
	}
	out := make([]model.JobSnapshot, 0, len(jobs))
	for _, j := range jobs {
		out = append(out, mapJob(j))
	}
	return out, nil
}

// memoryUsage queries metrics-server for per-container memory. Errors are
// swallowed (returns nil) so a cluster without metrics-server still works.
func (s *RealSource) memoryUsage(ctx context.Context) map[string]int64 {
	if s.metrics == nil {
		return nil
	}
	list, err := s.metrics.MetricsV1beta1().PodMetricses(s.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil
	}
	usage := make(map[string]int64, len(list.Items))
	for _, pm := range list.Items {
		for _, c := range pm.Containers {
			if mem, ok := c.Usage[corev1.ResourceMemory]; ok {
				usage[pm.Namespace+"/"+pm.Name+"/"+c.Name] = mem.Value()
			}
		}
	}
	return usage
}

// --- mapping helpers: Kubernetes API objects -> watchdog model ---

func mapPod(p *corev1.Pod, usage map[string]int64) model.PodSnapshot {
	snap := model.PodSnapshot{
		Namespace: p.Namespace,
		Name:      p.Name,
		Phase:     model.Phase(p.Status.Phase),
		Role:      podRole(p),
		Labels:    p.Labels,
	}
	if p.Status.StartTime != nil {
		snap.StartTime = p.Status.StartTime.Time
	}

	// Memory limits come from the spec; index by container name.
	limits := map[string]int64{}
	for _, c := range p.Spec.Containers {
		if q, ok := c.Resources.Limits[corev1.ResourceMemory]; ok {
			limits[c.Name] = q.Value()
		}
	}

	for _, cs := range p.Status.ContainerStatuses {
		mc := model.ContainerStatus{
			Name:         cs.Name,
			RestartCount: cs.RestartCount,
			Ready:        cs.Ready,
		}

		// Current waiting reason (e.g. CrashLoopBackOff, ImagePullBackOff).
		if cs.State.Waiting != nil {
			mc.WaitingReason = cs.State.Waiting.Reason
		}
		// Prefer the *last* termination: after a restart the current state is
		// often Running/Waiting again, but LastTerminationState retains the
		// OOMKilled reason / exit code we need to classify.
		if term := lastTermination(cs); term != nil {
			mc.TerminatedReason = term.Reason
			mc.ExitCode = term.ExitCode
		}

		// Approximate a failing readiness probe: container is up (Running) but
		// has never become Ready and isn't crash-looping.
		if cs.State.Running != nil && !cs.Ready && cs.RestartCount == 0 && mc.WaitingReason == "" {
			mc.ProbeFailing = true
		}

		mc.MemoryLimitBytes = limits[cs.Name]
		if usage != nil {
			mc.MemoryUsageBytes = usage[p.Namespace+"/"+p.Name+"/"+cs.Name]
		}
		snap.Containers = append(snap.Containers, mc)
	}
	return snap
}

// lastTermination returns the most informative terminated state for a container.
func lastTermination(cs corev1.ContainerStatus) *corev1.ContainerStateTerminated {
	if cs.State.Terminated != nil {
		return cs.State.Terminated
	}
	if cs.LastTerminationState.Terminated != nil {
		return cs.LastTerminationState.Terminated
	}
	return nil
}

// podRole infers a pipeline role from labels and owner references.
func podRole(p *corev1.Pod) model.Role {
	switch strings.ToLower(p.Labels["spark-role"]) {
	case "driver":
		return model.RoleDriver
	case "executor":
		return model.RoleExecutor
	}
	for _, ref := range p.OwnerReferences {
		if ref.Kind == "Job" {
			return model.RoleJobPod
		}
	}
	return model.RoleGeneric
}

func mapJob(j *batchv1.Job) model.JobSnapshot {
	snap := model.JobSnapshot{
		Namespace: j.Namespace,
		Name:      j.Name,
		Active:    j.Status.Active,
		Succeeded: j.Status.Succeeded,
		Failed:    j.Status.Failed,
		Status:    jobStatus(j),
	}
	if j.Status.StartTime != nil {
		snap.StartTime = j.Status.StartTime.Time
	}
	snap.Completions = 1
	if j.Spec.Completions != nil {
		snap.Completions = *j.Spec.Completions
	}
	snap.BackoffLimit = 6 // Kubernetes default
	if j.Spec.BackoffLimit != nil {
		snap.BackoffLimit = *j.Spec.BackoffLimit
	}
	return snap
}

func jobStatus(j *batchv1.Job) model.JobStatus {
	for _, c := range j.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case batchv1.JobComplete:
			return model.JobComplete
		case batchv1.JobFailed:
			return model.JobFailed
		}
	}
	return model.JobRunning
}

// Package source abstracts where the watchdog gets its cluster data from.
//
// The engine depends only on the Source interface, so the fake simulator used
// for local runs and a production client-go adapter are drop-in interchangeable.
package source

import (
	"context"

	"pipeline-watchdog/internal/model"
)

// Source supplies point-in-time snapshots of pods and jobs.
//
// A production implementation would back these calls with shared informers /
// listers (client-go) rather than hitting the API server on every poll:
//
//	func (s *K8sSource) PollPods(ctx context.Context) ([]model.PodSnapshot, error) {
//	    pods, err := s.podLister.List(labels.Everything())
//	    ...map corev1.Pod -> model.PodSnapshot...
//	}
//
// Using a lister means reads are served from a local cache kept warm by a single
// watch connection, instead of N polling requests — the scalable choice for a
// cluster-wide watchdog.
type Source interface {
	// PollPods returns the current set of pods in scope.
	PollPods(ctx context.Context) ([]model.PodSnapshot, error)
	// PollJobs returns the current set of batch jobs in scope.
	PollJobs(ctx context.Context) ([]model.JobSnapshot, error)
}

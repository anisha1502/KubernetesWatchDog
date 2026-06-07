package source

import (
	"context"
	"time"

	"pipeline-watchdog/internal/model"
)

// Simulator is a deterministic, in-memory Source that fabricates a realistic
// data-pipeline workload: healthy jobs, an OOMKilled Spark executor, a
// CrashLoopBackOff service, a bad image deploy, a misconfigured readiness probe,
// a stuck long-running job and a job that has exhausted its backoff limit.
//
// Snapshots are pure functions of elapsed time since Start, so the same wall
// clock always yields the same cluster state. Tests inject a fixed clock to pin
// "elapsed" to an exact value; the demo binary uses the real clock so conditions
// emerge a few seconds apart and you can watch state transitions (and alert
// de-duplication) happen live.
type Simulator struct {
	start time.Time
	now   func() time.Time
}

// NewSimulator returns a Simulator anchored at the current time.
func NewSimulator() *Simulator {
	now := time.Now()
	return &Simulator{start: now, now: time.Now}
}

// NewSimulatorAt returns a Simulator with an explicit start and clock, for tests.
func NewSimulatorAt(start time.Time, clock func() time.Time) *Simulator {
	return &Simulator{start: start, now: clock}
}

func (s *Simulator) elapsed() time.Duration { return s.now().Sub(s.start) }

const mib = 1 << 20

// PollPods implements Source.
func (s *Simulator) PollPods(ctx context.Context) ([]model.PodSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := s.now()
	e := s.elapsed()
	es := e.Seconds()

	pods := []model.PodSnapshot{
		// 1. Healthy ETL job pod: brief Pending, then steady Running.
		{
			Namespace: "data-eng", Name: "etl-orders-healthy", Role: model.RoleJobPod,
			Phase:     phaseAfter(es, 2),
			StartTime: now.Add(-e),
			Labels:    map[string]string{"app": "etl-orders"},
			Containers: []model.ContainerStatus{{
				Name: "etl", Ready: es >= 2, RestartCount: 0,
				TerminatedReason: "", ExitCode: 0,
				MemoryUsageBytes: 210 * mib, MemoryLimitBytes: 512 * mib,
			}},
		},

		// 2. Spark executor that runs fine for a few seconds, then gets
		//    OOMKilled (exit 137) with restarts climbing — memory pressure.
		{
			Namespace: "data-eng", Name: "spark-exec-sessionize-3", Role: model.RoleExecutor,
			Phase:      oomPhase(es, 4),
			StartTime:  now.Add(-e),
			Labels:     map[string]string{"app": "sessionize", "spark-role": "executor"},
			Containers: []model.ContainerStatus{oomContainer(es, 4)},
		},

		// 3. Service stuck in CrashLoopBackOff, restart count rising.
		{
			Namespace: "platform", Name: "feature-api-7c9", Role: model.RoleGeneric,
			Phase:     model.PodRunning,
			StartTime: now.Add(-e),
			Labels:    map[string]string{"app": "feature-api"},
			Containers: []model.ContainerStatus{{
				Name: "api", Ready: false,
				WaitingReason: "CrashLoopBackOff",
				ExitCode:      1, TerminatedReason: "Error",
				RestartCount:     int32(3 + int(es)/3),
				MemoryUsageBytes: 90 * mib, MemoryLimitBytes: 256 * mib,
			}},
		},

		// 4. Bad image deploy: ImagePullBackOff from the start.
		{
			Namespace: "data-eng", Name: "ingest-clickstream-x12", Role: model.RoleJobPod,
			Phase:     model.PodPending,
			StartTime: now.Add(-e),
			Labels:    map[string]string{"app": "ingest-clickstream"},
			Containers: []model.ContainerStatus{{
				Name: "ingest", Ready: false,
				WaitingReason: "ImagePullBackOff", RestartCount: 0,
			}},
		},

		// 5. Spark driver that is Running but never becomes Ready: a
		//    misconfigured readiness probe.
		{
			Namespace: "data-eng", Name: "spark-driver-recommender", Role: model.RoleDriver,
			Phase:     model.PodRunning,
			StartTime: now.Add(-e),
			Labels:    map[string]string{"app": "recommender", "spark-role": "driver"},
			Containers: []model.ContainerStatus{{
				Name: "driver", Ready: false, ProbeFailing: true, RestartCount: 0,
				MemoryUsageBytes: 1200 * mib, MemoryLimitBytes: 4096 * mib,
			}},
		},

		// 6. Healthy executor for the recommender app.
		{
			Namespace: "data-eng", Name: "spark-exec-recommender-1", Role: model.RoleExecutor,
			Phase:     model.PodRunning,
			StartTime: now.Add(-e),
			Labels:    map[string]string{"app": "recommender", "spark-role": "executor"},
			Containers: []model.ContainerStatus{{
				Name: "executor", Ready: true, RestartCount: 0,
				MemoryUsageBytes: 1500 * mib, MemoryLimitBytes: 4096 * mib,
			}},
		},
	}
	return pods, nil
}

// PollJobs implements Source.
func (s *Simulator) PollJobs(ctx context.Context) ([]model.JobSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := s.now()
	e := s.elapsed()

	jobs := []model.JobSnapshot{
		// 1. Long-running / stuck nightly job: started 3h ago, still active.
		{
			Namespace: "data-eng", Name: "nightly-aggregation", Status: model.JobRunning,
			StartTime: now.Add(-3 * time.Hour),
			Active:    1, Succeeded: 0, Failed: 0,
			Completions: 1, BackoffLimit: 3,
		},
		// 2. Job that exhausted its backoff limit (4 failures, limit 3).
		{
			Namespace: "data-eng", Name: "hourly-rollup", Status: model.JobFailed,
			StartTime: now.Add(-20 * time.Minute),
			Active:    0, Succeeded: 0, Failed: 4,
			Completions: 1, BackoffLimit: 3,
		},
		// 3. Healthy short job that completes.
		{
			Namespace: "data-eng", Name: "dim-customer-load", Status: jobStatusAfter(e, 5*time.Second),
			StartTime: now.Add(-e),
			Active:    activeAfter(e, 5*time.Second), Succeeded: succeededAfter(e, 5*time.Second), Failed: 0,
			Completions: 1, BackoffLimit: 3,
		},
	}
	return jobs, nil
}

// --- small helpers that make conditions emerge over elapsed time ---

func phaseAfter(es, threshold float64) model.Phase {
	if es < threshold {
		return model.PodPending
	}
	return model.PodRunning
}

func oomPhase(es, threshold float64) model.Phase {
	if es < threshold {
		return model.PodRunning
	}
	return model.PodRunning // stays Running while kubelet restarts it after OOM
}

func oomContainer(es, threshold float64) model.ContainerStatus {
	limit := int64(2048 * mib)
	if es < threshold {
		// Healthy but memory climbing toward the limit.
		return model.ContainerStatus{
			Name: "executor", Ready: true, RestartCount: 0,
			MemoryUsageBytes: int64((1200 + es*150) * mib), MemoryLimitBytes: limit,
		}
	}
	// OOMKilled: SIGKILL exit code, restarts climbing.
	restarts := int32(1 + int(es-threshold)/3)
	return model.ContainerStatus{
		Name: "executor", Ready: false, RestartCount: restarts,
		TerminatedReason: "OOMKilled", ExitCode: 137,
		MemoryUsageBytes: limit, MemoryLimitBytes: limit,
	}
}

func jobStatusAfter(e, threshold time.Duration) model.JobStatus {
	if e < threshold {
		return model.JobRunning
	}
	return model.JobComplete
}

func activeAfter(e, threshold time.Duration) int32 {
	if e < threshold {
		return 1
	}
	return 0
}

func succeededAfter(e, threshold time.Duration) int32 {
	if e < threshold {
		return 0
	}
	return 1
}

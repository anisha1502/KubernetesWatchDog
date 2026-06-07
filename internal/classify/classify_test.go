package classify

import (
	"testing"
	"time"

	"pipeline-watchdog/internal/model"
)

func pod(role model.Role, c model.ContainerStatus, phase model.Phase) model.PodSnapshot {
	return model.PodSnapshot{
		Namespace: "ns", Name: "p", Role: role, Phase: phase,
		Containers: []model.ContainerStatus{c},
	}
}

func TestClassifyPod_Categories(t *testing.T) {
	now := time.Now()
	th := DefaultThresholds()

	tests := []struct {
		name      string
		pod       model.PodSnapshot
		wantCat   Category
		wantSev   Severity
		retryable bool
	}{
		{
			name:    "OOMKilled by reason",
			pod:     pod(model.RoleExecutor, model.ContainerStatus{Name: "x", TerminatedReason: "OOMKilled", ExitCode: 137, MemoryLimitBytes: 1, MemoryUsageBytes: 1}, model.PodRunning),
			wantCat: CatOOMKilled, wantSev: SevCritical, retryable: true,
		},
		{
			name:    "OOMKilled by exit137 only",
			pod:     pod(model.RoleGeneric, model.ContainerStatus{Name: "x", ExitCode: 137}, model.PodRunning),
			wantCat: CatOOMKilled, wantSev: SevCritical, retryable: true,
		},
		{
			name:    "CrashLoopBackOff",
			pod:     pod(model.RoleGeneric, model.ContainerStatus{Name: "x", WaitingReason: "CrashLoopBackOff", RestartCount: 7, ExitCode: 1}, model.PodRunning),
			wantCat: CatCrashLoopBackOff, wantSev: SevCritical, retryable: false,
		},
		{
			name:    "ImagePullBackOff",
			pod:     pod(model.RoleJobPod, model.ContainerStatus{Name: "x", WaitingReason: "ImagePullBackOff"}, model.PodPending),
			wantCat: CatImagePullBackOff, wantSev: SevCritical, retryable: true,
		},
		{
			name:    "ErrImagePull also classifies as image pull",
			pod:     pod(model.RoleJobPod, model.ContainerStatus{Name: "x", WaitingReason: "ErrImagePull"}, model.PodPending),
			wantCat: CatImagePullBackOff, wantSev: SevCritical, retryable: true,
		},
		{
			name:    "Readiness probe failing",
			pod:     pod(model.RoleGeneric, model.ContainerStatus{Name: "x", ProbeFailing: true, Ready: false}, model.PodRunning),
			wantCat: CatReadinessProbe, wantSev: SevMajor, retryable: false,
		},
		{
			name:    "Non-zero exit",
			pod:     pod(model.RoleGeneric, model.ContainerStatus{Name: "x", TerminatedReason: "Error", ExitCode: 2}, model.PodRunning),
			wantCat: CatNonZeroExit, wantSev: SevMajor, retryable: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyPod(tc.pod, th, now)
			if len(got) != 1 {
				t.Fatalf("expected 1 finding, got %d", len(got))
			}
			f := got[0]
			if f.Category != tc.wantCat {
				t.Errorf("category = %s, want %s", f.Category, tc.wantCat)
			}
			if f.Severity != tc.wantSev {
				t.Errorf("severity = %s, want %s", f.Severity, tc.wantSev)
			}
			if f.Retryable != tc.retryable {
				t.Errorf("retryable = %v, want %v", f.Retryable, tc.retryable)
			}
			if f.RunbookHint == "" || f.RetryRecommendation == "" || f.Summary == "" {
				t.Errorf("finding missing human guidance: %+v", f)
			}
		})
	}
}

func TestClassifyPod_HealthyHasNoFindings(t *testing.T) {
	p := pod(model.RoleExecutor, model.ContainerStatus{Name: "x", Ready: true, MemoryUsageBytes: 1, MemoryLimitBytes: 10}, model.PodRunning)
	if got := ClassifyPod(p, DefaultThresholds(), time.Now()); len(got) != 0 {
		t.Fatalf("healthy pod should yield no findings, got %d: %+v", len(got), got)
	}
}

func TestClassifyPod_DriverEscalatesSeverity(t *testing.T) {
	// A non-zero exit is normally Major; on a Spark driver it must escalate.
	p := pod(model.RoleDriver, model.ContainerStatus{Name: "driver", TerminatedReason: "Error", ExitCode: 2}, model.PodRunning)
	got := ClassifyPod(p, DefaultThresholds(), time.Now())
	if len(got) != 1 || got[0].Severity != SevCritical {
		t.Fatalf("driver failure should be critical, got %+v", got)
	}
}

func TestClassifyJob(t *testing.T) {
	now := time.Now()
	th := DefaultThresholds()

	t.Run("backoff exhausted", func(t *testing.T) {
		j := model.JobSnapshot{Namespace: "ns", Name: "j", Status: model.JobFailed, Failed: 4, BackoffLimit: 3, Completions: 1}
		f, ok := ClassifyJob(j, th, now)
		if !ok || f.Category != CatJobBackoffExpired || f.Severity != SevCritical {
			t.Fatalf("want critical backoff finding, got ok=%v f=%+v", ok, f)
		}
	})

	t.Run("stuck long-running", func(t *testing.T) {
		j := model.JobSnapshot{Namespace: "ns", Name: "j", Status: model.JobRunning, Active: 1, Completions: 1, BackoffLimit: 3, StartTime: now.Add(-3 * time.Hour)}
		f, ok := ClassifyJob(j, th, now)
		if !ok || f.Category != CatStuckJob {
			t.Fatalf("want stuck finding, got ok=%v f=%+v", ok, f)
		}
	})

	t.Run("young active job is healthy", func(t *testing.T) {
		j := model.JobSnapshot{Namespace: "ns", Name: "j", Status: model.JobRunning, Active: 1, Completions: 1, BackoffLimit: 3, StartTime: now.Add(-1 * time.Minute)}
		if _, ok := ClassifyJob(j, th, now); ok {
			t.Fatalf("young active job should not be flagged")
		}
	})

	t.Run("complete job is healthy", func(t *testing.T) {
		j := model.JobSnapshot{Namespace: "ns", Name: "j", Status: model.JobComplete, Succeeded: 1, Completions: 1, BackoffLimit: 3, StartTime: now.Add(-1 * time.Minute)}
		if _, ok := ClassifyJob(j, th, now); ok {
			t.Fatalf("completed job should not be flagged")
		}
	})
}

package watchdog

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"pipeline-watchdog/internal/classify"
	"pipeline-watchdog/internal/source"
)

// collector is a thread-safe AlertSink for assertions.
type collector struct {
	mu     sync.Mutex
	alerts []Alert
}

func (c *collector) sink(a Alert) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.alerts = append(c.alerts, a)
}

func (c *collector) snapshot() []Alert {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Alert, len(c.alerts))
	copy(out, c.alerts)
	return out
}

// runEngine drives the simulator (anchored 1h in the past so all failure
// conditions are already present) for many fast poll cycles and returns the
// collected alerts plus the metrics dump.
func runEngine(t *testing.T) ([]Alert, string) {
	t.Helper()
	start := time.Now().Add(-time.Hour)
	src := source.NewSimulatorAt(start, time.Now)

	c := &collector{}
	eng := New(src, Config{
		PollInterval: 10 * time.Millisecond,
		Thresholds:   classify.DefaultThresholds(),
		AlertSink:    c.sink,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	eng.Run(ctx) // blocks until ctx times out and goroutines drain

	return c.snapshot(), eng.Registry().Render()
}

func TestEngine_DetectsAllExpectedConditions(t *testing.T) {
	alerts, _ := runEngine(t)

	wantCats := map[classify.Category]bool{
		classify.CatOOMKilled:         false,
		classify.CatCrashLoopBackOff:  false,
		classify.CatImagePullBackOff:  false,
		classify.CatReadinessProbe:    false,
		classify.CatJobBackoffExpired: false,
		classify.CatStuckJob:          false,
	}
	for _, a := range alerts {
		if _, ok := wantCats[a.Category]; ok {
			wantCats[a.Category] = true
		}
	}
	for cat, seen := range wantCats {
		if !seen {
			t.Errorf("expected to detect category %s but did not", cat)
		}
	}
}

// The simulator holds each condition steady across many polls; the engine must
// alert once per condition, not once per poll.
func TestEngine_DeduplicatesOngoingConditions(t *testing.T) {
	alerts, _ := runEngine(t)

	if len(alerts) == 0 {
		t.Fatal("expected some alerts")
	}
	seen := map[string]int{}
	for _, a := range alerts {
		key := a.Kind + "/" + a.Namespace + "/" + a.Name + "/" + a.Container + "/" + string(a.Category)
		seen[key]++
	}
	for key, n := range seen {
		if n != 1 {
			t.Errorf("condition %q alerted %d times; want exactly 1 (dedup failed)", key, n)
		}
	}
}

func TestEngine_AlertsCarryGuidance(t *testing.T) {
	alerts, _ := runEngine(t)
	for _, a := range alerts {
		if a.Summary == "" || a.RetryRecommendation == "" || a.RunbookHint == "" {
			t.Errorf("alert %s/%s missing guidance: %+v", a.Namespace, a.Name, a)
		}
	}
}

func TestEngine_ExposesPrometheusMetrics(t *testing.T) {
	_, dump := runEngine(t)

	for _, want := range []string{
		"# TYPE " + MFailuresTotal + " counter",
		MFailuresTotal + "{",
		MAlertsTotal + "{severity=",
		"# TYPE " + MContainerMemUsage + " gauge",
		MPollCyclesTotal + "{source=",
	} {
		if !strings.Contains(dump, want) {
			t.Errorf("metrics dump missing %q\n---\n%s", want, dump)
		}
	}
}

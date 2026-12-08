package adapters

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ibm/finops-agent/internal/mocks"
	"github.com/ibm/finops-agent/pkg/emitter"
	"github.com/opencost/opencost/core/pkg/clusters"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
)

func testWindow() (time.Time, time.Time, opencost.Window) {
	start := time.Now().UTC().Truncate(time.Hour)
	end := start.Add(time.Hour)
	return start, end, opencost.NewClosedWindow(start, end)
}

// awaitWithin runs Await in a goroutine so that a Future that never resolves fails the test instead of
// hanging it.
func awaitWithin[T any](t *testing.T, f *source.Future[T], d time.Duration) ([]*T, error) {
	t.Helper()

	type result struct {
		rows []*T
		err  error
	}
	done := make(chan result, 1)
	go func() {
		rows, err := f.Await()
		done <- result{rows, err}
	}()

	select {
	case r := <-done:
		return r.rows, r.err
	case <-time.After(d):
		t.Fatalf("Await() still blocked after %s", d)
		return nil, nil
	}
}

// A nil result slice used to make Await() block forever: the core Future treats nil results as unresolved
// and then waits on a results channel that a passthrough Future never sets.
func TestNilResultsResolveToAnErrorInsteadOfBlocking(t *testing.T) {
	start, end, w := testWindow()

	incomplete := &emitter.MetricsSnapshot{Window: w} // every query field is a nil slice
	a := NewMetricsQuerierAdapter(&emitter.MetricsSummary{Hourly: []*emitter.MetricsSnapshot{incomplete}})

	rows, err := awaitWithin(t, a.QueryPVActiveMinutes(start, end), 5*time.Second)
	if err == nil {
		t.Errorf("expected an error for a query the snapshot holds no results for, got %d rows", len(rows))
	}
}

func TestEmptyResultsStillResolveWithoutError(t *testing.T) {
	start, end, w := testWindow()

	// a query that ran and matched nothing is a non-nil empty slice
	snapshot := &emitter.MetricsSnapshot{Window: w, PVActiveMinutes: []*source.PVActiveMinutesResult{}}
	a := NewMetricsQuerierAdapter(&emitter.MetricsSummary{Hourly: []*emitter.MetricsSnapshot{snapshot}})

	rows, err := awaitWithin(t, a.QueryPVActiveMinutes(start, end), 5*time.Second)
	if err != nil || len(rows) != 0 {
		t.Errorf("expected no rows and no error, got %d rows, err=%v", len(rows), err)
	}
}

// A MetricsSummary that was not collected is nil. Updating with it keeps what the adapter holds.
func TestNilSummaryKeepsThePreviousSnapshots(t *testing.T) {
	start, end, w := testWindow()

	good := &emitter.MetricsSnapshot{Window: w, PVActiveMinutes: []*source.PVActiveMinutesResult{{}, {}}}
	a := NewMetricsQuerierAdapter(&emitter.MetricsSummary{Hourly: []*emitter.MetricsSnapshot{good}})

	a.Update(nil)

	rows, err := awaitWithin(t, a.QueryPVActiveMinutes(start, end), 5*time.Second)
	if err != nil || len(rows) != 2 {
		t.Errorf("expected the 2 rows from before the nil update, got %d rows, err=%v", len(rows), err)
	}
}

func TestNewAdapterFromNilSummary(t *testing.T) {
	start, end, _ := testWindow()

	a := NewMetricsQuerierAdapter(nil)

	if _, err := awaitWithin(t, a.QueryPVActiveMinutes(start, end), 5*time.Second); err == nil {
		t.Error("expected an error when no snapshot exists for the window")
	}
}

func TestDataSourceUpdateKeepsComponentsThatWereNotCollected(t *testing.T) {
	start, end, w := testWindow()

	info := &clusters.ClusterInfo{ID: "cluster-id"}
	k8s := &emitter.KubernetesSnapshot{}
	good := &emitter.MetricsSnapshot{Window: w, PVActiveMinutes: []*source.PVActiveMinutesResult{{}}}

	infoAdapter := NewClusterInfoProviderAdapter(info)
	mapAdapter := NewClusterMapAdapter(info)
	metricsAdapter := NewMetricsQuerierAdapter(&emitter.MetricsSummary{Hourly: []*emitter.MetricsSnapshot{good}})
	ds := NewOpenCostDataSourceAdapter(infoAdapter, mapAdapter, NewClusterCacheAdapter(k8s), metricsAdapter, time.Minute)

	ds.Update(&emitter.ClusterSnapshot{}) // nothing collected

	if infoAdapter.GetClusterInfo() == nil {
		t.Error("cluster info was dropped by a snapshot that did not hold it")
	}
	if mapAdapter.InfoFor("cluster-id") == nil {
		t.Error("cluster map entry was dropped by a snapshot that did not hold cluster info")
	}
	if ds.clusterAdapter.snapshot != k8s {
		t.Error("kubernetes data was dropped by a snapshot that did not hold it")
	}
	if rows, err := awaitWithin(t, ds.Metrics().QueryPVActiveMinutes(start, end), 5*time.Second); err != nil || len(rows) != 1 {
		t.Errorf("metrics were dropped by a snapshot that did not hold them, got %d rows, err=%v", len(rows), err)
	}
}

// Every snapshot result must go through futureFrom. A direct source.NewFutureFrom call would bring back the
// hang for a nil slice, so the only call allowed is the one inside futureFrom.
func TestSnapshotResultsOnlyWrapThroughFutureFrom(t *testing.T) {
	src, err := os.ReadFile("metricsquerier.go")
	if err != nil {
		t.Fatal(err)
	}

	var direct int
	for line := range strings.SplitSeq(string(src), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "//") {
			continue
		}
		if strings.Contains(trimmed, "source.NewFutureFrom(") {
			direct++
		}
	}

	if direct != 1 {
		t.Errorf("expected only futureFrom to call source.NewFutureFrom, found %d calls", direct)
	}
}

// Every Query method of the adapter wraps a snapshot field, so each one has to resolve, whether the snapshot is
// complete or not. This calls all of them rather than the handful a hand-written test would.
func TestEveryQueryResolvesForCompleteAndIncompleteSnapshots(t *testing.T) {
	now := time.Now().UTC()
	config := emitter.DefaultSnapshotConfig()
	config.Now = func() time.Time { return now }
	snapshot, err := emitter.NewConcurrentSnapshotProvider(config).SnapshotOf(mocks.NewMockDataSource())
	if err != nil {
		t.Fatalf("failed to create snapshot: %v", err)
	}

	start := now.Truncate(time.Hour)
	end := start.Add(time.Hour)
	complete := NewMetricsQuerierAdapter(snapshot.Metrics)
	incomplete := NewMetricsQuerierAdapter(&emitter.MetricsSummary{
		Hourly: []*emitter.MetricsSnapshot{{Window: opencost.NewClosedWindow(start, end)}}, // every result is nil
	})

	timeType := reflect.TypeFor[time.Time]()
	args := []reflect.Value{reflect.ValueOf(start), reflect.ValueOf(end)}

	checked := 0
	for _, adapter := range []struct {
		name            string
		adapter         *MetricsQuerierAdapter
		wantAnError     bool
		whatItHolds     string
		expectedAtLeast int
	}{
		{"complete snapshot", complete, false, "results for every query", 100},
		{"incomplete snapshot", incomplete, true, "no results at all", 100},
	} {
		v := reflect.ValueOf(adapter.adapter)
		queries := 0

		for i := 0; i < v.NumMethod(); i++ {
			method := v.Method(i)
			mt := method.Type()
			if mt.NumIn() != 2 || mt.In(0) != timeType || mt.In(1) != timeType || mt.NumOut() != 1 {
				continue
			}
			name := v.Type().Method(i).Name

			future := method.Call(args)[0]
			await := future.MethodByName("Await")
			if !await.IsValid() {
				continue
			}
			queries++

			type outcome struct{ err error }
			done := make(chan outcome, 1)
			go func() {
				results := await.Call(nil)
				var err error
				if !results[1].IsNil() {
					err = results[1].Interface().(error)
				}
				done <- outcome{err}
			}()

			select {
			case got := <-done:
				if adapter.wantAnError && got.err == nil {
					t.Errorf("%s: %s resolved without an error although the snapshot holds %s", adapter.name, name, adapter.whatItHolds)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s: %s is still blocked after 5s", adapter.name, name)
			}
		}

		if queries < adapter.expectedAtLeast {
			t.Errorf("%s: only found %d query methods, expected at least %d", adapter.name, queries, adapter.expectedAtLeast)
		}
		checked += queries
	}

	t.Logf("checked %d query calls", checked)
}

func TestDataSourceUpdateAppliesTheComponentsTheSnapshotHolds(t *testing.T) {
	start, end, w := testWindow()

	oldInfo := &clusters.ClusterInfo{ID: "old-id"}
	oldK8s := &emitter.KubernetesSnapshot{}
	oldMetrics := &emitter.MetricsSnapshot{Window: w, PVActiveMinutes: []*source.PVActiveMinutesResult{{}}}

	infoAdapter := NewClusterInfoProviderAdapter(oldInfo)
	mapAdapter := NewClusterMapAdapter(oldInfo)
	ds := NewOpenCostDataSourceAdapter(infoAdapter, mapAdapter, NewClusterCacheAdapter(oldK8s),
		NewMetricsQuerierAdapter(&emitter.MetricsSummary{Hourly: []*emitter.MetricsSnapshot{oldMetrics}}), time.Minute)

	newInfo := &clusters.ClusterInfo{ID: "new-id"}
	newK8s := &emitter.KubernetesSnapshot{}
	newMetrics := &emitter.MetricsSnapshot{Window: w, PVActiveMinutes: []*source.PVActiveMinutesResult{{}, {}, {}}}

	ds.Update(&emitter.ClusterSnapshot{
		ClusterInfo: newInfo,
		Kubernetes:  newK8s,
		Metrics:     &emitter.MetricsSummary{Hourly: []*emitter.MetricsSnapshot{newMetrics}},
	})

	if got := infoAdapter.GetClusterInfo()[clusters.ClusterInfoIdKey]; got != "new-id" {
		t.Errorf("cluster info was not updated, got ID %q", got)
	}
	if mapAdapter.InfoFor("new-id") == nil {
		t.Error("cluster map was not updated")
	}
	if ds.clusterAdapter.snapshot != newK8s {
		t.Error("kubernetes data was not updated")
	}
	if rows, err := awaitWithin(t, ds.Metrics().QueryPVActiveMinutes(start, end), 5*time.Second); err != nil || len(rows) != 3 {
		t.Errorf("metrics were not updated, got %d rows, err=%v", len(rows), err)
	}
}

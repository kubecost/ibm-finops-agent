package emitter

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ibm/finops-agent/internal/mocks"
	"github.com/opencost/opencost/core/pkg/source"
	stats "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

// Metrics are all-or-nothing (partial snapshot design "Option 1"): a failed metrics query drops the whole
// Metrics component, the other components are still returned, and nothing from the failed attempt is cached.

// flakyQuerier wraps a real querier and fails QueryPVActiveMinutes while `failing` is set. When `onlyWindow`
// is non-zero, only queries for a window of that length fail.
type flakyQuerier struct {
	source.MetricsQuerier
	failing    atomic.Bool
	onlyWindow time.Duration
	calls      atomic.Int32
}

func (f *flakyQuerier) QueryPVActiveMinutes(start, end time.Time) *source.Future[source.PVActiveMinutesResult] {
	f.calls.Add(1)

	if !f.failing.Load() || (f.onlyWindow != 0 && end.Sub(start) != f.onlyWindow) {
		return f.MetricsQuerier.QueryPVActiveMinutes(start, end)
	}

	ch := make(source.QueryResultsChan)
	go func() {
		r := source.NewQueryResults("")
		r.Error = errors.New("prometheus down")
		ch <- r
	}()
	return source.NewFuture(source.DecodePVActiveMinutesResult, ch)
}

type flakyDataSource struct {
	*mocks.MockDataSource
	querier source.MetricsQuerier
}

func (d *flakyDataSource) Metrics() source.MetricsQuerier { return d.querier }

func newFlakyDataSource(onlyWindow time.Duration, failing bool) (*flakyDataSource, *flakyQuerier) {
	q := &flakyQuerier{MetricsQuerier: source.NewNoOpMetricsQuerier(), onlyWindow: onlyWindow}
	q.failing.Store(failing)
	return &flakyDataSource{MockDataSource: mocks.NewMockDataSource(), querier: q}, q
}

func TestFailedMetricsQueryDropsOnlyTheMetricsComponent(t *testing.T) {
	ds, _ := newFlakyDataSource(0, true)
	provider := NewConcurrentSnapshotProvider(DefaultSnapshotConfig())

	snapshot, err := provider.SnapshotOf(ds)
	if err == nil {
		t.Fatal("expected an error describing the failed metrics query")
	}
	if !strings.Contains(err.Error(), "prometheus down") {
		t.Errorf("expected the metrics failure in the error, got: %v", err)
	}
	if snapshot == nil {
		t.Fatal("expected the components that succeeded to be returned")
	}

	if snapshot.Has(ComponentMetrics) {
		t.Error("Metrics must be nil when any metrics query failed")
	}
	for _, c := range []SnapshotComponent{ComponentClusterInfo, ComponentKubernetes, ComponentNodeStats} {
		if !snapshot.Has(c) {
			t.Errorf("expected component %q to be returned", c)
		}
	}
}

func TestMetricsAreAllOrNothingAcrossWindows(t *testing.T) {
	// only the daily queries fail, the hourly ones succeed. Develop dropped the whole summary and so does this.
	ds, _ := newFlakyDataSource(24*time.Hour, true)
	provider := NewConcurrentSnapshotProvider(DefaultSnapshotConfig())

	snapshot, err := provider.SnapshotOf(ds)
	if err == nil {
		t.Fatal("expected an error")
	}
	if snapshot.Has(ComponentMetrics) {
		t.Errorf("expected no metrics when one window failed, got hourly=%d daily=%d",
			len(snapshot.Metrics.Hourly), len(snapshot.Metrics.Daily))
	}
}

func TestFailedMetricsAreNotCachedAsSuccess(t *testing.T) {
	ds, querier := newFlakyDataSource(0, true)
	config := DefaultSnapshotConfig()
	config.UseMetricsCache = true
	provider := NewConcurrentSnapshotProvider(config)

	first, err := provider.SnapshotOf(ds)
	if err == nil || first.Has(ComponentMetrics) {
		t.Fatalf("expected the first snapshot to fail its metrics, got err=%v", err)
	}
	callsAfterFailure := querier.calls.Load()

	// the failure must not be served from the cache: the queries run again, and now succeed
	querier.failing.Store(false)
	second, err := provider.SnapshotOf(ds)
	if err != nil {
		t.Fatalf("expected the second snapshot to succeed, got: %v", err)
	}
	if !second.Has(ComponentMetrics) {
		t.Fatal("expected metrics once the queries succeed")
	}
	if querier.calls.Load() == callsAfterFailure {
		t.Error("expected the metrics queries to run again after a failure, they were served from the cache")
	}

	// and a success is cached, as before
	callsAfterSuccess := querier.calls.Load()
	third, err := provider.SnapshotOf(ds)
	if err != nil {
		t.Fatalf("expected the third snapshot to succeed, got: %v", err)
	}
	if third.Metrics != second.Metrics {
		t.Error("expected the successful metrics summary to be served from the cache")
	}
	if querier.calls.Load() != callsAfterSuccess {
		t.Error("expected no metrics queries on a cache hit")
	}
}

func TestFailedRefreshDoesNotReturnTheExpiredMetrics(t *testing.T) {
	previous := metricsSummaryCacheDuration
	metricsSummaryCacheDuration = 50 * time.Millisecond
	defer func() { metricsSummaryCacheDuration = previous }()

	ds, querier := newFlakyDataSource(0, false)
	config := DefaultSnapshotConfig()
	config.UseMetricsCache = true
	provider := NewConcurrentSnapshotProvider(config)

	good, err := provider.SnapshotOf(ds)
	if err != nil || !good.Has(ComponentMetrics) {
		t.Fatalf("expected the first snapshot to succeed, got err=%v", err)
	}

	time.Sleep(2 * metricsSummaryCacheDuration)
	querier.failing.Store(true)

	failed, err := provider.SnapshotOf(ds)
	if err == nil {
		t.Fatal("expected the refresh to fail")
	}
	if failed.Has(ComponentMetrics) {
		t.Error("a failed refresh must not hand out the expired summary as if it were new")
	}
}

func TestNodeStatsCompleteFailureStillReturnsTheOtherComponents(t *testing.T) {
	ds := &partialFailureDataSource{
		MockDataSource: mocks.NewMockDataSource(),
		statsClient:    &completeFailureStatsClient{},
	}
	provider := NewConcurrentSnapshotProvider(DefaultSnapshotConfig())

	snapshot, err := provider.SnapshotOf(ds)
	if err == nil {
		t.Fatal("expected an error when node stats completely fail")
	}
	if snapshot == nil {
		t.Fatal("expected the components that succeeded to be returned")
	}

	if snapshot.Has(ComponentNodeStats) {
		t.Error("NodeStats must be nil when node stats completely failed")
	}
	for _, c := range []SnapshotComponent{ComponentClusterInfo, ComponentKubernetes, ComponentMetrics} {
		if !snapshot.Has(c) {
			t.Errorf("expected component %q to be returned", c)
		}
	}
}

func TestNodeStatsPartialFailureIsNotAnError(t *testing.T) {
	// some nodes answering is a complete NodeStats component with CollectionErr set, as before
	ds := &partialFailureDataSource{
		MockDataSource: mocks.NewMockDataSource(),
		statsClient: &partialFailureStatsClient{
			successNodes: []*stats.Summary{{Node: stats.NodeStats{NodeName: "healthy-node"}}},
		},
	}
	provider := NewConcurrentSnapshotProvider(DefaultSnapshotConfig())

	snapshot, err := provider.SnapshotOf(ds)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if snapshot.NodeStats == nil || snapshot.NodeStats.CollectionErr == nil {
		t.Error("expected NodeStats carrying the per-node collection error")
	}
}

func TestSnapshotDoesNotChangeTheCallersConfig(t *testing.T) {
	config := NewSnapshotConfigFromEnv()
	if config.KubernetesSnapshot != nil {
		t.Fatal("test assumes the env config leaves KubernetesSnapshot unset")
	}
	provider := NewConcurrentSnapshotProvider(config)

	snapshot, err := provider.SnapshotOf(mocks.NewMockDataSource())
	if err != nil {
		t.Fatalf("snapshot failed: %v", err)
	}

	if config.KubernetesSnapshot != nil {
		t.Error("the provider must not write to the config it was given")
	}
	if snapshot.Kubernetes == nil {
		t.Error("expected all kubernetes resources to be snapshotted by default")
	}
}

func TestClusterSnapshotHasAndMissing(t *testing.T) {
	var nilSnapshot *ClusterSnapshot
	if nilSnapshot.Has(ComponentKubernetes) {
		t.Error("a nil snapshot has no components")
	}
	if got := nilSnapshot.Missing([]SnapshotComponent{ComponentMetrics}); len(got) != 1 {
		t.Errorf("a nil snapshot is missing everything, got %v", got)
	}

	snapshot := &ClusterSnapshot{Kubernetes: &KubernetesSnapshot{}, NodeStats: &NodeStatsSummary{}}
	got := snapshot.Missing([]SnapshotComponent{ComponentKubernetes, ComponentClusterInfo, ComponentNodeStats, ComponentMetrics})
	if len(got) != 2 || got[0] != ComponentClusterInfo || got[1] != ComponentMetrics {
		t.Errorf("expected cluster-info and metrics to be missing, got %v", got)
	}
	if snapshot.Has("unknown") {
		t.Error("an unknown component is never present")
	}
}

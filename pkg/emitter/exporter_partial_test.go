package emitter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ibm/finops-agent/internal/mocks"
	"github.com/ibm/finops-agent/pkg/core"
	"github.com/opencost/opencost/core/pkg/clusters"
)

// Exporter behaviour for incomplete snapshots (partial snapshot design "Option 1"): emitters are only
// given snapshots holding the components they declare, and Init is retried until they are present.

// completeSnapshot returns a snapshot that holds every component.
func completeSnapshot() *ClusterSnapshot {
	return &ClusterSnapshot{
		ClusterInfo: &clusters.ClusterInfo{ID: "cluster-id"},
		Kubernetes:  &KubernetesSnapshot{},
		NodeStats:   &NodeStatsSummary{},
		Metrics:     &MetricsSummary{},
	}
}

// without returns a copy of the snapshot lacking the given components.
func without(s *ClusterSnapshot, components ...SnapshotComponent) *ClusterSnapshot {
	c := *s
	for _, component := range components {
		switch component {
		case ComponentClusterInfo:
			c.ClusterInfo = nil
		case ComponentKubernetes:
			c.Kubernetes = nil
		case ComponentNodeStats:
			c.NodeStats = nil
		case ComponentMetrics:
			c.Metrics = nil
		}
	}
	return &c
}

// scriptedProvider returns whatever `next` says for each call, numbered from 1.
type scriptedProvider struct {
	calls atomic.Int32
	next  func(call int32) (*ClusterSnapshot, error)
}

func (p *scriptedProvider) SnapshotOf(core.DataSource) (*ClusterSnapshot, error) {
	return p.next(p.calls.Add(1))
}

// requiringEmitter records its Init and Emit calls and fails the test if it is ever given a snapshot that
// lacks a component it declared.
type requiringEmitter struct {
	t        *testing.T
	name     string
	required []SnapshotComponent // needed by Init, and by Emit unless emitRequired is set

	// emitRequired, when non-nil, replaces required for Emit
	emitRequired *[]SnapshotComponent

	inits atomic.Int32
	emits atomic.Int32

	mu    sync.Mutex
	order []string // "init" and "emit", in call order, to check Init comes first
}

func (e *requiringEmitter) ID() EmitterID { return EmitterID(e.name) }

func (e *requiringEmitter) InitComponents() []SnapshotComponent { return e.required }

func (e *requiringEmitter) EmitComponents() []SnapshotComponent {
	if e.emitRequired != nil {
		return *e.emitRequired
	}
	return e.required
}

func (e *requiringEmitter) check(s *ClusterSnapshot, required []SnapshotComponent, what string) {
	if missing := s.Missing(required); len(missing) > 0 {
		e.t.Errorf("%s: %s called with a snapshot missing %v", e.name, what, missing)
	}
}

func (e *requiringEmitter) Init(s *ClusterSnapshot) error {
	e.check(s, e.InitComponents(), "Init")
	e.inits.Add(1)
	e.mu.Lock()
	e.order = append(e.order, "init")
	e.mu.Unlock()
	return nil
}

func (e *requiringEmitter) Emit(_ context.Context, s *ClusterSnapshot) error {
	e.check(s, e.EmitComponents(), "Emit")
	e.emits.Add(1)
	e.mu.Lock()
	e.order = append(e.order, "emit")
	e.mu.Unlock()
	return nil
}

func (e *requiringEmitter) firstCall() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.order) == 0 {
		return ""
	}
	return e.order[0]
}

func startExporter(t *testing.T, provider SnapshotProvider, interval time.Duration, emitters ...Emitter) Exporter {
	t.Helper()

	exporter := NewExporter(mocks.NewMockDataSource(), provider, emitters...)
	if !exporter.Start(interval) {
		t.Fatal("failed to start exporter")
	}
	t.Cleanup(exporter.Stop)
	return exporter
}

func TestExporterEmitsToEmittersWhoseComponentsArePresent(t *testing.T) {
	// node stats failed: an emitter that does not read node stats carries on, one that does, and one that
	// has not declared what it needs, are not called.
	provider := &scriptedProvider{next: func(int32) (*ClusterSnapshot, error) {
		return without(completeSnapshot(), ComponentNodeStats), errors.New("node stats failed")
	}}

	needsKubernetes := &requiringEmitter{t: t, name: "needs-kubernetes", required: []SnapshotComponent{ComponentKubernetes, ComponentMetrics}}
	needsNodeStats := &requiringEmitter{t: t, name: "needs-node-stats", required: []SnapshotComponent{ComponentNodeStats}}
	undeclared := newCountingEmitter("undeclared")

	startExporter(t, provider, 20*time.Millisecond, needsKubernetes, needsNodeStats, undeclared)

	waitUntil(t, func() bool { return needsKubernetes.emits.Load() >= 3 })

	if needsNodeStats.inits.Load() != 0 || needsNodeStats.emits.Load() != 0 {
		t.Errorf("emitter needing node stats must not be called, got init=%d emit=%d", needsNodeStats.inits.Load(), needsNodeStats.emits.Load())
	}
	if undeclared.count.Load() != 0 {
		t.Errorf("emitter that declares no components must only get complete snapshots, got %d emissions", undeclared.count.Load())
	}
	if needsKubernetes.inits.Load() != 1 {
		t.Errorf("expected exactly one Init, got %d", needsKubernetes.inits.Load())
	}
}

func TestExporterRetriesInitUntilComponentsArePresent(t *testing.T) {
	// the first two snapshots have no node stats, then it recovers
	provider := &scriptedProvider{next: func(call int32) (*ClusterSnapshot, error) {
		if call <= 2 {
			return without(completeSnapshot(), ComponentNodeStats), errors.New("node stats failed")
		}
		return completeSnapshot(), nil
	}}

	needsNodeStats := &requiringEmitter{t: t, name: "needs-node-stats", required: []SnapshotComponent{ComponentNodeStats}}
	needsKubernetes := &requiringEmitter{t: t, name: "needs-kubernetes", required: []SnapshotComponent{ComponentKubernetes}}

	startExporter(t, provider, 20*time.Millisecond, needsNodeStats, needsKubernetes)

	waitUntil(t, func() bool { return needsNodeStats.emits.Load() >= 2 })

	if needsNodeStats.inits.Load() != 1 {
		t.Errorf("expected Init to be called once, after node stats recovered, got %d", needsNodeStats.inits.Load())
	}
	if needsNodeStats.firstCall() != "init" {
		t.Errorf("expected Init before the first Emit, got %q first", needsNodeStats.firstCall())
	}
	if needsKubernetes.inits.Load() != 1 {
		t.Errorf("an emitter whose components were present must be initialized once, at the start, got %d", needsKubernetes.inits.Load())
	}
}

func TestExporterKeepsRunningWhenTheFirstSnapshotCollectsNothing(t *testing.T) {
	// develop returned from the exporter goroutine here, leaving it started but idle for good
	provider := &scriptedProvider{next: func(call int32) (*ClusterSnapshot, error) {
		if call == 1 {
			return nil, errors.New("nothing could be collected")
		}
		return completeSnapshot(), nil
	}}

	emitter := &requiringEmitter{t: t, name: "late", required: []SnapshotComponent{ComponentKubernetes}}
	startExporter(t, provider, 20*time.Millisecond, emitter)

	waitUntil(t, func() bool { return emitter.emits.Load() >= 2 })

	if emitter.inits.Load() != 1 {
		t.Errorf("expected Init once, got %d", emitter.inits.Load())
	}
	if emitter.firstCall() != "init" {
		t.Errorf("expected Init before the first Emit, got %q first", emitter.firstCall())
	}
}

func TestExporterSkipsAnEmissionWhenMetricsAreMissing(t *testing.T) {
	// metrics queries fail on every other snapshot: the emitter that reads metrics only emits on the others
	provider := &scriptedProvider{next: func(call int32) (*ClusterSnapshot, error) {
		if call%2 == 0 {
			return without(completeSnapshot(), ComponentMetrics), errors.New("metrics query failed")
		}
		return completeSnapshot(), nil
	}}

	needsMetrics := &requiringEmitter{t: t, name: "needs-metrics", required: []SnapshotComponent{ComponentMetrics}}
	doesNot := &requiringEmitter{t: t, name: "does-not", required: []SnapshotComponent{ComponentKubernetes, ComponentNodeStats}}

	startExporter(t, provider, 20*time.Millisecond, needsMetrics, doesNot)

	waitUntil(t, func() bool { return provider.calls.Load() >= 7 })

	calls := provider.calls.Load()
	if needsMetrics.emits.Load() >= calls {
		t.Errorf("expected fewer metrics emissions than snapshots (%d), got %d", calls, needsMetrics.emits.Load())
	}
	if doesNot.emits.Load() <= needsMetrics.emits.Load() {
		t.Errorf("expected the emitter that does not read metrics to emit more often, got %d vs %d", doesNot.emits.Load(), needsMetrics.emits.Load())
	}
}

// waitUntil polls cond for up to five seconds.
func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met within 5s")
}

func TestMissingComponents(t *testing.T) {
	full := completeSnapshot()
	failure := errors.New("failed")

	declaresNothing := &requiringEmitter{t: t, name: "declares-nothing"}
	needsMetrics := &requiringEmitter{t: t, name: "needs-metrics", required: []SnapshotComponent{ComponentMetrics}}
	initOnly := &requiringEmitter{
		t: t, name: "metrics-for-init-only",
		required:     []SnapshotComponent{ComponentKubernetes, ComponentMetrics},
		emitRequired: &[]SnapshotComponent{ComponentKubernetes},
	}
	undeclared := newCountingEmitter("undeclared")

	tests := []struct {
		name     string
		emitter  Emitter
		snapshot *ClusterSnapshot
		err      error
		stage    emitterStage
		want     int // number of missing components
	}{
		{"nil snapshot, emitter declares nothing", declaresNothing, nil, failure, forInit, len(allSnapshotComponents)},
		{"nil snapshot, undeclared emitter", undeclared, nil, nil, forEmit, len(allSnapshotComponents)},
		{"requirer, component present despite the error", needsMetrics, without(full, ComponentNodeStats), failure, forEmit, 0},
		{"requirer, component missing", needsMetrics, without(full, ComponentMetrics), failure, forEmit, 1},
		{"metrics needed for init, missing at init", initOnly, without(full, ComponentMetrics), failure, forInit, 1},
		{"metrics needed for init only, missing at emit", initOnly, without(full, ComponentMetrics), failure, forEmit, 0},
		{"undeclared emitter, complete snapshot", undeclared, full, nil, forEmit, 0},
		{"undeclared emitter, incomplete snapshot", undeclared, without(full, ComponentNodeStats), failure, forEmit, 1},
		// every component is present but the provider still returned an error: not a complete snapshot
		{"undeclared emitter, all components but an error", undeclared, full, failure, forEmit, len(allSnapshotComponents)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := missingComponents(test.emitter, test.snapshot, test.err, test.stage); len(got) != test.want {
				t.Errorf("expected %d missing components, got %v", test.want, got)
			}
		})
	}
}

// flakyInitEmitter fails Init `failures` times and then succeeds, recording every call in order.
type flakyInitEmitter struct {
	failures int32

	inits atomic.Int32
	emits atomic.Int32

	mu    sync.Mutex
	order []string
}

func (e *flakyInitEmitter) ID() EmitterID { return "flaky-init" }

func (e *flakyInitEmitter) InitComponents() []SnapshotComponent {
	return []SnapshotComponent{ComponentKubernetes}
}

func (e *flakyInitEmitter) EmitComponents() []SnapshotComponent {
	return []SnapshotComponent{ComponentKubernetes}
}

func (e *flakyInitEmitter) record(call string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.order = append(e.order, call)
}

func (e *flakyInitEmitter) Init(*ClusterSnapshot) error {
	if n := e.inits.Add(1); n <= e.failures {
		e.record("init-failed")
		return errors.New("init failed")
	}
	e.record("init-ok")
	return nil
}

func (e *flakyInitEmitter) Emit(context.Context, *ClusterSnapshot) error {
	e.emits.Add(1)
	e.record("emit")
	return nil
}

func (e *flakyInitEmitter) calls() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.order...)
}

func TestExporterRetriesInitUntilItSucceeds(t *testing.T) {
	provider := &scriptedProvider{next: func(int32) (*ClusterSnapshot, error) { return completeSnapshot(), nil }}
	emitter := &flakyInitEmitter{failures: 3}

	startExporter(t, provider, 20*time.Millisecond, emitter)

	waitUntil(t, func() bool { return emitter.emits.Load() >= 2 })

	calls := emitter.calls()
	if emitter.inits.Load() != 4 {
		t.Errorf("expected Init to be called 4 times (3 failures and a success), got %d: %v", emitter.inits.Load(), calls)
	}

	want := []string{"init-failed", "init-failed", "init-failed", "init-ok", "emit"}
	for i, call := range want {
		if i >= len(calls) || calls[i] != call {
			t.Fatalf("expected the calls to start with %v, got %v", want, calls)
		}
	}
}

func TestExporterNeverEmitsToAnEmitterWhoseInitKeepsFailing(t *testing.T) {
	provider := &scriptedProvider{next: func(int32) (*ClusterSnapshot, error) { return completeSnapshot(), nil }}
	broken := &flakyInitEmitter{failures: 1 << 30}
	healthy := newCountingEmitter("healthy")

	startExporter(t, provider, 20*time.Millisecond, broken, healthy)

	waitUntil(t, func() bool { return healthy.count.Load() >= 3 })

	if broken.emits.Load() != 0 {
		t.Errorf("an emitter whose Init never succeeded must not be emitted to, got %d emissions", broken.emits.Load())
	}
	if broken.inits.Load() < 3 {
		t.Errorf("expected Init to keep being retried, got %d attempts", broken.inits.Load())
	}
}

func TestExporterKeepsEmittingWhenOnlyInitNeededTheMissingComponent(t *testing.T) {
	// metrics are there for Init, then every later snapshot lacks them. An emitter that reads metrics for Init
	// only keeps getting emissions, and one that needs them for Emit does not.
	provider := &scriptedProvider{next: func(call int32) (*ClusterSnapshot, error) {
		if call == 1 {
			return completeSnapshot(), nil
		}
		return without(completeSnapshot(), ComponentMetrics), errors.New("metrics query failed")
	}}

	initOnly := &requiringEmitter{
		t: t, name: "metrics-for-init-only",
		required:     []SnapshotComponent{ComponentKubernetes, ComponentMetrics},
		emitRequired: &[]SnapshotComponent{ComponentKubernetes},
	}
	needsMetrics := &requiringEmitter{t: t, name: "metrics-for-emit", required: []SnapshotComponent{ComponentKubernetes, ComponentMetrics}}

	startExporter(t, provider, 20*time.Millisecond, initOnly, needsMetrics)

	waitUntil(t, func() bool { return initOnly.emits.Load() >= 4 })

	if initOnly.inits.Load() != 1 {
		t.Errorf("expected one Init, got %d", initOnly.inits.Load())
	}
	if needsMetrics.emits.Load() != 0 {
		t.Errorf("an emitter that needs metrics to emit must be skipped, got %d emissions", needsMetrics.emits.Load())
	}
}

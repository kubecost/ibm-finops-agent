package emitter

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/ibm/finops-agent/pkg/core"
	"github.com/ibm/finops-agent/pkg/util"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/util/atomic"
)

// Exporter is an interface that defines a data emission management system and facilitates the
// snapshot and distribution of those cluster snapshots to the management emitters.
type Exporter interface {
	// Start begins the emission process, running the snapshot and emission processes on the
	// specified interval. If the process starts successfully, it returns true. Otherwise, if the
	// process is already started, it returns false.
	Start(interval time.Duration) bool

	// Stop halts the emission process.
	Stop()

	// Emitters returns a list of the `EmitterID`s registered within the exporter.
	Emitters() []EmitterID
}

// defaultExporter is the default implementation of the Exporter interface. It's a straight-forward
// snapshot and emission loop that runs on a specified interval.
type defaultExporter struct {
	runState         atomic.AtomicRunState
	ds               core.DataSource
	snapshotProvider SnapshotProvider
	emitters         []Emitter
	cancel           *util.CancelToken
}

func NewExporter(ds core.DataSource, snapshotProvider SnapshotProvider, emitters ...Emitter) Exporter {
	return &defaultExporter{
		ds:               ds,
		snapshotProvider: snapshotProvider,
		emitters:         emitters,
		cancel:           util.NewCancelToken(),
	}
}

// Start beings the emission process on the specified interval. It will run until Stop() is called.
func (de *defaultExporter) Start(interval time.Duration) bool {
	// Before we attempt to start, we must ensure we are not in a stopping state
	de.runState.WaitForReset()

	// This will atomically check the current state to ensure we can run, then advances the state.
	// If the state is already started, it will return false.
	if !de.runState.Start() {
		return false
	}

	// To ensure that we are able to cancel a running emitter AND the export loop, use a thread-safe
	// cancellation token that can generate a context and execute cancellations directly
	runContext := de.cancel.NewContext(context.Background())

	// spawn a new goroutine which will loop and wait the interval each iteration
	go func() {
		defer de.cancel.Cancel()

		// initialized tracks, by index into de.emitters, which emitters have been initialized, meaning Init
		// returned nil. An emitter whose init components were not available, or whose Init
		// failed, stays uninitialized and is retried on every interval, so neither stops the exporter. It
		// does not receive Emit until it is initialized.
		initialized := make([]bool, len(de.emitters))

		// take a snapshot of the current cluster state
		snapshot, err := de.snapshotProvider.SnapshotOf(de.ds)
		logSnapshotError(snapshot, err)
		de.initEmitters(initialized, snapshot, err)

		for {
			// use a select statement to receive whichever channel receives data first
			select {
			// if our stop channel receives data, it means we have explicitly called
			// Stop(), and must reset our AtomicRunState to it's initial idle state
			case <-de.runState.OnStop():
				de.runState.Reset()
				return // exit go routine

			// After our interval elapses, fall through
			case <-time.After(interval):
			}

			// take a snapshot of the current cluster state -- when nothing was collected, continue to next iteration
			snapshot, err := de.snapshotProvider.SnapshotOf(de.ds)
			logSnapshotError(snapshot, err)
			if snapshot == nil {
				continue
			}

			// emit only to emitters that were initialized before this interval, and whose emit components are
			// in the snapshot. Emitters that are initialized below get their first emission on the next interval.
			var emitters []Emitter
			for i, emitter := range de.emitters {
				if !initialized[i] {
					continue
				}
				if missing := missingComponents(emitter, snapshot, err, forEmit); len(missing) > 0 {
					log.Warnf("[%s] skipping emission, snapshot is missing: %v", emitter.ID(), missing)
					continue
				}
				emitters = append(emitters, emitter)
			}

			de.initEmitters(initialized, snapshot, err)

			var emitTasks sync.WaitGroup

			// sandbox each emitter.Emit() call to it's own goroutine and trap any panics that occur, logging
			// the error and emitter id
			for _, emitter := range emitters {
				emitTasks.Go(func() {
					if err := emit(runContext, emitter, snapshot); err != nil {
						log.Errorf("[%s] failed to emit snapshot: %v", emitter.ID(), err)
					}
				})
			}

			// wait for all emit tasks to complete before continuing
			emitTasks.Wait()
		}
	}()

	return true
}

// initEmitters calls Init on every emitter that has not been initialized yet and whose init components are
// present, and marks it initialized once Init returns nil. An emitter whose components are missing, or whose
// Init returns an error, is left for the next call, so Init must be safe to call again after it failed.
func (de *defaultExporter) initEmitters(initialized []bool, snapshot *ClusterSnapshot, snapshotErr error) {
	for i, emitter := range de.emitters {
		if initialized[i] {
			continue
		}

		if missing := missingComponents(emitter, snapshot, snapshotErr, forInit); len(missing) > 0 {
			log.Warnf("[%s] not initialized yet, snapshot is missing: %v", emitter.ID(), missing)
			continue
		}

		if err := emitter.Init(snapshot); err != nil {
			log.Errorf("failed to initialize emitter %s, will retry on the next interval: %v", emitter.ID(), err)
			continue
		}
		initialized[i] = true
	}
}

// allSnapshotComponents lists every component of a ClusterSnapshot.
var allSnapshotComponents = []SnapshotComponent{
	ComponentClusterInfo,
	ComponentKubernetes,
	ComponentNodeStats,
	ComponentMetrics,
}

// emitterStage is the stage of an emitter's life that a snapshot is about to be used for.
type emitterStage int

const (
	forInit emitterStage = iota
	forEmit
)

// missingComponents returns the components the emitter needs for the given stage that the snapshot does not
// hold. An emitter that does not implement ComponentRequirer needs a complete snapshot, meaning one returned
// without error, and a snapshot returned with an error never counts as complete, even if every component is
// present.
func missingComponents(emitter Emitter, snapshot *ClusterSnapshot, snapshotErr error, stage emitterStage) []SnapshotComponent {
	// no emitter can run without a snapshot, even one that declares no required components
	if snapshot == nil {
		return allSnapshotComponents
	}

	if requirer, ok := emitter.(ComponentRequirer); ok {
		if stage == forInit {
			return snapshot.Missing(requirer.InitComponents())
		}
		return snapshot.Missing(requirer.EmitComponents())
	}

	if snapshotErr == nil {
		return nil
	}

	// report what is actually absent when something is, otherwise every component stands for "incomplete"
	if missing := snapshot.Missing(allSnapshotComponents); len(missing) > 0 {
		return missing
	}
	return allSnapshotComponents
}

// logSnapshotError logs a snapshot failure once per snapshot. The provider does not log failures itself.
func logSnapshotError(snapshot *ClusterSnapshot, err error) {
	switch {
	case err != nil && snapshot == nil:
		log.Errorf("failed to take snapshot: %v", err)
	case err != nil:
		log.Errorf("snapshot is incomplete: %v", err)
	}
}

// emit is helper function that handles the emission of a snapshot to a specific emitter
// and captures and recovers from any panics that occur during the emission process.
func emit(ctx context.Context, emitter Emitter, snapshot *ClusterSnapshot) (err error) {
	// panics are recovered and propagated as errors
	defer func() {
		if r := recover(); r != nil {
			if e, ok := r.(error); ok {
				err = fmt.Errorf("unexpected panic: %w\n%s", e, debug.Stack())
			} else if s, ok := r.(string); ok {
				err = fmt.Errorf("unexpected panic: %s\n%s", s, debug.Stack())
			} else {
				err = fmt.Errorf("unexpected panic: %+v\n%s", r, debug.Stack())
			}
		}
	}()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Currently, each emitter will block until the emission is complete. This can easily
	// be changed later to allow for non-blocking emissions, but we'll have to ensure that
	// the shared ClusterSnapshot remains immutable during the emission process.
	err = emitter.Emit(ctx, snapshot)
	return
}

// Stop halts the emission process from running any further emissions, but may not halt
// any emissions that are currently in progress.
func (de *defaultExporter) Stop() {
	de.runState.Stop()
	de.cancel.Cancel()
}

// Emitters returns a list of the `EmitterID`s registered within the exporter.
func (de *defaultExporter) Emitters() []EmitterID {
	ids := make([]EmitterID, 0, len(de.emitters))
	for _, emitter := range de.emitters {
		ids = append(ids, emitter.ID())
	}
	return ids
}

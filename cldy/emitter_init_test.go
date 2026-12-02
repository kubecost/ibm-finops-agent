package cldy

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ibm/finops-agent/pkg/emitter"
	v1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	statsv1 "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

// idRecordingUploader records the cluster IDs it is given.
type idRecordingUploader struct{ ids []string }

func (u *idRecordingUploader) AddSample(string)             {}
func (u *idRecordingUploader) RemoveSample(string)          {}
func (u *idRecordingUploader) SetClusterID(id string)       { u.ids = append(u.ids, id) }
func (u *idRecordingUploader) LastUploadAttempt() time.Time { return time.Time{} }

func newInitTestEmitter(t *testing.T) (*Emitter, *idRecordingUploader, string) {
	t.Helper()

	scratch := t.TempDir()
	uploader := &idRecordingUploader{}
	ce := &Emitter{
		config:           EmitterConfig{UploaderConfig: UploaderConfig{ScratchDir: scratch}},
		Uploader:         uploader,
		sampleCt:         initialSampleCt,
		startTime:        time.Now().UTC(),
		emissionInterval: time.Minute,
	}
	return ce, uploader, scratch
}

func initTestSnapshot(namespaces []*v1.Namespace, nodeStats *emitter.NodeStatsSummary) *emitter.ClusterSnapshot {
	return &emitter.ClusterSnapshot{
		Kubernetes: &emitter.KubernetesSnapshot{Namespaces: namespaces},
		NodeStats:  nodeStats,
	}
}

func defaultNamespace(uid string) []*v1.Namespace {
	return []*v1.Namespace{{Name: "default", UID: k8stypes.UID(uid)}}
}

// A cluster ID that cannot be determined is a failed Init to retry. Carrying on would hand the uploader an empty
// ID, which it treats as unknown, and queue samples that never upload.
func TestInitFailsWithoutAClusterID(t *testing.T) {
	ce, uploader, scratch := newInitTestEmitter(t)

	noDefault := []*v1.Namespace{{Name: "kube-system", UID: "other"}}
	err := ce.Init(initTestSnapshot(noDefault, &emitter.NodeStatsSummary{}))
	if err == nil {
		t.Fatal("expected Init to fail when there is no default namespace to take the cluster ID from")
	}

	if len(uploader.ids) != 0 {
		t.Errorf("the uploader must not be given an unknown cluster ID, got %q", uploader.ids)
	}
	if entries, _ := os.ReadDir(scratch); len(entries) != 0 {
		t.Errorf("a failed Init must not create anything under the scratch directory, found %d entries", len(entries))
	}
}

// Init is retried on the next interval after a failure. The sample directory carries a timestamp, so every
// attempt would otherwise leave its own behind.
func TestFailedInitDoesNotLeaveSampleDirectories(t *testing.T) {
	ce, uploader, scratch := newInitTestEmitter(t)
	namespaces := defaultNamespace("cluster-uid")
	clusterDir := filepath.Join(scratch, scratchPath, "cluster-uid")

	// no node stats makes writeStatsData fail, after the sample directory has been created
	for attempt := 1; attempt <= 3; attempt++ {
		if err := ce.Init(initTestSnapshot(namespaces, nil)); err == nil {
			t.Fatalf("attempt %d: expected Init to fail without node stats", attempt)
		}

		entries, err := os.ReadDir(clusterDir)
		if err != nil {
			t.Fatalf("attempt %d: %v", attempt, err)
		}
		if len(entries) != 0 {
			t.Fatalf("attempt %d: a failed Init left %d sample director(ies) behind", attempt, len(entries))
		}
		time.Sleep(2 * time.Millisecond) // the directory name is timestamped in milliseconds
	}

	nodeStats := &emitter.NodeStatsSummary{Stats: []*statsv1.Summary{{Node: statsv1.NodeStats{NodeName: "node-1"}}}}
	if err := ce.Init(initTestSnapshot(namespaces, nodeStats)); err != nil {
		t.Fatalf("expected Init to succeed once node stats are present, got: %v", err)
	}

	entries, err := os.ReadDir(clusterDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("expected exactly the one sample directory of the successful Init, found %d", len(entries))
	}
	if ce.sampleCt != 0 {
		t.Errorf("expected the sample count to start at 0 after Init, got %d", ce.sampleCt)
	}
	if got := uploader.ids[len(uploader.ids)-1]; got != "cluster-uid" {
		t.Errorf("expected the uploader to be given the cluster ID, got %q", got)
	}
}

// An emitter that never initializes keeps Healthy() true, so liveness does not restart the pod for a failure
// that is limited to this emitter. HealthDetail() is how that state becomes visible.
func TestNeverInitializedEmitterIsReportedButStaysHealthy(t *testing.T) {
	grace := initializationGracePeriod()

	tests := map[string]struct {
		sinceStart  time.Duration
		initialized bool
		wantDetail  bool
	}{
		"just started":                  {sinceStart: time.Minute, wantDetail: false},
		"uninitialized within grace":    {sinceStart: grace - time.Minute, wantDetail: false},
		"uninitialized beyond grace":    {sinceStart: grace + time.Minute, wantDetail: true},
		"uninitialized for a long time": {sinceStart: 24 * time.Hour, wantDetail: true},
		"initialized beyond grace":      {sinceStart: grace + time.Minute, initialized: true, wantDetail: false},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ce := &Emitter{
				startTime: time.Now().UTC().Add(-tt.sinceStart),
				Uploader:  &stubUploader{},
			}
			ce.initialized.Store(tt.initialized)

			if got := ce.HealthDetail() != ""; got != tt.wantDetail {
				t.Errorf("HealthDetail() reported = %v, want %v (%q)", got, tt.wantDetail, ce.HealthDetail())
			}
			if !ce.Healthy() {
				t.Error("an emitter that was never initialized must not fail liveness")
			}
		})
	}
}

func TestInitMarksTheEmitterInitialized(t *testing.T) {
	ce, _, _ := newInitTestEmitter(t)
	ce.startTime = time.Now().UTC().Add(-24 * time.Hour)

	if ce.HealthDetail() == "" {
		t.Fatal("expected an emitter that has not been initialized for a day to be reported")
	}

	nodeStats := &emitter.NodeStatsSummary{Stats: []*statsv1.Summary{{Node: statsv1.NodeStats{NodeName: "node-1"}}}}
	if err := ce.Init(initTestSnapshot(defaultNamespace("cluster-uid"), nodeStats)); err != nil {
		t.Fatal(err)
	}

	if detail := ce.HealthDetail(); detail != "" {
		t.Errorf("expected nothing to report once Init has succeeded, got %q", detail)
	}
}

func TestFailedInitDoesNotMarkTheEmitterInitialized(t *testing.T) {
	ce, _, _ := newInitTestEmitter(t)
	ce.startTime = time.Now().UTC().Add(-24 * time.Hour)

	if err := ce.Init(initTestSnapshot(defaultNamespace("cluster-uid"), nil)); err == nil {
		t.Fatal("expected Init to fail without node stats")
	}

	if ce.HealthDetail() == "" {
		t.Error("an emitter whose Init keeps failing is still not initialized")
	}
}

// A failed Init must not start the staleness clock that Healthy() uses. Otherwise an emitter whose Init keeps
// failing would get the pod restarted once the clock ran out, which takes the other emitters down with it.
func TestFailedInitDoesNotStartTheNodeStatsStalenessClock(t *testing.T) {
	ce, _, _ := newInitTestEmitter(t)

	// node stats are present, but writing the sample fails: a node name with a slash is not a valid file name
	badNode := &emitter.NodeStatsSummary{Stats: []*statsv1.Summary{{Node: statsv1.NodeStats{NodeName: "bad/name"}}}}
	if err := ce.Init(initTestSnapshot(defaultNamespace("cluster-uid"), badNode)); err == nil {
		t.Fatal("expected Init to fail when the stats file cannot be written")
	}

	if !ce.lastSuccessfulNodeCollection.IsZero() {
		t.Errorf("a failed Init must not record a successful node stats collection, got %s", ce.lastSuccessfulNodeCollection)
	}

	goodNode := &emitter.NodeStatsSummary{Stats: []*statsv1.Summary{{Node: statsv1.NodeStats{NodeName: "node-1"}}}}
	if err := ce.Init(initTestSnapshot(defaultNamespace("cluster-uid"), goodNode)); err != nil {
		t.Fatalf("expected Init to succeed, got: %v", err)
	}
	if ce.lastSuccessfulNodeCollection.IsZero() {
		t.Error("a successful Init records the node stats collection")
	}
}

// Init can succeed long after the emitter was built. lastEmission paces Emit and advances one emission interval
// per emission, so Init has to restart it or the emitter would emit on every exporter interval until it caught up.
func TestLateInitRestartsTheEmissionPacing(t *testing.T) {
	ce, _, _ := newInitTestEmitter(t)
	ce.emissionInterval = 3 * time.Minute
	ce.lastEmission = time.Now().UTC().Add(-time.Hour) // built an hour ago, initialized only now

	if ce.shouldDownsample() {
		t.Fatal("test setup: an emitter that is overdue by an hour would emit")
	}

	// the check above advanced lastEmission by one interval, as an emission does. Put it back
	ce.lastEmission = time.Now().UTC().Add(-time.Hour)

	nodeStats := &emitter.NodeStatsSummary{Stats: []*statsv1.Summary{{Node: statsv1.NodeStats{NodeName: "node-1"}}}}
	if err := ce.Init(initTestSnapshot(defaultNamespace("cluster-uid"), nodeStats)); err != nil {
		t.Fatal(err)
	}

	if !ce.shouldDownsample() {
		t.Error("the first exporter interval after Init must not emit: the emission interval has not elapsed")
	}
}

// logIfNeverInitialized must return when the emitter is stopped before the grace period ends, and after the
// grace period whether or not it logged. The log line itself is the same text HealthDetail returns, which
// TestNeverInitializedEmitterIsReportedButStaysHealthy asserts.
func TestLogIfNeverInitializedReturnsOnStopAndAfterTheGracePeriod(t *testing.T) {
	previous := UploadFrequencyDuration
	defer func() { UploadFrequencyDuration = previous }()

	returnsWithin := func(t *testing.T, what string, ce *Emitter, stop <-chan struct{}) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			ce.logIfNeverInitialized(stop)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: logIfNeverInitialized did not return", what)
		}
	}

	// a grace period of 3ms: still uninitialized when it ends
	UploadFrequencyDuration = time.Millisecond
	uninitialized := &Emitter{startTime: time.Now().UTC().Add(-time.Hour)}
	returnsWithin(t, "uninitialized after the grace period", uninitialized, nil)

	// initialized by the time the grace period ends
	initialized := &Emitter{startTime: time.Now().UTC().Add(-time.Hour)}
	initialized.initialized.Store(true)
	returnsWithin(t, "initialized after the grace period", initialized, nil)

	// stopped long before a one hour grace period ends
	UploadFrequencyDuration = time.Hour
	stop := make(chan struct{})
	close(stop)
	returnsWithin(t, "stopped", &Emitter{startTime: time.Now().UTC()}, stop)
}

// Init restarts lastEmission at the current time. With a zero emission interval the downsampling threshold is
// that same instant, so an Emit straight after must not be downsampled just because the clock has not moved.
func TestEmitRightAfterInitIsNotDownsampledWithAZeroInterval(t *testing.T) {
	ce := &Emitter{emissionInterval: 0}

	// the clock is only compared at its resolution, so a single try could pass by luck
	for i := range 2000 {
		ce.lastEmission = time.Now().UTC()
		if ce.shouldDownsample() {
			t.Fatalf("try %d: an Emit straight after lastEmission was set must proceed when the interval is zero", i)
		}
	}
}

// Failing to clean up after a failed Init must not hide why Init failed, and must not stop the retry.
func TestFailedInitReportsTheOriginalErrorWhenCleanupFails(t *testing.T) {
	previous := removeAll
	defer func() { removeAll = previous }()

	var removed []string
	removeAll = func(path string) error {
		removed = append(removed, path)
		return errors.New("cannot remove")
	}

	ce, _, _ := newInitTestEmitter(t)
	err := ce.Init(initTestSnapshot(defaultNamespace("cluster-uid"), nil)) // no node stats: the stats write fails
	if err == nil {
		t.Fatal("expected Init to fail without node stats")
	}
	if err.Error() == "cannot remove" {
		t.Error("the cleanup error replaced the error that made Init fail")
	}
	if len(removed) != 1 || removed[0] != ce.currentSamplePath {
		t.Errorf("expected the sample directory %q to be removed once, got %v", ce.currentSamplePath, removed)
	}
}

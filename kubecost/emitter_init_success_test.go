package kubecost

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ibm/finops-agent/pkg/emitter"
	"github.com/opencost/opencost/core/pkg/clusters"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
)

// newInitableEmitter returns an emitter whose Init can succeed without reaching anything: the S3 client is built
// lazily, the export intervals are a day so no export runs during the test, and heartbeat and diagnostics exports
// are off.
func newInitableEmitter(t *testing.T) *KubecostEmitter {
	t.Helper()

	bucketConfigFile := filepath.Join(t.TempDir(), "bucket.yaml")
	bucketConfig := "type: S3\nconfig:\n  bucket: test-bucket\n  endpoint: 127.0.0.1:1\n  access_key: key\n  secret_key: secret\n  insecure: true\n"
	if err := os.WriteFile(bucketConfigFile, []byte(bucketConfig), 0o600); err != nil {
		t.Fatal(err)
	}

	day := 24 * time.Hour
	return NewKubecostEmitter(nil, nil, &EmitterConfig{
		ClusterUID:       "cluster-uid",
		ClusterName:      "cluster",
		AppName:          "test",
		BucketConfigFile: bucketConfigFile,
		QueryResolution:  time.Minute,
		ExportIntervals: &ExportIntervalConfig{
			AllocationInterval:     day,
			AssetInterval:          day,
			NetworkInsightInterval: day,
			KubeModelInterval:      day,
		},
	})
}

func hourWindow() (time.Time, time.Time, opencost.Window) {
	start := time.Now().UTC().Truncate(time.Hour)
	end := start.Add(time.Hour)
	return start, end, opencost.NewClosedWindow(start, end)
}

func TestInitSucceedsWithACompleteSnapshot(t *testing.T) {
	ke := newInitableEmitter(t)
	_, _, w := hourWindow()

	snapshot := &emitter.ClusterSnapshot{
		ClusterInfo: &clusters.ClusterInfo{ID: "cluster-id"},
		Kubernetes:  &emitter.KubernetesSnapshot{},
		Metrics: &emitter.MetricsSummary{Hourly: []*emitter.MetricsSnapshot{{
			Window:          w,
			PVActiveMinutes: []*source.PVActiveMinutesResult{{}, {}},
		}}},
	}

	if err := ke.Init(snapshot); err != nil {
		t.Fatalf("expected Init to succeed, got: %v", err)
	}
	t.Cleanup(ke.pipelineControllers.Stop)

	if ke.dataSource == nil || ke.costModel == nil || ke.pipelineControllers == nil {
		t.Fatal("expected a successful Init to build the data source, cost model and export controllers")
	}
	if got := ke.dataSource.ClusterInfo().GetClusterInfo()[clusters.ClusterInfoIdKey]; got != "cluster-id" {
		t.Errorf("expected the data source to hold the snapshot's cluster info, got ID %q", got)
	}
}

// Emit hands the snapshot to the data source, which keeps what it holds for every component the snapshot does not
// have. EmitComponents is empty because of this, so a snapshot without metrics or cluster info must not wipe them.
func TestEmitKeepsWhatTheSnapshotDoesNotHold(t *testing.T) {
	ke := newInitableEmitter(t)
	start, end, w := hourWindow()

	err := ke.Init(&emitter.ClusterSnapshot{
		ClusterInfo: &clusters.ClusterInfo{ID: "cluster-id"},
		Kubernetes:  &emitter.KubernetesSnapshot{},
		Metrics: &emitter.MetricsSummary{Hourly: []*emitter.MetricsSnapshot{{
			Window:          w,
			PVActiveMinutes: []*source.PVActiveMinutesResult{{}, {}},
		}}},
	})
	if err != nil {
		t.Fatalf("expected Init to succeed, got: %v", err)
	}
	t.Cleanup(ke.pipelineControllers.Stop)

	// a snapshot where the metrics query failed: Kubernetes is there, cluster info and metrics are not
	if err := ke.Emit(context.Background(), &emitter.ClusterSnapshot{Kubernetes: &emitter.KubernetesSnapshot{}}); err != nil {
		t.Fatalf("expected Emit to succeed, got: %v", err)
	}

	if got := ke.dataSource.ClusterInfo().GetClusterInfo()[clusters.ClusterInfoIdKey]; got != "cluster-id" {
		t.Errorf("cluster info was dropped by a snapshot that did not hold it, got ID %q", got)
	}

	rows, err := ke.dataSource.Metrics().QueryPVActiveMinutes(start, end).Await()
	if err != nil || len(rows) != 2 {
		t.Errorf("the last complete metrics were dropped, got %d rows, err=%v", len(rows), err)
	}
}

package kubecost

import (
	"testing"

	"github.com/ibm/finops-agent/pkg/emitter"
	"github.com/opencost/opencost/core/pkg/clusters"
)

// Nothing listens on the bucket endpoint, so creating the storage fails in the HTTP client, whose
// error prints the request URL with the SAS token in its query.
func TestKubecostEmitterInitRedactsBucketCreationError(t *testing.T) {
	logs := captureLogs(t)
	endpoint := closedPortURL(t) + "/acct"
	config := &EmitterConfig{BucketConfigFile: azureSASBucketConfigFile(t, endpoint), ClusterName: "c", ClusterUID: "u"}
	snapshot := &emitter.ClusterSnapshot{
		ClusterInfo: &clusters.ClusterInfo{},
		Kubernetes:  &emitter.KubernetesSnapshot{},
		Metrics:     &emitter.MetricsSummary{},
	}

	err := NewKubecostEmitter(nil, nil, config).Init(snapshot)

	if err == nil {
		t.Fatal("expected Init to fail: nothing listens on the bucket endpoint")
	}
	// the failure is still reported, with the endpoint it could not reach
	assertContainsAll(t, "returned error", err.Error(), "failed to create bucket storage", "create AZURE client", endpoint+"/c", "dial tcp")
	assertContainsAll(t, "log", logs.String(), "Failed to create export bucket storage", endpoint+"/c")
	assertNoSAS(t, "returned error", err.Error())
	assertNoSAS(t, "log", logs.String())
}

package kubecost

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ibm/finops-agent/pkg/emitter"
)

// The exporter calls Init again on the next interval when it fails. A failed Init must therefore leave the
// emitter exactly as it found it, so that Emit is never reached with a half-built emitter and a later Init
// starts from scratch.
func TestInitFailureLeavesTheEmitterUntouched(t *testing.T) {
	dir := t.TempDir()
	invalid := filepath.Join(dir, "invalid.yaml")
	if err := os.WriteFile(invalid, []byte("not: [valid"), 0o600); err != nil {
		t.Fatal(err)
	}

	tests := map[string]string{
		"bucket config file is missing": filepath.Join(dir, "missing.yaml"),
		"bucket config is invalid":      invalid,
	}

	for name, bucketConfigFile := range tests {
		t.Run(name, func(t *testing.T) {
			ke := NewKubecostEmitter(nil, nil, &EmitterConfig{BucketConfigFile: bucketConfigFile})
			snapshot := &emitter.ClusterSnapshot{
				Kubernetes: &emitter.KubernetesSnapshot{},
				Metrics:    &emitter.MetricsSummary{},
			}

			// Init is called once per interval until it succeeds
			for attempt := 1; attempt <= 3; attempt++ {
				if err := ke.Init(snapshot); err == nil {
					t.Fatalf("attempt %d: expected Init to fail", attempt)
				}

				if ke.dataSource != nil || ke.costModel != nil || ke.pipelineControllers != nil ||
					ke.heartbeatController != nil || ke.diagController != nil {
					t.Fatalf("attempt %d: a failed Init must not leave the emitter partly built", attempt)
				}
			}
		})
	}
}

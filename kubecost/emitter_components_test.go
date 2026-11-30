package kubecost

import (
	"slices"
	"testing"

	"github.com/ibm/finops-agent/pkg/emitter"
)

func TestRequiredComponents(t *testing.T) {
	var _ emitter.ComponentRequirer = (*KubecostEmitter)(nil)

	got := (&KubecostEmitter{}).RequiredComponents()
	want := []emitter.SnapshotComponent{emitter.ComponentClusterInfo, emitter.ComponentKubernetes, emitter.ComponentMetrics}
	if !slices.Equal(got, want) {
		t.Errorf("expected %v, got %v", want, got)
	}

	if slices.Contains(got, emitter.ComponentNodeStats) {
		t.Error("the kubecost emitter does not read node stats, so a node stats failure must not stop it")
	}
}

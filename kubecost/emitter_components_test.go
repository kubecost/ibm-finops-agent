package kubecost

import (
	"slices"
	"testing"

	"github.com/ibm/finops-agent/pkg/emitter"
)

func TestComponents(t *testing.T) {
	var _ emitter.ComponentRequirer = (*KubecostEmitter)(nil)
	ke := &KubecostEmitter{}

	wantInit := []emitter.SnapshotComponent{emitter.ComponentClusterInfo, emitter.ComponentKubernetes, emitter.ComponentMetrics}
	if got := ke.InitComponents(); !slices.Equal(got, wantInit) {
		t.Errorf("InitComponents() = %v, want %v", got, wantInit)
	}
	if slices.Contains(ke.InitComponents(), emitter.ComponentNodeStats) {
		t.Error("the kubecost emitter does not read node stats, so a node stats failure must not stop it")
	}

	// metrics are all-or-nothing, so one failed query drops them. The emitter must still take the Kubernetes and
	// cluster info updates and keep serving the last complete metrics, so it needs nothing to emit.
	if got := ke.EmitComponents(); len(got) != 0 {
		t.Errorf("EmitComponents() = %v, want none", got)
	}
}

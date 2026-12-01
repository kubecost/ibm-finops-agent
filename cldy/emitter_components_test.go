package cldy

import (
	"slices"
	"testing"

	"github.com/ibm/finops-agent/pkg/emitter"
)

func TestComponents(t *testing.T) {
	var _ emitter.ComponentRequirer = (*Emitter)(nil)
	ce := &Emitter{}

	want := []emitter.SnapshotComponent{emitter.ComponentKubernetes, emitter.ComponentNodeStats}
	if got := ce.InitComponents(); !slices.Equal(got, want) {
		t.Errorf("InitComponents() = %v, want %v", got, want)
	}
	if got := ce.EmitComponents(); !slices.Equal(got, want) {
		t.Errorf("EmitComponents() = %v, want %v", got, want)
	}

	for _, notRead := range []emitter.SnapshotComponent{emitter.ComponentMetrics, emitter.ComponentClusterInfo} {
		if slices.Contains(ce.InitComponents(), notRead) || slices.Contains(ce.EmitComponents(), notRead) {
			t.Errorf("the cloudability emitter does not read %q, so its failure must not stop uploads", notRead)
		}
	}
}

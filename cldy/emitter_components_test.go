package cldy

import (
	"slices"
	"testing"

	"github.com/ibm/finops-agent/pkg/emitter"
)

func TestRequiredComponents(t *testing.T) {
	var _ emitter.ComponentRequirer = (*Emitter)(nil)

	got := (&Emitter{}).RequiredComponents()
	want := []emitter.SnapshotComponent{emitter.ComponentKubernetes, emitter.ComponentNodeStats}
	if !slices.Equal(got, want) {
		t.Errorf("expected %v, got %v", want, got)
	}

	for _, notRead := range []emitter.SnapshotComponent{emitter.ComponentMetrics, emitter.ComponentClusterInfo} {
		if slices.Contains(got, notRead) {
			t.Errorf("the cloudability emitter does not read %q, so its failure must not stop uploads", notRead)
		}
	}
}

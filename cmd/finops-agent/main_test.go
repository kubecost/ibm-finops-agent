package main

import (
	"context"
	"io"
	gohttp "net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/ibm/finops-agent/pkg/emitter"
)

// fakeHealthChecker is a minimal emitter.HealthChecker for exercising the health endpoint.
type fakeHealthChecker struct{ healthy bool }

func (f fakeHealthChecker) Healthy() bool { return f.healthy }

// The following minimal emitters exercise publishHealthCheckers' interface filtering.
type plainEmitter struct{}

func (plainEmitter) ID() emitter.EmitterID                                { return "plain" }
func (plainEmitter) Init(*emitter.ClusterSnapshot) error                  { return nil }
func (plainEmitter) Emit(context.Context, *emitter.ClusterSnapshot) error { return nil }

type healthyEmitter struct{ plainEmitter }

func (healthyEmitter) Healthy() bool { return true }

type unhealthyEmitter struct{ plainEmitter }

func (unhealthyEmitter) Healthy() bool { return false }

// TestEmitterHealthCheck verifies the health-check aggregation logic across publication states.
func TestEmitterHealthCheck(t *testing.T) {
	var checkers atomic.Pointer[[]emitter.HealthChecker]
	healthCheck := newEmitterHealthCheck(&checkers)

	// Before publication: startup grace, always healthy.
	if !healthCheck() {
		t.Fatalf("expected healthy before checkers published")
	}

	// All healthy.
	allHealthy := []emitter.HealthChecker{fakeHealthChecker{healthy: true}, fakeHealthChecker{healthy: true}}
	checkers.Store(&allHealthy)
	if !healthCheck() {
		t.Fatalf("expected healthy when all checkers report healthy")
	}

	// One unhealthy flips the aggregate.
	oneUnhealthy := []emitter.HealthChecker{fakeHealthChecker{healthy: true}, fakeHealthChecker{healthy: false}}
	checkers.Store(&oneUnhealthy)
	if healthCheck() {
		t.Fatalf("expected unhealthy when a checker reports unhealthy")
	}

	// Empty published list is healthy (no checkers to fail).
	empty := []emitter.HealthChecker{}
	checkers.Store(&empty)
	if !healthCheck() {
		t.Fatalf("expected healthy for empty checker list")
	}
}

// TestPublishHealthCheckers ensures only HealthChecker-implementing emitters are published.
func TestPublishHealthCheckers(t *testing.T) {
	var checkers atomic.Pointer[[]emitter.HealthChecker]

	emitters := []emitter.Emitter{
		healthyEmitter{},   // implements HealthChecker
		plainEmitter{},     // does not implement HealthChecker
		unhealthyEmitter{}, // implements HealthChecker
	}

	publishHealthCheckers(&checkers, emitters)

	published := checkers.Load()
	if published == nil {
		t.Fatalf("expected checkers to be published")
	}
	if len(*published) != 2 {
		t.Fatalf("expected 2 health checkers, got %d", len(*published))
	}
}

// detailEmitter is a healthy emitter that also describes a degraded state.
type detailEmitter struct {
	fakeHealthChecker
	detail string
}

func (d detailEmitter) HealthDetail() string { return d.detail }

func TestHealthzHandler(t *testing.T) {
	tests := map[string]struct {
		healthy    bool
		detail     string
		wantStatus int
		wantBody   string
	}{
		"healthy with nothing to report": {healthy: true, wantStatus: gohttp.StatusOK, wantBody: ""},
		"healthy but degraded":           {healthy: true, detail: "cloudability emitter has not been initialized", wantStatus: gohttp.StatusOK, wantBody: "cloudability emitter has not been initialized\n"},
		"unhealthy":                      {healthy: false, detail: "ignored", wantStatus: gohttp.StatusServiceUnavailable, wantBody: ""},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			handler := healthzHandler(func() bool { return tt.healthy }, func() string { return tt.detail })

			rec := httptest.NewRecorder()
			handler(rec, httptest.NewRequest(gohttp.MethodGet, "/healthz", nil))

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if rec.Body.String() != tt.wantBody {
				t.Errorf("body = %q, want %q", rec.Body.String(), tt.wantBody)
			}
		})
	}
}

func TestEmitterHealthDetail(t *testing.T) {
	var checkers atomic.Pointer[[]emitter.HealthChecker]
	detail := newEmitterHealthDetail(&checkers)

	if got := detail(); got != "" {
		t.Errorf("expected no detail before the checkers are published, got %q", got)
	}

	published := []emitter.HealthChecker{
		fakeHealthChecker{healthy: true}, // does not implement HealthDetailer
		detailEmitter{fakeHealthChecker{healthy: true}, "first"},
		detailEmitter{fakeHealthChecker{healthy: true}, ""}, // nothing to report
		detailEmitter{fakeHealthChecker{healthy: true}, "second"},
	}
	checkers.Store(&published)

	if got := detail(); got != "first; second" {
		t.Errorf("detail = %q, want %q", got, "first; second")
	}
}

// TestHealthzEndpoint wires the published emitters to a real HTTP response, the way main does, rather than
// testing the handler and the aggregation separately.
func TestHealthzEndpoint(t *testing.T) {
	var checkers atomic.Pointer[[]emitter.HealthChecker]
	server := httptest.NewServer(newHealthzHandler(&checkers))
	defer server.Close()

	get := func(t *testing.T) (int, string) {
		t.Helper()
		resp, err := gohttp.Get(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(body)
	}

	// nothing published yet: startup grace
	if status, body := get(t); status != gohttp.StatusOK || body != "" {
		t.Errorf("before publication: status=%d body=%q, want 200 and an empty body", status, body)
	}

	// healthy but degraded: the detail reaches the response and the status stays 200
	degraded := []emitter.HealthChecker{detailEmitter{fakeHealthChecker{healthy: true}, "emitter never initialized"}}
	checkers.Store(&degraded)
	if status, body := get(t); status != gohttp.StatusOK || body != "emitter never initialized\n" {
		t.Errorf("degraded: status=%d body=%q, want 200 and the detail", status, body)
	}

	// unhealthy wins over any detail
	unhealthy := []emitter.HealthChecker{detailEmitter{fakeHealthChecker{healthy: false}, "emitter never initialized"}}
	checkers.Store(&unhealthy)
	if status, body := get(t); status != gohttp.StatusServiceUnavailable || body != "" {
		t.Errorf("unhealthy: status=%d body=%q, want 503 and an empty body", status, body)
	}
}

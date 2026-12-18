package http

import (
	"bufio"
	"fmt"
	"maps"
	"net"
	gohttp "net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// httpMetrics are the metrics that metrics.InitOpencostTelemetry registers for every request.
var httpMetrics = []string{
	"kubecost_http_requests_total",
	"kubecost_http_response_time_seconds",
	"kubecost_http_response_size_bytes",
}

// labels is the label set of one kubecost_http_* series.
type labels struct{ handler, method, code string }

func (l labels) String() string {
	return fmt.Sprintf("{handler=%q, method=%q, code=%q}", l.handler, l.method, l.code)
}

// testRoutes are the routes registered by newTestServer: the mux's own two, and the router's.
var testRoutes = []string{"/version", "/metrics", "/healthz"}

// newTestServer returns the agent's server with a router that holds the agent's own route,
// /healthz. It registers the kubecost_http_* metrics, as the agent does at startup.
func newTestServer() *gohttp.Server {
	metrics.InitOpencostTelemetry(&metrics.MetricsConfig{}) // registers once per process
	router := httprouter.New()
	router.HandlerFunc(gohttp.MethodGet, "/healthz", func(gohttp.ResponseWriter, *gohttp.Request) {})
	return NewHttpServer(router, 0)
}

// recorded returns, for each kubecost_http_* metric, the number of requests each series recorded.
func recorded(t *testing.T) map[string]map[labels]uint64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]map[labels]uint64{}
	for _, name := range httpMetrics {
		out[name] = map[labels]uint64{}
	}
	for _, mf := range families {
		series, ok := out[mf.GetName()]
		if !ok {
			continue
		}
		for _, m := range mf.GetMetric() {
			var l labels
			for _, lp := range m.GetLabel() {
				switch lp.GetName() {
				case "handler":
					l.handler = lp.GetValue()
				case "method":
					l.method = lp.GetValue()
				case "code":
					l.code = lp.GetValue()
				}
			}
			series[l] = requestCount(m)
		}
	}
	return out
}

func requestCount(m *dto.Metric) uint64 {
	switch {
	case m.Counter != nil:
		return uint64(m.GetCounter().GetValue())
	case m.Histogram != nil:
		return m.GetHistogram().GetSampleCount()
	case m.Summary != nil:
		return m.GetSummary().GetSampleCount()
	}
	return 0
}

// route is the handler and method labels of a series, whatever its status code.
type route struct{ handler, method string }

// shortfall lists the routes of want for which a metric has not yet recorded, since before, the
// wanted number of requests.
func shortfall(before, now map[string]map[labels]uint64, want map[route]uint64) []string {
	var missing []string
	for _, name := range httpMetrics {
		got := map[route]uint64{}
		for l, n := range now[name] {
			got[route{l.handler, l.method}] += n - before[name][l]
		}
		for r, n := range want {
			if got[r] < n {
				missing = append(missing, fmt.Sprintf("%s{handler=%q, method=%q} recorded %d requests, want %d",
					name, r.handler, r.method, got[r], n))
			}
		}
	}
	slices.Sort(missing)
	return missing
}

// serve sends reqs to h, then waits until each kubecost_http_* metric has recorded at least the
// wanted requests per route. The metrics are updated asynchronously, and other tests may add
// requests too. It returns the recorded requests from before and after.
func serve(t *testing.T, h gohttp.Handler, reqs []*gohttp.Request, want map[route]uint64) (before, now map[string]map[labels]uint64) {
	t.Helper()
	before = recorded(t)
	for _, req := range reqs {
		h.ServeHTTP(httptest.NewRecorder(), req)
	}
	deadline := time.Now().Add(5 * time.Second)
	now = recorded(t)
	for len(shortfall(before, now, want)) > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
		now = recorded(t)
	}
	for _, missing := range shortfall(before, now, want) {
		t.Error(missing)
	}
	return before, now
}

// N distinct request paths add at most one series per registered route, plus one for everything
// else, to each kubecost_http_* metric (M2).
func TestNewHttpServer_MetricSeriesAreBounded(t *testing.T) {
	srv := newTestServer()

	const n = 100
	var reqs []*gohttp.Request
	for _, path := range testRoutes {
		reqs = append(reqs, httptest.NewRequest(gohttp.MethodGet, path, nil))
	}
	for i := range n {
		reqs = append(reqs,
			httptest.NewRequest(gohttp.MethodGet, fmt.Sprintf("/no-such-route-%d", i), nil),
			httptest.NewRequest(gohttp.MethodGet, fmt.Sprintf("/healthz/%d", i), nil),
		)
	}
	want := map[route]uint64{
		{"/version", "GET"}:  1,
		{"/metrics", "GET"}:  1,
		{"/healthz", "GET"}:  1,
		{"unmatched", "GET"}: 2 * n,
	}
	before, now := serve(t, srv.Handler, reqs, want)

	for _, name := range httpMetrics {
		// Only GET series count: other tests send other methods and may still be recording them.
		var added []string
		for l, count := range now[name] {
			if l.method == gohttp.MethodGet && count > before[name][l] {
				added = append(added, l.String())
			}
		}
		slices.Sort(added)
		if len(added) > len(testRoutes)+1 {
			t.Errorf("%s: %d distinct paths added %d series, want at most %d (registered routes + 1); the first are %v",
				name, 2*n, len(added), len(testRoutes)+1, added[:5])
		}
	}
}

// Whatever the path and method of a request, the handler label is a registered route or
// "unmatched", and the method label is a standard method or "OTHER" (M2).
func TestNewHttpServer_MetricLabelValuesAreBounded(t *testing.T) {
	srv := newTestServer()

	const n = 100
	var reqs []*gohttp.Request
	for i := range n {
		reqs = append(reqs,
			httptest.NewRequest(fmt.Sprintf("METHOD%d", i), "/healthz", nil),
			httptest.NewRequest(gohttp.MethodGet, fmt.Sprintf("/%d/../version", i), nil), // the mux redirects it to /version
		)
	}
	want := map[route]uint64{
		{"unmatched", "OTHER"}: n,
		{"/version", "GET"}:    n,
	}
	_, now := serve(t, srv.Handler, reqs, want)

	allowedHandlers := map[string]bool{"unmatched": true}
	for _, path := range testRoutes {
		allowedHandlers[path] = true
	}
	allowedMethods := map[string]bool{"OTHER": true}
	for _, m := range []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "CONNECT", "OPTIONS", "TRACE"} {
		allowedMethods[m] = true
	}
	for _, name := range httpMetrics {
		badHandlers, badMethods := map[string]bool{}, map[string]bool{}
		for l := range now[name] {
			if !allowedHandlers[l.handler] {
				badHandlers[l.handler] = true
			}
			if !allowedMethods[l.method] {
				badMethods[l.method] = true
			}
		}
		if len(badHandlers) > 0 {
			t.Errorf("%s has %d handler labels that are not a registered route or %q, for example %q",
				name, len(badHandlers), "unmatched", firstKey(badHandlers))
		}
		if len(badMethods) > 0 {
			t.Errorf("%s has %d method labels that are not a standard method or %q, for example %q",
				name, len(badMethods), "OTHER", firstKey(badMethods))
		}
	}
}

func firstKey(m map[string]bool) string {
	return slices.Sorted(maps.Keys(m))[0]
}

// The server sets timeouts and a header size limit, and rejects an oversized request line on a
// real connection (M2).
func TestNewHttpServer_Limits(t *testing.T) {
	srv := newTestServer()
	if srv.ReadHeaderTimeout != 5*time.Second {
		t.Errorf("ReadHeaderTimeout = %v, want 5s", srv.ReadHeaderTimeout)
	}
	if srv.ReadTimeout <= 0 || srv.WriteTimeout <= 0 || srv.IdleTimeout <= 0 {
		t.Errorf("ReadTimeout = %v, WriteTimeout = %v, IdleTimeout = %v, want all set",
			srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout)
	}
	if srv.ReadTimeout < srv.ReadHeaderTimeout {
		t.Errorf("ReadTimeout %v is shorter than ReadHeaderTimeout %v", srv.ReadTimeout, srv.ReadHeaderTimeout)
	}
	if srv.MaxHeaderBytes != 16<<10 {
		t.Errorf("MaxHeaderBytes = %d, want %d", srv.MaxHeaderBytes, 16<<10)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	tests := []struct {
		name    string
		pathLen int
		want    int
	}{
		{"ordinary request line", 1 << 10, gohttp.StatusNotFound},
		{"request line over the header limit", 64 << 10, gohttp.StatusRequestHeaderFieldsTooLarge},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
				t.Fatal(err)
			}
			// Write from another goroutine: the server may answer before it has read the whole request.
			go func() {
				_, _ = fmt.Fprintf(conn, "GET /%s HTTP/1.1\r\nHost: agent\r\nConnection: close\r\n\r\n",
					strings.Repeat("a", tt.pathLen-1))
			}()
			resp, err := gohttp.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tt.want {
				t.Errorf("request line with a %d-byte path: status %d, want %d", tt.pathLen, resp.StatusCode, tt.want)
			}
		})
	}
}

// Nothing on the agent's port is meant for browsers, so no response carries CORS headers (M2).
func TestNewHttpServer_NoCORSHeaders(t *testing.T) {
	srv := newTestServer()
	for _, path := range []string{"/version", "/metrics", "/healthz", "/no-such-route"} {
		get := httptest.NewRequest(gohttp.MethodGet, path, nil)
		get.Header.Set("Origin", "https://example.com")
		preflight := httptest.NewRequest(gohttp.MethodOptions, path, nil)
		preflight.Header.Set("Origin", "https://example.com")
		preflight.Header.Set("Access-Control-Request-Method", gohttp.MethodGet)

		for _, req := range []*gohttp.Request{get, preflight} {
			rec := httptest.NewRecorder()
			srv.Handler.ServeHTTP(rec, req)
			for name, values := range rec.Header() {
				if strings.HasPrefix(name, "Access-Control-") {
					t.Errorf("%s %s with an Origin header: response has %s: %q", req.Method, path, name, values)
				}
			}
		}
	}
}

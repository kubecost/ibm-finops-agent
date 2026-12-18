package http

import (
	"net/http"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/kubecost/events"
	"github.com/opencost/opencost/pkg/metrics"
)

// unmatchedRoute is the handler label of every request that no registered route serves, so that
// request paths cannot create new metric series. OpenCost uses the same value upstream.
const unmatchedRoute = "unmatched"

// responseMetricMiddleware serves mux and records the kubecost_http_* metrics of each request. It
// dispatches the same event as metrics.ResponseMetricMiddleware, which in the pinned OpenCost
// (v1.121.5) labels requests with their raw path. Here the handler label comes from routeLabel and
// the method label from boundedMethod, so both have a fixed set of values.
//
// TODO: OpenCost bounds these labels itself in versions after v1.121.5. Once the pinned OpenCost
// includes that change, metrics.ResponseMetricMiddleware takes a route resolver as its second
// argument, and metrics.NewRouteResolver(mux, router) supplies it. Then replace this file with
// metrics.ResponseMetricMiddleware(mux, metrics.NewRouteResolver(mux, router)).
func responseMetricMiddleware(mux *http.ServeMux, router *httprouter.Router) http.Handler {
	dispatcher := events.GlobalDispatcherFor[metrics.HttpHandlerMetricEvent]()

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Resolve the labels before serving, because httprouter rewrites r.URL.Path when it redirects.
		route := routeLabel(mux, router, r)
		method := boundedMethod(r.Method)

		rec := &responseRecorder{ResponseWriter: w, code: http.StatusOK}
		start := time.Now()
		mux.ServeHTTP(rec, r)

		dispatcher.Dispatch(metrics.HttpHandlerMetricEvent{
			Handler:      route,
			Method:       method,
			Code:         rec.code,
			ResponseTime: time.Since(start),
			ResponseSize: rec.size,
		})
	})
}

// routeLabel returns the handler label of r: the pattern of the mux entry that serves it (such as
// "/metrics"), the router route that serves it (such as "/healthz"), or unmatchedRoute. A router
// route with parameters is labelled unmatchedRoute too: httprouter does not report which route
// matched, and the agent registers no such routes.
func routeLabel(mux *http.ServeMux, router *httprouter.Router, r *http.Request) string {
	_, pattern := mux.Handler(r)
	switch pattern {
	case "":
		return unmatchedRoute
	case "/":
		if handle, params, _ := router.Lookup(r.Method, r.URL.Path); handle != nil && len(params) == 0 {
			return r.URL.Path // a route without parameters matches only its own path
		}
		return unmatchedRoute
	default:
		return pattern
	}
}

// boundedMethod returns method if it is a standard HTTP method and "OTHER" otherwise, because a
// client can send any token as the method.
func boundedMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return method
	}
	return "OTHER"
}

// responseRecorder records the status code and body size of a response.
type responseRecorder struct {
	http.ResponseWriter
	code        int
	size        uint64
	wroteHeader bool
}

func (rec *responseRecorder) WriteHeader(code int) {
	if !rec.wroteHeader {
		rec.code = code
		rec.wroteHeader = true
	}
	rec.ResponseWriter.WriteHeader(code)
}

func (rec *responseRecorder) Write(b []byte) (int, error) {
	rec.wroteHeader = true
	n, err := rec.ResponseWriter.Write(b)
	rec.size += uint64(n)
	return n, err
}

// Unwrap gives http.ResponseController access to the underlying ResponseWriter.
func (rec *responseRecorder) Unwrap() http.ResponseWriter {
	return rec.ResponseWriter
}

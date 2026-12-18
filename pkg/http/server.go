package http

import (
	"fmt"
	"net/http"
	"time"

	"github.com/ibm/finops-agent/pkg/version"
	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Limits applied by NewServer, so that no client can hold a connection open indefinitely or send
// an oversized request.
const (
	// readHeaderTimeout bounds the time a client takes to send the request line and headers.
	readHeaderTimeout = 5 * time.Second
	// readTimeout bounds reading the whole request. No handler on the agent's port reads a body.
	readTimeout = 30 * time.Second
	// writeTimeout bounds handling a request and writing its response. The slowest handler is
	// /metrics, which grows with the cluster and which the collector scrapes every 30s by default.
	// net/http/pprof extends it by the duration that a profile or trace asks for.
	writeTimeout = 2 * time.Minute
	// idleTimeout bounds how long a keep-alive connection waits for its next request. It is longer
	// than the default scrape interval, so scrapers can keep reusing their connection.
	idleTimeout = 2 * time.Minute
	// maxHeaderBytes caps the request line and headers. The net/http default is 1 MiB.
	maxHeaderBytes = 16 << 10
)

func Version(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	_, err := fmt.Fprintf(w, "%s", version.Version)
	if err != nil {
		log.Errorf("error retrieving version on api request: %s", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// NewHttpServer returns the agent's HTTP server on port. It serves /version and /metrics, and
// passes every other path to router.
func NewHttpServer(router *httprouter.Router, port int) *http.Server {
	rootMux := http.NewServeMux()
	rootMux.HandleFunc("/version", Version)
	rootMux.Handle("/metrics", promhttp.Handler())
	rootMux.Handle("/", router)
	handler := responseMetricMiddleware(rootMux, router)

	return NewServer(fmt.Sprintf(":%d", port), handler)
}

// NewServer returns an http.Server for addr and handler, with timeouts and a header size limit.
func NewServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
	}
}

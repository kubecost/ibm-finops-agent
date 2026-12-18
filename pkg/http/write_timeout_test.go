package http

import (
	"io"
	"net"
	gohttp "net/http"
	"testing"
	"time"

	"github.com/julienschmidt/httprouter"
)

// slowWriteHandler writes "a", flushes it, waits for delay and then writes "b", so that a write
// deadline shorter than delay cuts the response off after the first byte.
func slowWriteHandler(delay time.Duration) gohttp.HandlerFunc {
	return func(w gohttp.ResponseWriter, _ *gohttp.Request) {
		_, _ = io.WriteString(w, "a")
		_ = gohttp.NewResponseController(w).Flush()
		time.Sleep(delay)
		_, _ = io.WriteString(w, "b")
	}
}

// getFrom serves srv on a loopback listener and returns the body of GET path, or the error that
// reading it returned.
func getFrom(t *testing.T, srv *gohttp.Server, path string) (string, error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	client := &gohttp.Client{Timeout: 10 * time.Second}
	resp, err := client.Get("http://" + ln.Addr().String() + path)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return string(body), err
}

// The agent's collector scrapes its own /metrics over loopback. The write timeout must not cut
// that response off, however long it takes.
func TestNewHttpServer_LoopbackResponsesAreNotCutOff(t *testing.T) {
	const writeTimeout = 200 * time.Millisecond

	router := httprouter.New()
	router.HandlerFunc(gohttp.MethodGet, "/slow", slowWriteHandler(3*writeTimeout))
	srv := NewHttpServer(router, 0)
	srv.WriteTimeout = writeTimeout

	body, err := getFrom(t, srv, "/slow")
	if err != nil || body != "ab" {
		t.Fatalf("GET /slow over loopback = %q, %v; want the whole body %q and no error", body, err, "ab")
	}
}

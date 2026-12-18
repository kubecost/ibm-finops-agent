package http

import (
	gohttp "net/http"
	"testing"
	"time"
)

func TestIsLoopback(t *testing.T) {
	cases := map[string]bool{
		"127.0.0.1:9003":          true,
		"127.5.6.7:1":             true,
		"[::1]:9003":              true,
		"[::ffff:127.0.0.1]:9003": true,
		"10.0.0.1:9003":           false,
		"[fe80::1%eth0]:9003":     false,
		"[2001:db8::1]:9003":      false,
		"localhost:9003":          false, // RemoteAddr is always an address, never a name
		"127.0.0.1":               false, // no port
		"":                        false,
	}
	for addr, want := range cases {
		if got := isLoopback(addr); got != want {
			t.Errorf("isLoopback(%q) = %v, want %v", addr, got, want)
		}
	}
}

// Requests that do not come from a loopback address keep the write timeout.
func TestWithoutWriteTimeoutForLoopback_KeepsTimeoutForOtherClients(t *testing.T) {
	const writeTimeout = 200 * time.Millisecond

	// The test client connects over loopback, so present the request as coming from a pod IP.
	fromPodIP := func(next gohttp.Handler) gohttp.Handler {
		return gohttp.HandlerFunc(func(w gohttp.ResponseWriter, r *gohttp.Request) {
			r.RemoteAddr = "10.0.0.1:41000"
			next.ServeHTTP(w, r)
		})
	}
	srv := NewServer("", fromPodIP(withoutWriteTimeoutForLoopback(slowWriteHandler(3*writeTimeout))))
	srv.WriteTimeout = writeTimeout

	body, err := getFrom(t, srv, "/")
	if err == nil && body == "ab" {
		t.Fatalf("GET from a pod IP = %q with no error; want the response cut off by the write timeout", body)
	}
}

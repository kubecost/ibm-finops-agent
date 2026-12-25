package cldy

import (
	"crypto/tls"
	"errors"
	"io"
	stdlog "log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

// selfSignedOrigin is a TLS server whose certificate no client trusts by default. It stands in for
// any endpoint the Cloudability client talks to, whether it is reached through the proxy or directly.
func selfSignedOrigin(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.Config.ErrorLog = stdlog.New(io.Discard, "", 0) // refused handshakes are expected here
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// connectRelay is a minimal outbound proxy: it tunnels CONNECT requests to their target and counts
// them, so a test can tell which requests took the proxy path.
func connectRelay(t *testing.T) (*url.URL, *atomic.Int32) {
	t.Helper()
	connects := new(atomic.Int32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT only", http.StatusMethodNotAllowed)
			return
		}
		connects.Add(1)
		upstream, err := net.DialTimeout("tcp", r.Host, 2*time.Second)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			_ = upstream.Close()
			http.Error(w, "cannot hijack", http.StatusInternalServerError)
			return
		}
		client, _, err := hijacker.Hijack()
		if err != nil {
			_ = upstream.Close()
			return
		}
		_, _ = client.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
		go func() {
			_, _ = io.Copy(upstream, client)
			_ = upstream.Close()
		}()
		_, _ = io.Copy(client, upstream)
		_ = client.Close()
	}))
	t.Cleanup(srv.Close)
	proxyURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parsing the relay URL: %v", err)
	}
	return proxyURL, connects
}

// isCertVerificationError reports whether err is a refused server certificate.
func isCertVerificationError(err error) bool {
	var verifyErr *tls.CertificateVerificationError
	return errors.As(err, &verifyErr)
}

// With USE_PROXY_FOR_GETTING_UPLOAD_URL_ONLY the presigned upload goes direct. CLOUDABILITY_OUTBOUND_PROXY_INSECURE
// is about the proxy path, so the direct request must still verify the server certificate.
func TestProxyInsecureDoesNotApplyToDirectRequests(t *testing.T) {
	origin := selfSignedOrigin(t)
	unusedProxy := &url.URL{Scheme: "http", Host: "127.0.0.1:1"} // a direct request never dials it
	client := NewApptioClient(ApptioConfig{
		ProxyURL:                        unusedProxy,
		ProxyInsecure:                   true,
		UseProxyForGettingUploadURLOnly: true,
		Timeout:                         5 * time.Second,
	}).client

	resp, err := client.Get(origin.URL + "/presigned/sample.tgz?X-Amz-Signature=x")
	if err == nil {
		_ = resp.Body.Close()
		t.Fatalf("direct request to a server with an untrusted certificate succeeded with status %d", resp.StatusCode)
	}
	if !isCertVerificationError(err) {
		t.Fatalf("direct request failed for a reason other than certificate verification: %v", err)
	}
}

// ProxyInsecure keeps its meaning for requests that do take the proxy path, and which requests those are
// is decided by BuildProxyFunc.
func TestProxyInsecureAppliesOnlyToProxiedRequests(t *testing.T) {
	origin := selfSignedOrigin(t)
	const presignedPath = "/presigned/sample.tgz"

	tests := []struct {
		name          string
		insecure      bool
		uploadURLOnly bool
		paths         []string
		viaProxy      bool // the request takes the proxy path
		wantVerifyErr bool // the server certificate is refused
	}{
		{
			name:          "requests for the upload URL skip verification",
			insecure:      true,
			uploadURLOnly: true,
			paths:         []string{clustersUploadEndpoint, apikeyloginEndpoint, metricsSampleEndpoint},
			viaProxy:      true,
		},
		{
			name:          "requests for the upload URL verify when the proxy is not insecure",
			uploadURLOnly: true,
			paths:         []string{clustersUploadEndpoint, apikeyloginEndpoint, metricsSampleEndpoint},
			viaProxy:      true,
			wantVerifyErr: true,
		},
		{
			name:     "every request skips verification when all requests use the proxy",
			insecure: true,
			paths:    []string{clustersUploadEndpoint, presignedPath},
			viaProxy: true,
		},
		{
			name:          "the direct upload verifies when the proxy is insecure",
			insecure:      true,
			uploadURLOnly: true,
			paths:         []string{presignedPath},
			wantVerifyErr: true,
		},
		{
			name:          "the direct upload verifies when the proxy is not insecure",
			uploadURLOnly: true,
			paths:         []string{presignedPath},
			wantVerifyErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, path := range tt.paths {
				proxyURL, connects := connectRelay(t)
				client := NewApptioClient(ApptioConfig{
					ProxyURL:                        proxyURL,
					ProxyInsecure:                   tt.insecure,
					UseProxyForGettingUploadURLOnly: tt.uploadURLOnly,
					Timeout:                         5 * time.Second,
				}).client
				t.Cleanup(client.CloseIdleConnections)

				resp, err := client.Get(origin.URL + path)
				if err == nil {
					_ = resp.Body.Close()
				}

				if got := connects.Load() > 0; got != tt.viaProxy {
					t.Errorf("%s: request took the proxy path = %v, want %v", path, got, tt.viaProxy)
				}
				switch {
				case tt.wantVerifyErr && !isCertVerificationError(err):
					t.Errorf("%s: want a certificate verification error, got %v", path, err)
				case !tt.wantVerifyErr && err != nil:
					t.Errorf("%s: request failed: %v", path, err)
				case !tt.wantVerifyErr && resp.StatusCode != http.StatusOK:
					t.Errorf("%s: status = %d, want %d", path, resp.StatusCode, http.StatusOK)
				}
			}
		})
	}
}

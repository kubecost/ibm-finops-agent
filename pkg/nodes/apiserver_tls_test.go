package nodes

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// useClusterCA points clusterCAFile at a file holding cert for the rest of the test.
func useClusterCA(t *testing.T, cert *x509.Certificate) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	orig := clusterCAFile
	clusterCAFile = path
	t.Cleanup(func() { clusterCAFile = orig })
}

// unrelatedCA returns a self-signed CA certificate that signed nothing the tests serve.
func unrelatedCA(t *testing.T) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "unrelated test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func expectCertificateRejected(t *testing.T, who string, err error) {
	t.Helper()
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); !ok {
		t.Errorf("%s request error = %v, want a certificate verification error", who, err)
	}
}

// The API-server client verifies the server against the cluster CA whether or not INSECURE is set.
// INSECURE turns off verification for direct kubelet requests only.
func TestInClusterClient_VerifiesAgainstClusterCA(t *testing.T) {
	for _, insecure := range []string{"true", "false"} {
		t.Run("INSECURE="+insecure, func(t *testing.T) {
			setTokenTestEnv(t)
			t.Setenv("CLOUDABILITY_INSECURE", insecure)
			server := newTokenRecorder(t, true, http.StatusOK, "node-a")

			// The server's certificate chains to the cluster CA: both clients accept it.
			useClusterCA(t, server.srv.Certificate())
			cfg, err := NewNodeClientConfigFromEnv()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := cfg.InClusterClient.makeRequest(http.MethodGet, server.srv.URL, testInClusterToken); err != nil {
				t.Errorf("API-server request to a server signed by the cluster CA failed: %v", err)
			}
			if _, err := cfg.DirectNodeClient.makeRequest(http.MethodGet, server.srv.URL, testKubeletToken); err != nil {
				t.Errorf("kubelet request to a server signed by the cluster CA failed: %v", err)
			}

			// The server's certificate does not chain to the cluster CA: the API-server client
			// rejects it, and the kubelet client accepts it only with INSECURE set.
			useClusterCA(t, unrelatedCA(t))
			cfg, err = NewNodeClientConfigFromEnv()
			if err != nil {
				t.Fatal(err)
			}
			_, err = cfg.InClusterClient.makeRequest(http.MethodGet, server.srv.URL, testInClusterToken)
			expectCertificateRejected(t, "API-server", err)
			_, err = cfg.DirectNodeClient.makeRequest(http.MethodGet, server.srv.URL, testKubeletToken)
			want := []string{"bearer " + testInClusterToken, "bearer " + testKubeletToken}
			if insecure == "true" {
				if err != nil {
					t.Errorf("kubelet request with INSECURE set failed: %v", err)
				}
				want = append(want, "bearer "+testKubeletToken)
			} else {
				expectCertificateRejected(t, "kubelet", err)
			}

			// A rejected handshake means the request, and its token, never reached the server.
			expectReceived(t, "server", server, want...)
		})
	}
}

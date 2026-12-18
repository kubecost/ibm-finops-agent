package nodes

import (
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/ibm/finops-agent/pkg/cluster"
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
)

const (
	// kubeletTokenFileEnv is the agreed name of the kubelet-only token setting. The chart sets it.
	kubeletTokenFileEnv = "CLOUDABILITY_KUBELET_TOKEN_FILE"
	testInClusterToken  = "in-cluster-token"
	testKubeletToken    = "kubelet-token"
)

// tokenRecorder stands in for a kubelet or for the API server. It records the Authorization header
// of every request it receives and answers with a stats summary for nodeName.
type tokenRecorder struct {
	srv      *httptest.Server
	status   int
	nodeName string

	mu   sync.Mutex
	auth []string
}

func newTokenRecorder(t *testing.T, useTLS bool, status int, nodeName string) *tokenRecorder {
	t.Helper()
	r := &tokenRecorder{status: status, nodeName: nodeName}
	r.srv = httptest.NewUnstartedServer(http.HandlerFunc(r.serve))
	// Some tests expect the client to reject the handshake; keep those errors out of the output.
	r.srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	if useTLS {
		r.srv.StartTLS()
	} else {
		r.srv.Start()
	}
	t.Cleanup(r.srv.Close)
	return r
}

func (r *tokenRecorder) serve(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.auth = append(r.auth, req.Header.Get("Authorization"))
	r.mu.Unlock()
	w.WriteHeader(r.status)
	_, _ = fmt.Fprintf(w, `{"node":{"nodeName":%q}}`, r.nodeName)
}

// received returns the Authorization headers seen so far, one per request.
func (r *tokenRecorder) received() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.auth)
}

// nodeListCache is a ClusterCache that holds only the given nodes.
type nodeListCache struct {
	cluster.ClusterCache
	nodes []*v1.Node
}

func (c nodeListCache) GetAllNodes() []*v1.Node {
	return c.nodes
}

// nodeServedBy returns a Ready node whose InternalIP and kubelet port are those of srv.
func nodeServedBy(t *testing.T, name string, srv *httptest.Server) *v1.Node {
	t.Helper()
	host, portStr, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatal(err)
	}
	return &v1.Node{
		Name: name,
		Status: v1.NodeStatus{
			Conditions:      []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
			Addresses:       []v1.NodeAddress{{Type: v1.NodeInternalIP, Address: host}},
			DaemonEndpoints: v1.NodeDaemonEndpoints{KubeletEndpoint: v1.DaemonEndpoint{Port: int32(port)}},
		},
	}
}

func writeTokenFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// setTokenTestEnv sets the configuration every test in this file shares. The kubelet stand-in has a
// self-signed certificate, so direct requests skip verification.
func setTokenTestEnv(t *testing.T) {
	t.Setenv("CLUSTER_NAME", "test")
	t.Setenv("CLOUDABILITY_INSECURE", "true")
	// Start with the kubelet token file not set. t.Setenv restores the original value afterwards.
	t.Setenv(kubeletTokenFileEnv, "")
	if err := os.Unsetenv(kubeletTokenFileEnv); err != nil {
		t.Fatal(err)
	}
}

// newTokenTestClient returns a stats client for one node served by kubelet. API-server requests go
// to apiServer, and the in-cluster token is testInClusterToken.
func newTokenTestClient(t *testing.T, kubelet, apiServer *tokenRecorder) *NodeStatsSummaryClient {
	t.Helper()
	cfg, err := NewNodeClientConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	cache := nodeListCache{nodes: []*v1.Node{nodeServedBy(t, kubelet.nodeName, kubelet.srv)}}
	inCluster := &rest.Config{Host: apiServer.srv.URL, BearerTokenFile: writeTokenFile(t, testInClusterToken)}
	return NewNodeStatsSummaryClient(cache, cfg, inCluster)
}

func expectReceived(t *testing.T, who string, r *tokenRecorder, want ...string) {
	t.Helper()
	if got := r.received(); !slices.Equal(got, want) {
		t.Errorf("%s received Authorization headers %q, want %q", who, got, want)
	}
}

// With CLOUDABILITY_KUBELET_TOKEN_FILE set, the kubelet receives that token and never the in-cluster
// token, and requests through the API server keep the in-cluster token.
func TestKubeletTokenFile_UsedOnlyForDirectRequests(t *testing.T) {
	t.Run("kubelet answers", func(t *testing.T) {
		setTokenTestEnv(t)
		// A trailing newline, as from `echo token > file`, is not part of the token.
		tokenFile := writeTokenFile(t, testKubeletToken+"\n")
		t.Setenv(kubeletTokenFileEnv, tokenFile)
		kubelet := newTokenRecorder(t, true, http.StatusOK, "node-a")
		apiServer := newTokenRecorder(t, false, http.StatusOK, "node-a")
		client := newTokenTestClient(t, kubelet, apiServer)

		data, err := client.GetNodeData()
		if err != nil || len(data) != 1 {
			t.Fatalf("GetNodeData() = %d summaries, %v; want 1 summary and no error", len(data), err)
		}

		// The file is read on every poll, so a rotated token is used from the next poll on.
		if err := os.WriteFile(tokenFile, []byte(testKubeletToken+"-rotated"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := client.GetNodeData(); err != nil {
			t.Fatalf("second GetNodeData() error: %v", err)
		}

		expectReceived(t, "kubelet", kubelet, "bearer "+testKubeletToken, "bearer "+testKubeletToken+"-rotated")
		expectReceived(t, "API server", apiServer)
	})

	t.Run("kubelet fails, API server proxy fallback", func(t *testing.T) {
		setTokenTestEnv(t)
		t.Setenv(kubeletTokenFileEnv, writeTokenFile(t, testKubeletToken))
		kubelet := newTokenRecorder(t, true, http.StatusUnauthorized, "node-a")
		apiServer := newTokenRecorder(t, false, http.StatusOK, "node-a")
		client := newTokenTestClient(t, kubelet, apiServer)

		data, err := client.GetNodeData()
		if err != nil || len(data) != 1 {
			t.Fatalf("GetNodeData() = %d summaries, %v; want 1 summary and no error", len(data), err)
		}
		expectReceived(t, "kubelet", kubelet, "bearer "+testKubeletToken)
		expectReceived(t, "API server", apiServer, "bearer "+testInClusterToken)
	})
}

// Without CLOUDABILITY_KUBELET_TOKEN_FILE nothing changes: the kubelet receives the in-cluster token.
func TestKubeletTokenFile_UnsetKeepsInClusterToken(t *testing.T) {
	setTokenTestEnv(t)
	kubelet := newTokenRecorder(t, true, http.StatusOK, "node-a")
	apiServer := newTokenRecorder(t, false, http.StatusOK, "node-a")
	client := newTokenTestClient(t, kubelet, apiServer)

	data, err := client.GetNodeData()
	if err != nil || len(data) != 1 {
		t.Fatalf("GetNodeData() = %d summaries, %v; want 1 summary and no error", len(data), err)
	}
	expectReceived(t, "kubelet", kubelet, "bearer "+testInClusterToken)
	expectReceived(t, "API server", apiServer)
}

// When CLOUDABILITY_KUBELET_TOKEN_FILE is set but cannot be used, the collection fails with an error
// that names the setting, and no request is made: the in-cluster token is never sent to a kubelet
// in its place.
func TestKubeletTokenFile_UnreadableFailsCollection(t *testing.T) {
	for name, path := range map[string]func(t *testing.T) string{
		"missing file": func(t *testing.T) string { return filepath.Join(t.TempDir(), "missing") },
		"empty file":   func(t *testing.T) string { return writeTokenFile(t, "\n") },
	} {
		t.Run(name, func(t *testing.T) {
			setTokenTestEnv(t)
			t.Setenv(kubeletTokenFileEnv, path(t))
			kubelet := newTokenRecorder(t, true, http.StatusOK, "node-a")
			apiServer := newTokenRecorder(t, false, http.StatusOK, "node-a")
			client := newTokenTestClient(t, kubelet, apiServer)

			data, err := client.GetNodeData()
			if err == nil || !strings.Contains(err.Error(), kubeletTokenFileEnv) {
				t.Errorf("GetNodeData() error = %v, want an error naming CLOUDABILITY_KUBELET_TOKEN_FILE", err)
			}
			if len(data) != 0 {
				t.Errorf("GetNodeData() returned %d summaries, want none", len(data))
			}
			expectReceived(t, "kubelet", kubelet)
			expectReceived(t, "API server", apiServer)
		})
	}
}

// With FORCE_KUBE_PROXY set, no request is made to a kubelet, so no token reaches one, whether or not
// a kubelet-only token is configured.
func TestForceKubeProxy_SendsNothingToKubelet(t *testing.T) {
	for name, kubeletTokenFile := range map[string]func(t *testing.T) string{
		"no kubelet token file":      func(*testing.T) string { return "" },
		"kubelet token file":         func(t *testing.T) string { return writeTokenFile(t, testKubeletToken) },
		"missing kubelet token file": func(t *testing.T) string { return filepath.Join(t.TempDir(), "missing") },
	} {
		t.Run(name, func(t *testing.T) {
			setTokenTestEnv(t)
			t.Setenv("CLOUDABILITY_FORCE_KUBE_PROXY", "true")
			t.Setenv(kubeletTokenFileEnv, kubeletTokenFile(t))
			kubelet := newTokenRecorder(t, true, http.StatusOK, "node-a")
			apiServer := newTokenRecorder(t, false, http.StatusOK, "node-a")
			client := newTokenTestClient(t, kubelet, apiServer)

			data, err := client.GetNodeData()
			if err != nil || len(data) != 1 {
				t.Fatalf("GetNodeData() = %d summaries, %v; want 1 summary and no error", len(data), err)
			}
			expectReceived(t, "kubelet", kubelet)
			expectReceived(t, "API server", apiServer, "bearer "+testInClusterToken)
		})
	}
}

// INSECURE applies to direct kubelet requests only. A request through the API server to a server
// whose certificate does not chain to the cluster CA fails the TLS handshake, so the in-cluster token
// is never sent. (The cluster CA file is absent on a workstation and never signs the test server's
// certificate inside a cluster, so this holds wherever the test runs.)
func TestInClusterClient_VerifiesTLSWhenInsecure(t *testing.T) {
	setTokenTestEnv(t)
	t.Setenv("CLOUDABILITY_FORCE_KUBE_PROXY", "true")
	kubelet := newTokenRecorder(t, true, http.StatusOK, "node-a")
	apiServer := newTokenRecorder(t, true, http.StatusOK, "node-a")
	client := newTokenTestClient(t, kubelet, apiServer)

	data, err := client.GetNodeData()
	if err == nil || len(data) != 0 {
		t.Errorf("GetNodeData() = %d summaries, %v; want no summaries and an error", len(data), err)
	}
	expectReceived(t, "kubelet", kubelet)
	expectReceived(t, "API server", apiServer)
}

// repeatByte is an endless reader of one byte value.
type repeatByte byte

func (b repeatByte) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(b)
	}
	return len(p), nil
}

// A response body of up to 64 MiB is read in full; a larger one is an error, not a truncated body.
func TestMakeRequest_BodyLimit(t *testing.T) {
	const limit = 64 << 20
	for _, tc := range []struct {
		size    int64
		wantErr bool
	}{
		{size: limit, wantErr: false},
		{size: limit + 1, wantErr: true},
	} {
		t.Run(strconv.FormatInt(tc.size, 10), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.CopyN(w, repeatByte('a'), tc.size)
			}))
			defer srv.Close()

			client := NewClient(srv.Client(), 0)
			body, err := client.makeRequest(http.MethodGet, srv.URL, "")
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), "limit") {
					t.Errorf("makeRequest() = %d bytes, error %v; want an error about the limit", len(body), err)
				}
				if body != nil {
					t.Errorf("makeRequest() returned %d bytes with the error, want none", len(body))
				}
				return
			}
			if err != nil || int64(len(body)) != tc.size {
				t.Errorf("makeRequest() = %d bytes, error %v; want %d bytes and no error", len(body), err, tc.size)
			}
		})
	}
}

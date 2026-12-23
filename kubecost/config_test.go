package kubecost

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	kcenv "github.com/ibm/finops-agent/kubecost/env"
	"github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/opencost/exporter"
)

func CreateTestBucketConfigFile(t *testing.T, contents string) string {
	dir := t.TempDir()
	testBucketConfigFile := path.Join(dir, "federated-store.yaml")
	err := os.WriteFile(testBucketConfigFile, []byte(contents), 0644)
	if err != nil {
		t.Fatalf("Failed to write test bucket config file: %v", err)
	}

	t.Cleanup(func() {
		if err := os.Remove(testBucketConfigFile); err != nil {
			t.Logf("Failed to remove test bucket config file: %v", err)
		}
	})

	return dir

}

func TestMissingBucketConfigFileValidateConfig(t *testing.T) {
	t.Setenv("CLUSTER_ID", "test-cluster")
	tempDir := os.TempDir()
	t.Setenv(env.ConfigPathEnvVar, tempDir)

	config := NewEmitterConfigFromEnv("cluster-uid")
	if err := ValidateConfig(config); err == nil {
		t.Fatal("Expected ValidateConfig to fail due to missing bucket config file, but it succeeded")
	} else {
		t.Logf("ValidateConfig failed as expected: %v", err)
		msg := err.Error()
		if !strings.Contains(msg, "failed to load bucket configuration file") {
			t.Fatalf("Expected error message to contain 'failed to load bucket configuration file', got: %s", msg)
		}
	}
}

func TestInvalidBucketConfigFileValidateConfig(t *testing.T) {
	tempDir := CreateTestBucketConfigFile(t, `type: GCS
config:
  bucket: unified-agent-test
  service_account: |-
    {
      "type": "service_account",
      "junk": "not valid",
    }`)

	t.Setenv(env.ClusterIDEnvVar, "test-cluster")
	t.Setenv(env.ConfigPathEnvVar, tempDir)

	config := NewEmitterConfigFromEnv("cluster-uid")
	if err := ValidateConfig(config); err == nil {
		t.Fatal("Expected ValidateConfig to fail due to invalid bucket config file, but it succeeded")
	} else {
		t.Logf("ValidateConfig failed as expected: %v", err)
		msg := err.Error()
		if !strings.Contains(msg, "failed to create bucket storage") {
			t.Fatalf("Expected error message to contain 'failed to create bucket storage', got: %s", msg)
		}
	}
}

// sasSecret stands in for the SAS token of an Azure bucket. The storage client sends it as a query
// parameter on every request, so the error of a failed request prints it.
const sasSecret = "SASSECRET"

// logCapture collects the agent's log output while a test runs.
type logCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *logCapture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

func (c *logCapture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

// captureLogs sends the agent's log output to the returned capture until the test ends.
func captureLogs(t *testing.T) *logCapture {
	t.Helper()
	capture := &logCapture{}
	previous := *log.GetLogger()
	logger := log.GetLogger().Output(capture)
	log.SetLogger(&logger)
	t.Cleanup(func() { log.SetLogger(&previous) })
	return capture
}

// closedPortURL returns the base URL of a local port that nothing listens on, so a request to it
// fails at dial time.
func closedPortURL(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return "http://" + address
}

// azureSASBucketConfigFile writes the config of an Azure bucket that is authenticated by a SAS token
// in its connection string, served at blobEndpoint. One try per request keeps a failure quick.
func azureSASBucketConfigFile(t *testing.T, blobEndpoint string) string {
	t.Helper()
	contents := fmt.Sprintf(`type: AZURE
config:
  storage_account: acct
  container: c
  storage_connection_string: "BlobEndpoint=%s;SharedAccessSignature=sv=2022-11-02&sp=rw&sig=%s"
  pipeline_config:
    max_tries: 1
`, blobEndpoint, sasSecret)
	file := filepath.Join(t.TempDir(), "bucket.yaml")
	if err := os.WriteFile(file, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

// assertNoSAS fails the test if text still has the SAS token or the query it travels in.
func assertNoSAS(t *testing.T, what, text string) {
	t.Helper()
	for _, leaked := range []string{sasSecret, "sig=", "sv=2022"} {
		if strings.Contains(text, leaked) {
			t.Errorf("%s still has %q: %s", what, leaked, text)
		}
	}
}

func assertContainsAll(t *testing.T, what, text string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(text, want) {
			t.Errorf("%s is missing %q: %s", what, want, text)
		}
	}
}

// Nothing listens on the bucket endpoint, so creating the storage fails in the HTTP client, whose
// error prints the request URL with the SAS token in its query.
func TestValidateConfigRedactsBucketCreationError(t *testing.T) {
	logs := captureLogs(t)
	endpoint := closedPortURL(t) + "/acct"
	config := &EmitterConfig{BucketConfigFile: azureSASBucketConfigFile(t, endpoint), ClusterName: "c", ClusterUID: "u"}

	err := ValidateConfig(config)

	if err == nil {
		t.Fatal("expected ValidateConfig to fail: nothing listens on the bucket endpoint")
	}
	// the failure is still reported, with the endpoint it could not reach
	assertContainsAll(t, "returned error", err.Error(), "failed to create bucket storage", "create AZURE client", endpoint+"/c", "dial tcp")
	assertContainsAll(t, "log", logs.String(), "Failed to create bucket storage", endpoint+"/c")
	assertNoSAS(t, "returned error", err.Error())
	assertNoSAS(t, "log", logs.String())
}

// The container check passes and then the connection is dropped, so the test write fails in the HTTP
// client with the blob URL, SAS token included, in its error.
func TestValidateConfigRedactsBucketWriteError(t *testing.T) {
	logs := captureLogs(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("restype") == "container" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = conn.Close()
		}
	}))
	t.Cleanup(server.Close)
	endpoint := server.URL + "/acct"
	config := &EmitterConfig{BucketConfigFile: azureSASBucketConfigFile(t, endpoint), ClusterName: "c", ClusterUID: "u"}

	err := ValidateConfig(config)

	if err == nil {
		t.Fatal("expected ValidateConfig to fail: the server drops the test write")
	}
	assertContainsAll(t, "returned error", err.Error(), "failed to write data to bucket storage", endpoint+"/c/")
	assertContainsAll(t, "log", logs.String(), "Failed to write test data", endpoint+"/c/")
	assertNoSAS(t, "returned error", err.Error())
	assertNoSAS(t, "log", logs.String())
}

func TestValidBucketValidateConfig(t *testing.T) {
	t.Skip("Test Requires a Valid Bucket Configuration")

	tempDir := CreateTestBucketConfigFile(t, `<valid bucket config contents>`)

	t.Setenv(env.ClusterIDEnvVar, "test-cluster")
	t.Setenv(env.ConfigPathEnvVar, tempDir)

	config := NewEmitterConfigFromEnv("cluster-uid")
	if err := ValidateConfig(config); err != nil {
		t.Fatalf("ValidateConfig failed: %v", err)
	}
	t.Logf("ValidateConfig succeeded with config")
}

func TestStreamingAndCompressionConfigs(t *testing.T) {
	type expected struct {
		isStreaming      bool
		compressionLevel exporter.ExportCompressionLevel
	}
	type testCase struct {
		isStreaming      string
		compressionLevel string
		exp              expected
	}

	cases := []testCase{
		{
			isStreaming:      "true",
			compressionLevel: "",
			exp:              expected{isStreaming: true, compressionLevel: exporter.ExportCompressionLevelNone},
		},
		{
			isStreaming:      "false",
			compressionLevel: "1",
			exp:              expected{isStreaming: false, compressionLevel: exporter.ExportCompressionLevelNone},
		},
		{
			isStreaming:      "true",
			compressionLevel: "1",
			exp:              expected{isStreaming: true, compressionLevel: exporter.ExportCompressionLevelBestSpeed},
		},
		{
			isStreaming:      "true",
			compressionLevel: "55",
			exp:              expected{isStreaming: true, compressionLevel: exporter.ExportCompressionLevelBestSpeed},
		},
		{
			isStreaming:      "true",
			compressionLevel: "9",
			exp:              expected{isStreaming: true, compressionLevel: exporter.ExportCompressionLevelBestCompression},
		},
		{
			isStreaming:      "true",
			compressionLevel: "-1",
			exp:              expected{isStreaming: true, compressionLevel: exporter.ExportCompressionLevelDefault},
		},
		{
			isStreaming:      "true",
			compressionLevel: "-5",
			exp:              expected{isStreaming: true, compressionLevel: exporter.ExportCompressionLevelBestSpeed},
		},
	}

	for _, c := range cases {
		t.Run(fmt.Sprintf("streaming and compression config stream=%s level=%s", c.isStreaming, c.compressionLevel), func(t *testing.T) {
			tempDir := t.TempDir()
			t.Setenv(env.ClusterIDEnvVar, "test-cluster")
			t.Setenv(env.ConfigPathEnvVar, tempDir)
			t.Setenv(kcenv.StreamingExportEnabledEnvVar, c.isStreaming)
			t.Setenv(kcenv.StreamingExportCompressionLevelEnvVar, c.compressionLevel)

			config := NewEmitterConfigFromEnv("cluster-uid")

			if config.StreamingExportEnabled != c.exp.isStreaming {
				t.Errorf("config.StreamingExportEnabled (%t) != expected (%t)", config.StreamingExportEnabled, c.exp.isStreaming)
				return
			}

			if config.StreamingExportCompressionLevel != c.exp.compressionLevel {
				t.Errorf("config.StreamingExportCompressionLevel (%d) != expected (%d)", config.StreamingExportCompressionLevel, c.exp.compressionLevel)
				return
			}
		})
	}
}

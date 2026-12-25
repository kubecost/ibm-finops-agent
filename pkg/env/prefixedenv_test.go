package env

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/spf13/viper"
)

// deprecatedUnprefixed are the settings whose unprefixed environment name is deprecated.
var deprecatedUnprefixed = []string{
	NodeStatsInsecureEnvVar,
	NodeStatsCertFileEnvVar,
	NodeStatsKeyFileEnvVar,
	NodeStatsLocalProxyEnvVar,
}

// setup makes viper read the process environment, as the agent does at startup, clears the
// variables these tests use, and starts with no deprecation warning logged yet. It returns the
// captured log output.
func setup(t *testing.T) *bytes.Buffer {
	t.Helper()

	viper.Reset()
	viper.AutomaticEnv()
	t.Cleanup(viper.Reset)

	// an empty variable counts as unset
	for _, name := range append(append([]string{}, deprecatedUnprefixed...),
		NodeStatsForceKubeProxyEnvVar, NodeStatsConcurrentPollersEnvVar, NodeStatsBackgroundCollectionEnabledEnvVar,
		NodeStatsClusterNameEnvVar, NodeStatsClusterIDEnvVar, InformerResyncIntervalEnvVar, ParseMetricDataEnvVar) {
		t.Setenv(name, "")
		t.Setenv(CloudabilityPrefix+name, "")
	}

	resetDeprecationWarnings()
	t.Cleanup(resetDeprecationWarnings)

	var buf bytes.Buffer
	previous := *log.GetLogger()
	captured := previous.Output(&buf)
	log.SetLogger(&captured)
	t.Cleanup(func() { log.SetLogger(&previous) })
	return &buf
}

func resetDeprecationWarnings() {
	warnedUnprefixed.Range(func(name, _ any) bool {
		warnedUnprefixed.Delete(name)
		return true
	})
}

func deprecationWarnings(logged *bytes.Buffer, name string) int {
	return strings.Count(logged.String(), "Environment variable "+name+" is deprecated")
}

// A name whose unprefixed form is deprecated: the prefixed form wins, and the unprefixed form is still read.
func TestPrefixedNameWinsOverDeprecatedUnprefixedName(t *testing.T) {
	tests := []struct {
		name string
		get  func() any
		// a value for the case where only one of the two names is set, and what it reads as
		value string
		want  any
		// distinct values for the case where both are set, and what the prefixed one reads as
		prefixedValue, unprefixedValue string
		wantPrefixed                   any
		wantDefault                    any
	}{
		{
			name: NodeStatsInsecureEnvVar,
			get:  func() any { return IsNodeStatsInsecure() },
			// the secure value set under the prefixed name must survive an unrelated INSECURE=true
			value: "true", want: true,
			prefixedValue: "false", unprefixedValue: "true",
			wantPrefixed: false, wantDefault: false,
		},
		{
			name:  NodeStatsCertFileEnvVar,
			get:   func() any { return GetNodeStatsCertFile() },
			value: "/certs/tls.crt", want: "/certs/tls.crt",
			prefixedValue: "/certs/prefixed.crt", unprefixedValue: "/certs/unprefixed.crt",
			wantPrefixed: "/certs/prefixed.crt", wantDefault: "",
		},
		{
			name:  NodeStatsKeyFileEnvVar,
			get:   func() any { return GetNodeStatsKeyFile() },
			value: "/certs/tls.key", want: "/certs/tls.key",
			prefixedValue: "/certs/prefixed.key", unprefixedValue: "/certs/unprefixed.key",
			wantPrefixed: "/certs/prefixed.key", wantDefault: "",
		},
		{
			name:  NodeStatsLocalProxyEnvVar,
			get:   func() any { return GetNodeStatsLocalProxy() },
			value: "http://proxy.local:8001", want: "http://proxy.local:8001",
			prefixedValue: "http://prefixed.local:8001", unprefixedValue: "http://unprefixed.local:8001",
			wantPrefixed: "http://prefixed.local:8001", wantDefault: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Run("default when neither is set", func(t *testing.T) {
				logged := setup(t)
				if got := tt.get(); got != tt.wantDefault {
					t.Errorf("got %v, want %v", got, tt.wantDefault)
				}
				if n := deprecationWarnings(logged, tt.name); n != 0 {
					t.Errorf("logged %d deprecation warnings, want none:\n%s", n, logged)
				}
			})

			t.Run("prefixed name alone", func(t *testing.T) {
				logged := setup(t)
				t.Setenv(CloudabilityPrefix+tt.name, tt.value)
				if got := tt.get(); got != tt.want {
					t.Errorf("got %v, want %v", got, tt.want)
				}
				if n := deprecationWarnings(logged, tt.name); n != 0 {
					t.Errorf("logged %d deprecation warnings, want none:\n%s", n, logged)
				}
			})

			t.Run("unprefixed name alone is still read and warns", func(t *testing.T) {
				logged := setup(t)
				t.Setenv(tt.name, tt.value)
				if got := tt.get(); got != tt.want {
					t.Errorf("got %v, want %v", got, tt.want)
				}
				if n := deprecationWarnings(logged, tt.name); n != 1 {
					t.Errorf("logged %d deprecation warnings, want 1:\n%s", n, logged)
				}
				if !strings.Contains(logged.String(), CloudabilityPrefix+tt.name) {
					t.Errorf("the warning does not name %s:\n%s", CloudabilityPrefix+tt.name, logged)
				}
			})

			t.Run("prefixed name wins when both are set", func(t *testing.T) {
				logged := setup(t)
				t.Setenv(CloudabilityPrefix+tt.name, tt.prefixedValue)
				t.Setenv(tt.name, tt.unprefixedValue)
				if got := tt.get(); got != tt.wantPrefixed {
					t.Errorf("got %v, want %v (the prefixed value)", got, tt.wantPrefixed)
				}
				if n := deprecationWarnings(logged, tt.name); n != 0 {
					t.Errorf("logged %d deprecation warnings, want none:\n%s", n, logged)
				}
			})

		})
	}
}

// The warning appears once per name for the life of the process, however often the setting is read.
func TestDeprecatedUnprefixedNameWarnsOncePerName(t *testing.T) {
	logged := setup(t)
	t.Setenv(NodeStatsInsecureEnvVar, "true")
	t.Setenv(NodeStatsCertFileEnvVar, "/certs/tls.crt")
	t.Setenv(NodeStatsLocalProxyEnvVar, "http://user:s3cr3t@proxy.local:8001")

	for range 3 {
		IsNodeStatsInsecure()
		GetNodeStatsCertFile()
	}
	for _, name := range []string{NodeStatsInsecureEnvVar, NodeStatsCertFileEnvVar} {
		if n := deprecationWarnings(logged, name); n != 1 {
			t.Errorf("%s: logged %d deprecation warnings after repeated reads, want 1", name, n)
		}
	}
	if n := deprecationWarnings(logged, NodeStatsKeyFileEnvVar); n != 0 {
		t.Errorf("%s is not set but %d deprecation warnings were logged", NodeStatsKeyFileEnvVar, n)
	}

	// another name still gets its own warning
	GetNodeStatsLocalProxy()
	GetNodeStatsLocalProxy()
	if n := deprecationWarnings(logged, NodeStatsLocalProxyEnvVar); n != 1 {
		t.Errorf("%s: logged %d deprecation warnings, want 1", NodeStatsLocalProxyEnvVar, n)
	}

	// the warning names the variables and never shows their values
	for _, value := range []string{"/certs/tls.crt", "s3cr3t"} {
		if strings.Contains(logged.String(), value) {
			t.Errorf("the log shows a setting's value %q:\n%s", value, logged)
		}
	}
}

// Settings outside the four deprecated names keep their precedence (the unprefixed name is read
// first) and stay silent: the Helm chart sets some of them unprefixed.
func TestOtherSettingsKeepTheirPrecedenceAndDoNotWarn(t *testing.T) {
	logged := setup(t)

	t.Setenv(NodeStatsBackgroundCollectionEnabledEnvVar, "true")
	t.Setenv(NodeStatsConcurrentPollersEnvVar, "3")
	t.Setenv(CloudabilityPrefix+NodeStatsConcurrentPollersEnvVar, "7") // both set: the unprefixed name still wins
	t.Setenv(NodeStatsClusterIDEnvVar, "cluster-from-id")
	t.Setenv(NodeStatsForceKubeProxyEnvVar, "true")
	t.Setenv(InformerResyncIntervalEnvVar, "5m")
	t.Setenv(ParseMetricDataEnvVar, "true")

	if !IsNodeStatsBackgroundCollectionEnabled() {
		t.Error("NODE_STATS_BG_COLLECTION_ENABLED set unprefixed was not read")
	}
	if got := GetNodeStatsConcurrentPollers(); got != 3 {
		t.Errorf("NUMBER_OF_CONCURRENT_NODE_POLLERS = %d, want 3 (unprefixed name first)", got)
	}
	if got := GetNodeStatsClusterIDName(); got != "cluster-from-id" {
		t.Errorf("CLUSTER_ID = %q, want %q", got, "cluster-from-id")
	}
	if !IsNodeStatsForceKubeProxy() {
		t.Error("FORCE_KUBE_PROXY set unprefixed was not read")
	}
	if got := GetInformerReSyncInterval(); got != 5*time.Minute {
		t.Errorf("INFORMER_RESYNC_INTERVAL = %v, want 5m", got)
	}
	if !GetSanitizeData() {
		t.Error("PARSE_METRIC_DATA set unprefixed was not read")
	}

	t.Setenv(NodeStatsClusterIDEnvVar, "")
	t.Setenv(NodeStatsClusterNameEnvVar, "cluster-from-name")
	if got := GetNodeStatsClusterIDName(); got != "cluster-from-name" {
		t.Errorf("CLUSTER_NAME = %q, want %q", got, "cluster-from-name")
	}

	if logged.Len() != 0 {
		t.Errorf("reading settings that are not deprecated logged output:\n%s", logged)
	}
}

package main

import (
	"context"
	"errors"
	gohttp "net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"

	"github.com/ibm/finops-agent/cldy"
	"github.com/ibm/finops-agent/kubecost"
	"github.com/ibm/finops-agent/pkg/core"
	"github.com/ibm/finops-agent/pkg/emitter"
	"github.com/ibm/finops-agent/pkg/env"
	"github.com/ibm/finops-agent/pkg/http"
	"github.com/ibm/finops-agent/pkg/version"
	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/diagnostics"
	"github.com/opencost/opencost/core/pkg/kubeconfig"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/util/monitor"
	"github.com/spf13/viper"
	"k8s.io/client-go/kubernetes"
)

func initLogging() {
	// Setup viper to read from the env, this allows reading flags from the command line or the env
	// using the format 'LOG_LEVEL'
	viper.AutomaticEnv()
	viper.SetEnvKeyReplacer(strings.NewReplacer("-", "_"))

	log.InitLogging(true)
}

// entry point for finops-agent
func main() {
	initLogging()

	if env.IsAutoMemLimitEnabled() {
		err := monitor.StartMemoryLimiter()
		if err != nil {
			log.Warnf("Auto Memory Limit was Enabled, but failed to start: %s", err)
		}
	}

	log.Infof("Starting IBM Finops Agent version %s", version.FriendlyVersion())

	// Shared application utilities (http router, diagnostics, etc...)
	router := httprouter.New()

	// Profiling endpoints, if enabled, get their own loopback-only listener instead of the
	// cluster-reachable port 9003. kubectl port-forward reaches them.
	if env.IsPProfEnabled() {
		pprofServer := newPprofServer()
		log.Infof("Serving profiling endpoints on %s", pprofServer.Addr)
		go func() {
			err := pprofServer.ListenAndServe()
			if err != nil && !errors.Is(err, gohttp.ErrServerClosed) {
				log.Errorf("Error starting pprof server: %s", err)
			}
		}()
		defer func() {
			err := pprofServer.Close()
			if err != nil {
				log.Errorf("Error closing pprof server: %s", err)
			}
		}()
	}

	diag := diagnostics.NewDiagnosticService()

	// Emitters are constructed after the server starts, so healthCheckers is published
	// atomically once they are all built to avoid a race with /healthz handler goroutines.
	var healthCheckers atomic.Pointer[[]emitter.HealthChecker]
	healthCheck := newEmitterHealthCheck(&healthCheckers)
	router.HandlerFunc(gohttp.MethodGet, "/healthz", healthzHandler(healthCheck))

	var emitters []emitter.Emitter

	// Setup the HTTP server - ensure the goroutine starts before continuing to initialization
	// of the data source and emitters
	started := make(chan struct{})
	server := http.NewHttpServer(router, 9003)
	go func() {
		close(started)

		err := server.ListenAndServe()
		if err != nil {
			log.Errorf("Error starting HTTP server: %s", err)
		}
	}()

	<-started
	defer func() {
		err := server.Shutdown(context.Background())
		if err != nil {
			log.Errorf("Error shutting down HTTP server: %s", err)
		}
	}()

	// Initialize/Bootstrap the Agent Data Source
	emissionInterval := env.GetExporterEmissionInterval()

	// Initialize Kubernetes Client
	kubeConfig, err := kubeconfig.LoadKubeconfig("")
	if err != nil {
		log.Fatalf("Failed to load Kubernetes configuration: %s", err.Error())
	}

	kubeClientset, err := kubernetes.NewForConfig(kubeConfig)
	if err != nil {
		log.Fatalf("Failed to build Kubernetes client: %s", err.Error())
	}

	clusterUID, err := kubeconfig.GetClusterUID(kubeClientset)
	if err != nil {
		log.Fatalf("Failed to determine cluster UID: %s", err)
	}

	dataSource := core.NewAgentDataSource(kubeConfig, kubeClientset, router, diag, emissionInterval)

	// Snapshot configuration will gather specific kubernetes resource requirements
	// from each emitter that is enabled such that we only snapshot the resources that
	// are required by the emitters.
	snapshotConfig := emitter.NewSnapshotConfigFromEnv()

	if env.IsKubecostEmitterEnabled() {
		kubecostEmitterConfig := kubecost.NewEmitterConfigFromEnv(clusterUID)
		kubecostEmitterConfig.QueryResolution = dataSource.OpenCostSource().Resolution()

		if err := kubecost.ValidateConfig(kubecostEmitterConfig); err != nil {
			panic("invalid kubecost emitter config: " + err.Error())
		}

		kubecostCloudProvider := dataSource.OpenCostCloudCostProvider()
		if kubecostCloudProvider == nil {
			panic("Public cloud provider pricing API never initialzed. Set OPENCOST_SOURCE_ENABLED=true.")
		}

		// Update the snapshot config to include the kubecost emitter's required resources
		snapshotConfig = snapshotConfig.WithKubernetesSnapshotConfig(
			emitter.NewKubernetesSnapshotConfigFromEnabled(kubecostEmitterConfig.KubernetesResourcesRequired),
		)

		emitters = append(emitters, kubecost.NewKubecostEmitter(kubecostCloudProvider, diag, kubecostEmitterConfig))
	}

	cldyStop := make(chan struct{})
	defer close(cldyStop)

	if env.IsCloudyEmitterEnabled() {
		cldyConfig, err := cldy.NewEmitterConfigFromEnv()
		if err != nil {
			panic("invalid cloudability emitter config: " + err.Error())
		}

		clusterInfo := dataSource.ClusterMetadata().GetClusterInfo()
		if clusterInfo != nil {
			cldyConfig.ClusterVersion = version.FormatVersionInfo(clusterInfo.Version)
			cldyConfig.ClusterVersionGit = clusterInfo.Version.GitVersion
			cldyConfig.ClusterVersionMajor = clusterInfo.Version.Major
			cldyConfig.ClusterVersionMinor = clusterInfo.Version.Minor
		}

		// Update the snapshot config to include the cloudability emitter's required resources
		snapshotConfig = snapshotConfig.WithKubernetesSnapshotConfig(
			emitter.NewKubernetesSnapshotConfigFromEnabled(cldyConfig.KubernetesResourcesRequired),
		)

		emitters = append(emitters, cldy.NewEmitter(cldyConfig, cldyStop))
	}
	if env.IsTurboEmitterEnabled() {
		log.Infof("Turbonomic emitter not yet implemented.")
		//emitters = append(emitters, emitter.NewTurboEmitter(dataSource))
	}

	// TODO: Uncomment once we have full support for all emitters.
	/*
		if len(emitters) == 0 {
			panic("No emitters enabled!")
		}
	*/

	// Publish the health checkers now that all emitters are constructed. The atomic Store
	// establishes a happens-before edge to the fully-built slice for the /healthz handler
	// goroutines, which read it via healthCheckers.Load().
	publishHealthCheckers(&healthCheckers, emitters)

	snapshotProvider := emitter.NewConcurrentSnapshotProvider(snapshotConfig)
	exporter := emitter.NewExporter(dataSource, snapshotProvider, emitters...)

	if ok := exporter.Start(emissionInterval); !ok {
		panic("Failed to start exporter")
	}

	defer exporter.Stop()

	WaitForSignal()
}

// pprofAddr is where the profiling endpoints listen when PPROF_ENABLED=true. It is a loopback
// address, so the endpoints are reachable from inside the pod (for example through kubectl
// port-forward) but not from the cluster network.
const pprofAddr = "127.0.0.1:6060"

// newPprofServer returns a server for the net/http/pprof endpoints on pprofAddr.
func newPprofServer() *gohttp.Server {
	router := httprouter.New()
	router.HandlerFunc(gohttp.MethodGet, "/debug/pprof/", pprof.Index)
	router.HandlerFunc(gohttp.MethodGet, "/debug/pprof/cmdline", pprof.Cmdline)
	router.HandlerFunc(gohttp.MethodGet, "/debug/pprof/profile", pprof.Profile)
	router.HandlerFunc(gohttp.MethodGet, "/debug/pprof/symbol", pprof.Symbol)
	router.HandlerFunc(gohttp.MethodGet, "/debug/pprof/trace", pprof.Trace)
	router.Handler(gohttp.MethodGet, "/debug/pprof/goroutine", pprof.Handler("goroutine"))
	router.Handler(gohttp.MethodGet, "/debug/pprof/heap", pprof.Handler("heap"))

	return http.NewServer(pprofAddr, router)
}

// healthzHandler returns an HTTP handler for the /healthz liveness endpoint.
// checker is called on each request; returning false causes a 503 response.
func healthzHandler(checker func() bool) gohttp.HandlerFunc {
	return func(w gohttp.ResponseWriter, _ *gohttp.Request) {
		w.Header().Set("Content-Type", "text/plain")
		if !checker() {
			w.WriteHeader(gohttp.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(gohttp.StatusOK)
	}
}

// newEmitterHealthCheck returns a HealthChecker that reports healthy unless a published
// emitter reports unhealthy. The checkers are read through an atomic pointer so the /healthz
// handler goroutines never race with emitter registration on the main goroutine. Before the
// checkers are published (nil pointer) the agent is considered healthy (startup grace).
func newEmitterHealthCheck(checkers *atomic.Pointer[[]emitter.HealthChecker]) func() bool {
	return func() bool {
		published := checkers.Load()
		if published == nil {
			return true
		}
		for _, hc := range *published {
			if !hc.Healthy() {
				return false
			}
		}
		return true
	}
}

// publishHealthCheckers extracts the emitters that implement emitter.HealthChecker and
// atomically publishes them so the /healthz handler can consult them.
func publishHealthCheckers(dst *atomic.Pointer[[]emitter.HealthChecker], emitters []emitter.Emitter) {
	var checkers []emitter.HealthChecker
	for _, e := range emitters {
		if hc, ok := e.(emitter.HealthChecker); ok {
			checkers = append(checkers, hc)
		}
	}
	dst.Store(&checkers)
}

// WaitForSignal waits for a termination signal (SIGINT or SIGTERM) and then exits the program.
func WaitForSignal() {
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, syscall.SIGINT, syscall.SIGTERM)

	done := make(chan struct{}, 1)

	go func() {
		defer close(done)
		<-signalChan
	}()

	<-done
}

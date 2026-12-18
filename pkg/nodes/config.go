package nodes

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ibm/finops-agent/pkg/env"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/spf13/viper"

	v1 "k8s.io/api/core/v1"
)

// KubeletTokenFileEnvVar names a file holding a token used only for direct requests to kubelets.
// It is read only in this prefixed form. When it is unset, direct kubelet requests use the
// in-cluster token, as API-server proxy requests always do.
const KubeletTokenFileEnvVar = "CLOUDABILITY_KUBELET_TOKEN_FILE"

// clusterCAFile is the cluster CA bundle mounted with the pod's ServiceAccount token. A variable so
// that tests can point it at a temporary CA.
var clusterCAFile = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"

func NewNodeClientConfigFromEnv() (NodeClientConfig, error) {
	viper.AutomaticEnv()
	clusterName := env.GetNodeStatsClusterIDName()
	concurrentPollers := env.GetNodeStatsConcurrentPollers()
	insecure := env.IsNodeStatsInsecure()
	certFile := env.GetNodeStatsCertFile()
	keyFile := env.GetNodeStatsKeyFile()
	forceKubeProxy := env.IsNodeStatsForceKubeProxy()
	localProxy := env.GetNodeStatsLocalProxy()
	backgroundNodeCollectionEnabled := env.IsNodeStatsBackgroundCollectionEnabled()
	refreshInterval := env.GetExporterEmissionInterval()

	trimName := strings.TrimSpace(clusterName)
	if trimName == "" {
		return NodeClientConfig{}, fmt.Errorf("cluster name is required and cannot be exclusively whitespace")
	} else if strings.HasPrefix(trimName, "{{") {
		return NodeClientConfig{}, fmt.Errorf("cluster name cannot be a helm value placeholder")
	} else if !utf8.ValidString(trimName){
		return NodeClientConfig{}, fmt.Errorf("cluster name is not a valid unicode string")
	} 

	if concurrentPollers <= 0 {
		return NodeClientConfig{}, fmt.Errorf("number of concurrent pollers is either zero or misconfigured")
	}

	// transport is for direct kubelet requests, apiServerTLSConfig for requests through the API
	// server. INSECURE applies to direct kubelet requests only.
	var transport *http.Transport
	var apiServerTLSConfig *tls.Config
	if insecure {
		transport = transportWithTLSConfig(&tls.Config{
			InsecureSkipVerify: true,
		})

		caCertPool, err := loadClusterCAPool()
		if err != nil {
			// For example when run outside a cluster. A nil pool means the system roots, so the
			// API server is still verified.
			log.Warnf("could not load CA certificate, verifying the API server against the system roots: %v", err)
		}
		apiServerTLSConfig = &tls.Config{
			RootCAs: caCertPool,
		}
	} else {
		caCertPool, err := loadClusterCAPool()
		if err != nil {
			log.Fatalf("could not load CA certificate: %v", err)
		}

		var tlsConfig *tls.Config

		if certFile != "" && keyFile != "" {
			cert, err := tls.LoadX509KeyPair(certFile, keyFile)

			if err != nil {
				log.Fatalf("Unable to load cert: %s key: %s error: %v", certFile, keyFile, err)
			}

			tlsConfig = &tls.Config{
				Certificates: []tls.Certificate{cert},
				RootCAs:      caCertPool,
			}

			transport = transportWithTLSConfig(tlsConfig)
		} else {
			tlsConfig = &tls.Config{
				RootCAs: caCertPool,
			}
			transport = transportWithTLSConfig(tlsConfig)
		}
		apiServerTLSConfig = tlsConfig.Clone()
	}

	return NodeClientConfig{
		ClusterName:       clusterName,
		ConcurrentPollers: concurrentPollers,
		DirectNodeClient:  NewClient(newHttpClient(transport), 0),
		InClusterClient:   NewClient(newHttpClient(transportWithTLSConfig(apiServerTLSConfig)), 0),
		KubeletTokenFile:  os.Getenv(KubeletTokenFileEnvVar),
		ProxyConfig: NodeClientProxyConfig{
			ForceKubeProxy: forceKubeProxy,
			LocalProxy:     localProxy,
		},
		BackgroundNodeCollection: backgroundNodeCollectionEnabled,
		RefreshInterval:          refreshInterval,
	}, nil
}

// loadClusterCAPool reads the cluster CA bundle from clusterCAFile.
func loadClusterCAPool() (*x509.CertPool, error) {
	pemData, err := os.ReadFile(clusterCAFile)
	if err != nil {
		return nil, err
	}

	caCertPool := x509.NewCertPool()
	caCertPool.AppendCertsFromPEM(pemData)
	return caCertPool, nil
}

type NodeClientProxyConfig struct {
	ForceKubeProxy bool
	LocalProxy     string
}

func (nac NodeClientProxyConfig) IsLocalProxy() bool {
	return nac.LocalProxy != ""
}

type NodeClientConfig struct {
	ClusterName              string
	ConcurrentPollers        int
	DirectNodeClient         Client
	InClusterClient          Client
	KubeletTokenFile         string // see KubeletTokenFileEnvVar
	CertFile                 string
	KeyFile                  string
	ProxyConfig              NodeClientProxyConfig
	BackgroundNodeCollection bool
	RefreshInterval          time.Duration
}

// connectionOptions returns the connection methods that are allowed for this node based on config
// settings and cluster composition
func (nac NodeClientConfig) connectionOptions(n v1.Node, nd nodeFetchData) []connectionMethod {
	connectionMethods := make([]connectionMethod, 0)

	// Do not allow direct connection to fargate nodes
	if !nac.ProxyConfig.ForceKubeProxy && !isFargateNode(n) {
		directAPI, err := setupDirectNodeAPI(&n)
		if err != nil {
			log.Warnf("error reaching direct node api %s", err)
		} else {
			connectionMethods = append(connectionMethods, connectionMethod{directAPI, nac.DirectNodeClient, nd.kubeletToken})
		}
	}
	clusterHostURL := nd.ClusterHostURL
	if nac.ProxyConfig.IsLocalProxy() {
		clusterHostURL = nac.ProxyConfig.LocalProxy
	}

	proxyAPI := setupProxyAPI(clusterHostURL, nd.nodeName)
	connectionMethods = append(connectionMethods, connectionMethod{proxyAPI, nac.InClusterClient, nd.bearerToken})
	return connectionMethods
}

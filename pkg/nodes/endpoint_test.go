package nodes

import (
	"net/http"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	v1 "k8s.io/api/core/v1"
)

var _ = Describe("Endpoint formatting", func() {
	Context("proxyAPI.formatEndpoint", func() {
		It("formats the proxy URL correctly", func() {
			p := proxyAPI{clusterHostURL: "https://kubernetes.default", nodeName: "node-1"}
			url := p.formatEndpoint("stats/summary")
			Expect(url).To(Equal("https://kubernetes.default/api/v1/nodes/node-1/proxy/stats/summary"))
		})
	})
})

var _ = Describe("NodeAddress", func() {
	It("returns IP and port for a node with InternalIP", func() {
		node := newTestNode("addr-node", "192.168.1.50", 10250)
		ip, port, err := NodeAddress(node)
		Expect(err).ToNot(HaveOccurred())
		Expect(ip).To(Equal("192.168.1.50"))
		Expect(port).To(Equal(int32(10250)))
	})

	It("returns error for a node without InternalIP", func() {
		node := &v1.Node{
			Name: "no-ip-node",
			Status: v1.NodeStatus{
				Addresses: []v1.NodeAddress{
					{Type: v1.NodeExternalIP, Address: "1.2.3.4"},
				},
			},
		}
		_, _, err := NodeAddress(node)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("could not find internal IP"))
	})
})

var _ = Describe("connectionOptions", func() {
	It("returns both direct and proxy methods by default", func() {
		node := *newTestNode("test-node", "10.0.0.1", 10250)
		config := NodeClientConfig{
			DirectNodeClient: NewClient(&http.Client{}, 0),
			InClusterClient:  NewClient(&http.Client{}, 0),
		}

		nd := nodeFetchData{nodeName: "test-node", ClusterHostURL: "https://k8s:6443"}
		methods := config.connectionOptions(node, nd)
		Expect(methods).To(HaveLen(2))
	})

	It("returns only proxy when ForceKubeProxy is true", func() {
		node := *newTestNode("test-node", "10.0.0.1", 10250)
		config := NodeClientConfig{
			DirectNodeClient: NewClient(&http.Client{}, 0),
			InClusterClient:  NewClient(&http.Client{}, 0),
			ProxyConfig:      NodeClientProxyConfig{ForceKubeProxy: true},
		}

		nd := nodeFetchData{nodeName: "test-node", ClusterHostURL: "https://k8s:6443"}
		methods := config.connectionOptions(node, nd)
		Expect(methods).To(HaveLen(1))
	})

	It("returns only proxy for Fargate nodes", func() {
		node := *newTestNode("fargate", "10.0.0.1", 10250)
		node.Labels["eks.amazonaws.com/compute-type"] = "fargate"
		config := NodeClientConfig{
			DirectNodeClient: NewClient(&http.Client{}, 0),
			InClusterClient:  NewClient(&http.Client{}, 0),
		}

		nd := nodeFetchData{nodeName: "fargate", ClusterHostURL: "https://k8s:6443"}
		methods := config.connectionOptions(node, nd)
		Expect(methods).To(HaveLen(1))
	})
})

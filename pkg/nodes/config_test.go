package nodes

import (
	"github.com/ibm/finops-agent/pkg/env"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/viper"
)

var _ = Describe("Node config", func() {
	BeforeEach(func() {
		t := GinkgoT()
		t.Setenv("CLOUDABILITY_NUMBER_OF_CONCURRENT_NODE_POLLERS", "17")
		t.Setenv("INSECURE", "false")
		t.Setenv("CLOUDABILITY_INSECURE", "true")
		t.Setenv("CLUSTER_NAME", "test")
	})
	It("should return proper values for dual-CLDY environment variables", func() {

		nodeClientConfig, err := NewNodeClientConfigFromEnv()
		Expect(err).ToNot(HaveOccurred())

		// Variable not set, should default
		Expect(nodeClientConfig.ProxyConfig.ForceKubeProxy).To(BeFalse())

		// CLOUDABILITY_ version is set, should not use default
		Expect(nodeClientConfig.ConcurrentPollers).To(BeNumerically("==", 17))

		// INSECURE and CLOUDABILITY_INSECURE are set, should favor CLOUDABILITY_INSECURE
		insecure := env.IsNodeStatsInsecure()
		Expect(insecure).To(BeTrue())
	})

	It("keeps CLOUDABILITY_INSECURE=false when INSECURE=true is set by something else", func() {
		viper.AutomaticEnv() // the agent turns this on at startup
		t := GinkgoT()
		t.Setenv("INSECURE", "true")
		t.Setenv("CLOUDABILITY_INSECURE", "false")

		Expect(env.IsNodeStatsInsecure()).To(BeFalse())
	})
})

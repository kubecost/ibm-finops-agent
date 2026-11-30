package nodes

import (
	"net/url"
	"strconv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("directNode.formatEndpoint", func() {
	DescribeTable("builds a URL that url.Parse accepts",
		func(ip string, port int64, path, wantURL, wantHost string) {
			endpoint := directNode{ip: ip, port: port}.formatEndpoint(path)
			Expect(endpoint).To(Equal(wantURL))

			parsed, err := url.Parse(endpoint)
			Expect(err).ToNot(HaveOccurred())
			Expect(parsed.Scheme).To(Equal("https"))
			Expect(parsed.Host).To(Equal(wantHost))
			Expect(parsed.Hostname()).To(Equal(ip))
			Expect(parsed.Port()).To(Equal(strconv.FormatInt(port, 10)))
		},
		Entry("IPv4", "10.128.15.239", int64(10250), "stats/summary",
			"https://10.128.15.239:10250/stats/summary", "10.128.15.239:10250"),
		Entry("IPv4 with a non-kubelet port", "192.168.1.1", int64(443), "metrics",
			"https://192.168.1.1:443/metrics", "192.168.1.1:443"),
		Entry("IPv4 with an empty path", "10.0.0.1", int64(443), "",
			"https://10.0.0.1:443/", "10.0.0.1:443"),
		Entry("IPv6 global address from issue 164", "2a05:d014:1314:704::a282", int64(10250), "stats/summary",
			"https://[2a05:d014:1314:704::a282]:10250/stats/summary", "[2a05:d014:1314:704::a282]:10250"),
		Entry("IPv6 loopback", "::1", int64(10250), "stats/summary",
			"https://[::1]:10250/stats/summary", "[::1]:10250"),
		Entry("IPv6 unique local address", "fd00::1", int64(443), "metrics",
			"https://[fd00::1]:443/metrics", "[fd00::1]:443"),
		Entry("IPv6 uncompressed address", "2001:db8:85a3:0:0:8a2e:370:7334", int64(8080), "api/v1/health",
			"https://[2001:db8:85a3:0:0:8a2e:370:7334]:8080/api/v1/health", "[2001:db8:85a3:0:0:8a2e:370:7334]:8080"),
	)
})

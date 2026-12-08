package nodes

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"

	"github.com/ibm/finops-agent/pkg/cluster"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/types"
	v1 "k8s.io/api/core/v1"

	"k8s.io/client-go/rest"
)

var _ = Describe("Raw node data", func() {
	var tempBearerFile string
	BeforeEach(func() {
		file, err := os.CreateTemp("", "")
		Expect(err).ToNot(HaveOccurred())
		tempBearerFile = file.Name()

		t := GinkgoT()
		t.Setenv("INSECURE", "true")
		t.Setenv("CLUSTER_NAME", "test")
	})
	AfterEach(func() {
		err := os.RemoveAll(tempBearerFile)
		Expect(err).ToNot(HaveOccurred())
	})
	Context("Raw stats summary data", func() {
		It("can be downloaded directly and converted into stats summary data", func() {
			summaryClient := setupTestNodeStatSummaryClient(tempBearerFile, false, true)

			data, err := summaryClient.GetNodeData()
			Expect(err).ToNot(HaveOccurred())
			Expect(len(data)).To(BeNumerically(">", 0))
			Expect(data[0].Node.NodeName).Should(Equal("directnode"))
		})

		It("can be downloaded through proxy and converted into stats summary data", func() {
			summaryClient := setupTestNodeStatSummaryClient(tempBearerFile, true, false)

			data, err := summaryClient.GetNodeData()
			Expect(err).ToNot(HaveOccurred())
			Expect(len(data)).To(BeNumerically(">", 0))
			Expect(data[0].Node.NodeName).Should(Equal("proxynode"))
		})

		It("returns nothing and error list on failed http requests", func() {
			summaryClient := setupTestNodeStatSummaryClient(tempBearerFile, true, true)

			data, err := summaryClient.GetNodeData()
			Expect(err).To(HaveOccurred())
			Expect(err).To(
				BeUnwrappableErrorWith(
					HaveLen(5),
					HaveEach(MatchError(ContainSubstring("error retrieving node data")))),
			)
			Expect(len(data)).To(BeNumerically("==", 0))
		})
	})

	Context("Get all nodes", func() {
		It("can fetch all available nodes from cache", func() {
			mockConfig := NewMockClusterCache()
			mockNcs := NodeStatsSummaryClient{
				NodeClientConfig{},
				mockConfig,
				"",
				"",
				"",
			}

			nodes := getReadyNodes(mockNcs.cache)
			Expect(len(nodes)).To(BeNumerically("==", 5))
			// Note: Nodes.jsonl isn't in any order
			Expect(nodes[0].ObjectMeta.Name).Should(Equal("nodename4"))
		})

		It("uses the first InternalIP of a dual-stack node for the direct kubelet URL", func() {
			var dualStack *v1.Node
			for _, n := range getReadyNodes(NewMockClusterCache()) {
				if n.Name == "nodename5" {
					dualStack = n
				}
			}
			Expect(dualStack).ToNot(BeNil())

			direct, err := setupDirectNodeAPI(dualStack)
			Expect(err).ToNot(HaveOccurred())
			Expect(direct.formatEndpoint("stats/summary")).To(
				Equal("https://[2001:db8::1]:10250/stats/summary"))
		})
	})

	// TOOD: Add in cAdvisor tests once cAdvisor data struct is implemented
})

func setupTestNodeStatSummaryClient(tempBearerFile string, failDirect bool, failProxy bool) *NodeStatsSummaryClient {
	ncc, err := NewNodeClientConfigFromEnv()
	Expect(err).ToNot(HaveOccurred())

	ncc.DirectNodeClient.client = NewHTTPMockClient(NewClient(&http.Client{}, 0), true, failDirect, failProxy)
	ncc.InClusterClient.client = NewHTTPMockClient(NewClient(&http.Client{}, 0), false, failDirect, failProxy)

	mockCache := NewMockClusterCache()
	mockInClusterConfig := &rest.Config{
		BearerTokenFile: tempBearerFile,
		Host:            "testHost",
	}
	return NewNodeStatsSummaryClient(mockCache, ncc, mockInClusterConfig)
}

type mockClusterCache struct {
	cluster.ClusterCache
}

func NewMockClusterCache() cluster.ClusterCache {
	return mockClusterCache{}
}

func (m mockClusterCache) GetAllNodes() []*v1.Node {
	nodes, _ := loadNodes()
	return nodes
}

// Note: mockHTTPClient mocks statSummary data specifically, but can be changed later
type mockHTTPClient struct {
	isDirect   bool
	failDirect bool
	failProxy  bool
}

func NewHTTPMockClient(c Client, isDirect bool, failDirect bool, failProxy bool) *mockHTTPClient {
	return &mockHTTPClient{
		isDirect:   isDirect,
		failDirect: failDirect,
		failProxy:  failProxy,
	}
}

func (m *mockHTTPClient) Do(request *http.Request) (*http.Response, error) {
	proxyData, _ := os.ReadFile("testdata/summary-proxynode.json")
	directData, _ := os.ReadFile("testdata/summary-directnode.json")

	if m.isDirect {
		if !m.failDirect {
			resp := &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(directData)), Header: http.Header{}}
			return resp, nil
		} else {
			resp := &http.Response{StatusCode: 400, Body: io.NopCloser(bytes.NewBufferString("")), Header: http.Header{}}
			return resp, nil
		}
	} else {
		if !m.failProxy {
			resp := &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(proxyData)), Header: http.Header{}}
			return resp, nil
		} else {
			resp := &http.Response{StatusCode: 400, Body: io.NopCloser(bytes.NewBufferString("")), Header: http.Header{}}
			return resp, nil
		}
	}
}

func loadNodes() ([]*v1.Node, error) {
	file, err := os.Open("testdata/nodes.jsonl")
	if err != nil {
		return nil, err
	}
	defer safeCloseTest(file.Close)
	var nodes []*v1.Node
	decoder := json.NewDecoder(file)
	for decoder.More() {
		var node v1.Node
		err := decoder.Decode(&node)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, &node)
	}
	return nodes, nil
}

func safeCloseTest(closer func() error) {
	Expect(closer()).To(Not(HaveOccurred()))
}

// Matches unwrappable errors
type unwrappableErrorMatcher struct {
	innerMatcher types.GomegaMatcher
	failedUnwrap bool
}

func toUnwrapFailMessage(actual any) string {
	return fmt.Sprintf("Expected error to implement Unwrap() []error, but did not. Actual type: %+v", reflect.TypeOf(actual))
}

func toNegateUnwrapMessage(actual any) string {
	return fmt.Sprintf("Expected error to not implement Unwrap() []error, but it did. Actual type: %+v", reflect.TypeOf(actual))
}

func (m *unwrappableErrorMatcher) Match(actual any) (success bool, err error) {
	multiErr, ok := actual.(interface{ Unwrap() []error })
	if !ok {
		m.failedUnwrap = true
		return false, errors.New(toUnwrapFailMessage(actual))
	}

	errs := multiErr.Unwrap()
	if m.innerMatcher != nil {
		return m.innerMatcher.Match(errs)
	}

	return true, nil
}

// FailureMessage provides a detailed error message when the match fails
func (m *unwrappableErrorMatcher) FailureMessage(actual any) string {
	if m.failedUnwrap {
		return toUnwrapFailMessage(actual)
	}
	// check here just to be on the safe side, but this only happens if Match() isn't run at all
	if m.innerMatcher != nil {
		errs := actual.(interface{ Unwrap() []error }).Unwrap()
		return m.innerMatcher.FailureMessage(errs)
	}
	// should never happen
	return "UnwrappableError Match Failed"
}

func (m *unwrappableErrorMatcher) NegatedFailureMessage(actual any) (message string) {
	if !m.failedUnwrap {
		return toNegateUnwrapMessage(actual)
	}
	// check here just to be on the safe side, but this only happens if Match() isn't run at all
	if m.innerMatcher != nil {
		errs := actual.(interface{ Unwrap() []error }).Unwrap()
		return m.innerMatcher.NegatedFailureMessage(errs)
	}
	// should never happen
	return "UnwrappableError Match Failed"
}

func BeUnwrappableError() types.GomegaMatcher {
	return &unwrappableErrorMatcher{
		innerMatcher: nil,
	}
}

func BeUnwrappableErrorWith(matchers ...types.GomegaMatcher) types.GomegaMatcher {
	return &unwrappableErrorMatcher{
		innerMatcher: And(matchers...),
	}
}

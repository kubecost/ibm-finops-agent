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
	"strings"

	"github.com/ibm/finops-agent/pkg/cluster"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/types"
	v1 "k8s.io/api/core/v1"

	"k8s.io/client-go/rest"
	stats "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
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
			Expect(nodeNames(data)).To(ConsistOf("nodename1", "nodename2", "nodename3", "nodename4"))
		})

		It("can be downloaded through proxy and converted into stats summary data", func() {
			summaryClient := setupTestNodeStatSummaryClient(tempBearerFile, true, false)

			data, err := summaryClient.GetNodeData()
			Expect(err).ToNot(HaveOccurred())
			Expect(len(data)).To(BeNumerically(">", 0))
			Expect(nodeNames(data)).To(ConsistOf("nodename1", "nodename2", "nodename3", "nodename4"))
		})

		It("returns nothing and error list on failed http requests", func() {
			summaryClient := setupTestNodeStatSummaryClient(tempBearerFile, true, true)

			data, err := summaryClient.GetNodeData()
			Expect(err).To(HaveOccurred())
			Expect(err).To(
				BeUnwrappableErrorWith(
					HaveLen(4),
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
			Expect(len(nodes)).To(BeNumerically("==", 4))
			// Note: Nodes.jsonl isn't in any order
			Expect(nodes[0].ObjectMeta.Name).Should(Equal("nodename4"))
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
	// reportedNames sets the node name a kubelet reports, keyed by the name of the Node that was
	// queried. A node that is not listed reports its own name, as a real kubelet does.
	reportedNames map[string]string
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
	proxyData = m.reportedAs(request, proxyData)
	directData = m.reportedAs(request, directData)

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

// reportedAs returns the summary fixture as the kubelet of the node named in the request would
// report it: under that node's own name unless reportedNames says otherwise.
func (m *mockHTTPClient) reportedAs(request *http.Request, fixture []byte) []byte {
	queried := queriedNodeName(request)
	name, overridden := m.reportedNames[queried]
	if !overridden {
		name = queried
	}
	var summary stats.Summary
	if err := json.Unmarshal(fixture, &summary); err != nil {
		return fixture
	}
	summary.Node.NodeName = name
	reported, err := json.Marshal(summary)
	if err != nil {
		return fixture
	}
	return reported
}

// queriedNodeName returns the name of the Node a stats request is addressed to: the node in the
// path of a request through the API server proxy, or the node with the address a direct request
// dials.
func queriedNodeName(request *http.Request) string {
	segments := strings.Split(request.URL.Path, "/")
	for i, segment := range segments[:len(segments)-1] {
		if segment == "nodes" {
			return segments[i+1]
		}
	}
	nodes, _ := loadNodes()
	for _, n := range nodes {
		if ip, _, err := NodeAddress(n); err == nil && ip == request.URL.Hostname() {
			return n.Name
		}
	}
	return ""
}

// nodeNames returns the node name inside each summary.
func nodeNames(summaries []*stats.Summary) []string {
	names := make([]string, 0, len(summaries))
	for _, summary := range summaries {
		names = append(names, summary.Node.NodeName)
	}
	return names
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

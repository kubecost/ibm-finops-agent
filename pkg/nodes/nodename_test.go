package nodes

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unicode/utf8"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/opencost/opencost/core/pkg/log"
)

var _ = Describe("Node name in a stats summary", func() {
	var tokenFile string

	BeforeEach(func() {
		t := GinkgoT()
		t.Setenv("INSECURE", "true")
		t.Setenv("CLUSTER_NAME", "test")
		tokenFile = filepath.Join(t.TempDir(), "token")
		Expect(os.WriteFile(tokenFile, []byte("token"), 0o600)).To(Succeed())
	})

	DescribeTable("drops the summary of a node whose kubelet reports a different name",
		func(failDirect bool, failProxy bool, reported string) {
			summaryClient := setupTestNodeStatSummaryClient(tokenFile, failDirect, failProxy)
			reportNodeName(summaryClient, "nodename2", reported)

			data, err := summaryClient.GetNodeData()

			// the other nodes still return their own summaries, and only theirs
			Expect(nodeNames(data)).To(ConsistOf("nodename1", "nodename3", "nodename4"))
			// the dropped summary is counted as an error for the node that was queried
			Expect(err).To(BeUnwrappableErrorWith(
				HaveLen(1),
				HaveEach(MatchError(ContainSubstring(`node data for "nodename2" was dropped`))),
			))
		},
		Entry("the name of another node, direct connection", false, true, "nodename1"),
		Entry("the name of another node, API server proxy", true, false, "nodename1"),
		Entry("a name with a path separator", false, true, "x/y"),
		Entry("a name with a path separator, API server proxy", true, false, "x/y"),
		Entry("no name", false, true, ""),
		Entry("a 239 character name", false, true, strings.Repeat("a", 239)),
		Entry("a name with a line break", false, true, "nodename2\nsecond line"),
	)

	It("keeps every summary when each kubelet reports the name of its own node", func() {
		summaryClient := setupTestNodeStatSummaryClient(tokenFile, false, true)

		data, err := summaryClient.GetNodeData()

		Expect(err).ToNot(HaveOccurred())
		Expect(nodeNames(data)).To(ConsistOf("nodename1", "nodename2", "nodename3", "nodename4"))
	})

	It("quotes the reported name and cuts it to the longest name a node can have", func() {
		summaryClient := setupTestNodeStatSummaryClient(tokenFile, false, true)
		prefix := "x\nWARN second line "
		reportNodeName(summaryClient, "nodename2", prefix+strings.Repeat("a", 5000))

		_, err := summaryClient.GetNodeData()

		Expect(err).To(HaveOccurred())
		messages := err.(interface{ Unwrap() []error }).Unwrap()
		Expect(messages).To(HaveLen(1))
		message := messages[0].Error()
		// the line break is escaped, so the name cannot start a line of its own
		Expect(message).ToNot(ContainSubstring("\n"))
		Expect(message).To(ContainSubstring(`x\nWARN second line aaa`))
		// 253 bytes of the name are kept, and the cut is marked inside the quotes
		kept := strings.Repeat("a", 253-len(prefix))
		Expect(message).To(ContainSubstring(kept + `..."`))
		Expect(message).ToNot(ContainSubstring(kept + "a"))
	})

	It("does not cut a multi-byte character when it shortens the reported name", func() {
		summaryClient := setupTestNodeStatSummaryClient(tokenFile, false, true)
		// the 253rd byte is the second byte of a two-byte character
		reportNodeName(summaryClient, "nodename2", strings.Repeat("a", 252)+"é")

		_, err := summaryClient.GetNodeData()

		Expect(err).To(HaveOccurred())
		Expect(utf8.ValidString(err.Error())).To(BeTrue())
		Expect(err.Error()).ToNot(ContainSubstring(`\x`))
	})

	It("logs the dropped summary as a warning", func() {
		var logged syncBuffer
		previous := *log.GetLogger()
		capture := previous.Output(&logged)
		log.SetLogger(&capture)
		DeferCleanup(func() { log.SetLogger(&previous) })

		summaryClient := setupTestNodeStatSummaryClient(tokenFile, false, true)
		reportNodeName(summaryClient, "nodename2", "x/y")
		_, err := summaryClient.GetNodeData()
		Expect(err).To(HaveOccurred())

		var dropped []string
		for line := range strings.SplitSeq(strings.TrimSpace(logged.String()), "\n") {
			var entry struct {
				Level   string
				Message string
			}
			Expect(json.Unmarshal([]byte(line), &entry)).To(Succeed())
			// Other warnings, such as one about a CA bundle that is missing outside a cluster, are not
			// this test's concern.
			if entry.Level == "warn" && strings.Contains(entry.Message, "was dropped") {
				dropped = append(dropped, entry.Message)
			}
		}
		Expect(dropped).To(ConsistOf(`node data for "nodename2" was dropped: the kubelet reported node name "x/y"`))
	})
})

// reportNodeName makes the kubelet of the node named queried report the given node name, on
// both the direct and the API server proxy connection.
func reportNodeName(client *NodeStatsSummaryClient, queried string, reported string) {
	for _, c := range []Client{client.config.DirectNodeClient, client.config.InClusterClient} {
		mock := c.client.(*mockHTTPClient)
		if mock.reportedNames == nil {
			mock.reportedNames = map[string]string{}
		}
		mock.reportedNames[queried] = reported
	}
}

// syncBuffer is a bytes.Buffer that is safe to write from the client's per-node goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

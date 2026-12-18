package cldy_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"unicode"
	"unicode/utf8"

	"github.com/ibm/finops-agent/cldy"
	"github.com/ibm/finops-agent/pkg/emitter"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/opencost/opencost/core/pkg/log"
)

var _ = Describe("Emitter stats files", func() {
	Context("when a kubelet reports a node name that is not usable as a file name", func() {
		DescribeTable("still queues the sample with the stats of the other nodes",
			func(reported string) {
				f := newStatsFilesFixture("nodename1", reported)

				Expect(f.emitter.Init(f.snapshot)).To(Succeed())
				Expect(f.emitter.Emit(context.TODO(), f.snapshot)).To(Succeed())

				Expect(f.uploader.data).To(HaveLen(1))
				Expect(filepath.Join(f.uploader.data[0], "stats-summary-nodename1.json")).To(BeAnExistingFile())
				Expect(f.files("baseline-summary-")).To(ContainElement("baseline-summary-nodename1.json"))
				// the node with the odd name keeps its stats and baseline, under a name that works
				statsFiles, baselineFiles := f.files("stats-summary-"), f.files("baseline-summary-")
				Expect(statsFiles).To(HaveLen(2))
				Expect(baselineFiles).To(HaveLen(2))
				for _, name := range append(append([]string{}, statsFiles...), baselineFiles...) {
					Expect(len(name)).To(BeNumerically("<=", 255))
					Expect(utf8.ValidString(name)).To(BeTrue())
					// nothing in the name is a path separator or a control character
					Expect(strings.ContainsAny(name, `/\`)).To(BeFalse())
					Expect(strings.IndexFunc(name, unicode.IsControl)).To(BeNumerically("<", 0))
				}
			},
			Entry("a path separator", "x/y"),
			Entry("parent directory references", "x/../../y"),
			Entry("a backslash", `x\y`),
			Entry("a line break", "x\ny"),
			Entry("other control characters", "x\x00y\x1bz\x7f"),
			Entry("a name one byte too long for a baseline file", strings.Repeat("a", 234)),
			Entry("a 239 character name", strings.Repeat("a", 239)),
			Entry("the longest name Kubernetes accepts", strings.Repeat("a", 253)),
			Entry("a name of multi-byte characters that does not fit", "a"+strings.Repeat("é", 150)),
		)

		It("initialises with the stats of the other nodes", func() {
			f := newStatsFilesFixture("nodename1", "x/y")

			Expect(f.emitter.Init(f.snapshot)).To(Succeed())

			Expect(f.files("stats-summary-")).To(ConsistOf("stats-summary-nodename1.json", "stats-summary-x_y.json"))
		})

		It("shortens a name that does not fit in the same way on every emission", func() {
			long := strings.Repeat("a", 239)
			first := newStatsFilesFixture("nodename1", long)
			second := newStatsFilesFixture("nodename1", long)
			for _, f := range []*statsFilesFixture{first, second} {
				Expect(f.emitter.Init(f.snapshot)).To(Succeed())
				Expect(f.emitter.Emit(context.TODO(), f.snapshot)).To(Succeed())
			}

			Expect(first.files("stats-summary-")).To(Equal(second.files("stats-summary-")))
			Expect(first.files("baseline-summary-")).To(Equal(second.files("baseline-summary-")))
			// the stats and baseline files of a node share the same shortened name, which
			// fills the longest file name there is
			shortened := strings.Repeat("a", 216) + "-064b3d122abe25c3"
			Expect(first.files("stats-summary-")).To(ContainElement("stats-summary-" + shortened + ".json"))
			Expect(first.files("baseline-summary-")).To(ContainElement("baseline-summary-" + shortened + ".json"))
			Expect(len("baseline-summary-" + shortened + ".json")).To(Equal(255))
		})

		It("keeps long names apart that start the same or differ only in an unusable character", func() {
			prefix := strings.Repeat("a", 239)
			f := newStatsFilesFixture("nodename1", prefix+"1", prefix+"2", prefix+"/", prefix+"_")

			Expect(f.emitter.Init(f.snapshot)).To(Succeed())
			Expect(f.emitter.Emit(context.TODO(), f.snapshot)).To(Succeed())

			Expect(f.files("stats-summary-")).To(HaveLen(5))
			Expect(f.files("baseline-summary-")).To(HaveLen(5))
		})
	})

	DescribeTable("leaves a node name that is usable as a file name unchanged",
		func(reported string) {
			f := newStatsFilesFixture("nodename1", reported)

			Expect(f.emitter.Init(f.snapshot)).To(Succeed())
			Expect(f.emitter.Emit(context.TODO(), f.snapshot)).To(Succeed())

			Expect(f.uploader.data).To(HaveLen(1))
			Expect(f.files("stats-summary-")).To(ConsistOf("stats-summary-nodename1.json", "stats-summary-"+reported+".json"))
			Expect(f.files("baseline-summary-")).To(ConsistOf("baseline-summary-nodename1.json", "baseline-summary-"+reported+".json"))
		},
		Entry("a name of a cloud provider", "ip-10-0-0-1.ec2.internal"),
		Entry("a name with capital letters and an underscore", "Node_1"),
		Entry("a name with characters outside ASCII", "nöde-é"),
		Entry("the longest name that fits next to the longest prefix", strings.Repeat("a", 233)),
	)

	Context("when the files of a node cannot be written", func() {
		It("skips that node and queues the sample with the others", func() {
			f := newStatsFilesFixture("nodename1", "nodename2", "nodename3")
			Expect(f.emitter.Init(f.snapshot)).To(Succeed())
			// a directory where one stats file belongs makes writing that file fail
			blocked := filepath.Join(f.currentSampleDir(), "stats-summary-nodename2.json")
			Expect(os.Remove(blocked)).To(Succeed())
			Expect(os.Mkdir(blocked, 0o755)).To(Succeed())
			warnings := captureWarnings()

			Expect(f.emitter.Emit(context.TODO(), f.snapshot)).To(Succeed())

			Expect(warnings()).To(ContainElement(ContainSubstring(`Skipping stats for node "nodename2": open `)))
			Expect(f.uploader.data).To(HaveLen(1))
			Expect(f.files("stats-summary-")).To(ConsistOf("stats-summary-nodename1.json", "stats-summary-nodename3.json"))
			Expect(f.files("baseline-summary-")).To(ConsistOf("baseline-summary-nodename1.json", "baseline-summary-nodename3.json"))
		})

		It("returns an error and queues nothing when no node can be written", func() {
			f := newStatsFilesFixture("nodename1", "nodename2")
			Expect(f.emitter.Init(f.snapshot)).To(Succeed())
			// a directory where each stats file belongs makes writing every one of them fail,
			// while the rest of the sample can still be written
			for _, node := range []string{"nodename1", "nodename2"} {
				blocked := filepath.Join(f.currentSampleDir(), "stats-summary-"+node+".json")
				Expect(os.Remove(blocked)).To(Succeed())
				Expect(os.Mkdir(blocked, 0o755)).To(Succeed())
			}

			err := f.emitter.Emit(context.TODO(), f.snapshot)

			Expect(err).To(HaveOccurred())
			Expect(errors.Is(err, syscall.EISDIR)).To(BeTrue())
			Expect(f.uploader.data).To(BeEmpty())
		})
	})
})

// captureWarnings sends the log to a buffer until the spec ends. The returned function reads the
// warnings logged so far.
func captureWarnings() func() []string {
	var logged bytes.Buffer
	previous := *log.GetLogger()
	capture := previous.Output(&logged)
	log.SetLogger(&capture)
	DeferCleanup(func() { log.SetLogger(&previous) })

	return func() []string {
		var warnings []string
		for line := range strings.SplitSeq(strings.TrimSpace(logged.String()), "\n") {
			var entry struct {
				Level   string
				Message string
			}
			if json.Unmarshal([]byte(line), &entry) == nil && entry.Level == "warn" {
				warnings = append(warnings, entry.Message)
			}
		}
		return warnings
	}
}

// statsFilesFixture is an emitter that writes to a temporary scratch directory and hands its
// samples to a mock uploader, together with a snapshot to emit.
type statsFilesFixture struct {
	emitter  *cldy.Emitter
	uploader *mockUploader
	snapshot *emitter.ClusterSnapshot
}

// newStatsFilesFixture returns a fixture whose snapshot holds one node stats summary per name,
// each reporting that name as the node it describes.
func newStatsFilesFixture(reportedNames ...string) *statsFilesFixture {
	tempDir, err := os.MkdirTemp("", "")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(safeRemove, tempDir)

	stop := make(chan struct{})
	DeferCleanup(func() { close(stop) })
	config := cldy.EmitterConfig{
		ScratchDir:    tempDir,
		SecretManager: cldy.NewKeyValueSecretManager("", ""),
	}
	cldyEmitter := cldy.NewEmitter(config, stop).(*cldy.Emitter)
	uploader := &mockUploader{data: []string{}}
	cldyEmitter.Uploader = uploader

	snapshot, err := buildTestData()
	Expect(err).NotTo(HaveOccurred())
	template := snapshot.NodeStats.Stats[0]
	snapshot.NodeStats.Stats = nil
	for _, name := range reportedNames {
		summary := *template
		summary.Node.NodeName = name
		snapshot.NodeStats.Stats = append(snapshot.NodeStats.Stats, &summary)
	}

	return &statsFilesFixture{emitter: cldyEmitter, uploader: uploader, snapshot: snapshot}
}

// files returns the sorted names of the files that start with prefix in any sample directory.
func (f *statsFilesFixture) files(prefix string) []string {
	var names []string
	err := filepath.WalkDir(f.emitter.ScratchPath, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasPrefix(d.Name(), prefix) {
			names = append(names, d.Name())
		}
		return err
	})
	Expect(err).NotTo(HaveOccurred())
	sort.Strings(names)
	return names
}

// currentSampleDir returns the only sample directory there is right after Init.
func (f *statsFilesFixture) currentSampleDir() string {
	entries, err := os.ReadDir(f.emitter.ScratchPath)
	Expect(err).NotTo(HaveOccurred())
	Expect(entries).To(HaveLen(1))
	return filepath.Join(f.emitter.ScratchPath, entries[0].Name())
}

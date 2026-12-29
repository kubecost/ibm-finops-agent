package cldy_test

import (
	"fmt"
	"os"
	"time"

	"github.com/ibm/finops-agent/cldy"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Uploader cluster ID", func() {
	var tempDir string
	BeforeEach(func() {
		var err error
		tempDir, err = os.MkdirTemp("", "")
		Expect(err).ToNot(HaveOccurred())
		Expect(os.Mkdir(tempDir+"/scratch", os.ModePerm)).To(Succeed())
	})
	AfterEach(func() {
		Expect(os.RemoveAll(tempDir)).To(Succeed())
	})

	It("should not build or send a payload until the cluster ID is known", func() {
		config := defaultConfig(tempDir)
		config.UploadFrequency = 100 * time.Millisecond
		stopCh := make(chan struct{})
		defer close(stopCh)
		uploader := cldy.NewCldyUploader(config, stopCh)
		actualUploader := uploader.(*cldy.CldyUploader)
		service := &mockStorageService{}
		actualUploader.StorageServices = []cldy.StorageService{service}

		// a sample is queued, but the emitter's Init has not run yet, so nothing has set the cluster ID
		Expect(copyCompleteData(tempDir+"/scratch/temp_test_data", "testdata")).To(Succeed())
		uploader.AddSample(tempDir + "/scratch/temp_test_data")

		// several upload ticks go by
		Consistently(service.uploaded, 600*time.Millisecond, 20*time.Millisecond).Should(BeEmpty())
		entries, err := os.ReadDir(actualUploader.UploadPathDir)
		Expect(err).ToNot(HaveOccurred())
		Expect(entries).To(BeEmpty(), "no payload may be built while the cluster ID is unset")

		// ticks that were skipped are not upload attempts, so they cannot make Healthy() see a stalled loop
		Expect(uploader.LastUploadAttempt()).To(BeZero())

		uploader.SetClusterID("test_id")

		Eventually(service.uploaded, 5*time.Second, 10*time.Millisecond).Should(HaveLen(1))
		Expect(service.uploaded()[0].ClusterUID).To(Equal("test_id"))
		Expect(service.uploaded()[0].FileName).To(HavePrefix("test_id_"))
		Expect(uploader.LastUploadAttempt()).ToNot(BeZero())
	})

	It("should read the cluster ID safely while it is being set", func() {
		stopCh := make(chan struct{})
		defer close(stopCh)
		uploader := cldy.NewCldyUploader(defaultConfig(tempDir), stopCh)
		actualUploader := uploader.(*cldy.CldyUploader)

		// the upload goroutine builds payloads (which read the ID) while Init sets it. Needs -race to fail.
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := range 200 {
				uploader.SetClusterID(fmt.Sprintf("id-%d", i))
			}
		}()
		for range 200 {
			_, err := actualUploader.ConstructPayload(time.Now())
			Expect(err).ToNot(HaveOccurred())
		}
		<-done
	})
})

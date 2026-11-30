package adapters

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ibm/finops-agent/pkg/emitter"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
)

// MaxBackfillSnapshots is the total number of snapshots to retain historically for the metrics querier
const MaxBackfillSnapshots = 2

// MetricsResolution is a type that holds the current time window's metric snapshot
// and the last time window's metric snapshot.
//
// This type is not thread-safe, so ensure it is accessed under the parent type's lock.
type MetricsResolution struct {
	resolution time.Duration
	snapshots  map[int64]*emitter.MetricsSnapshot
}

// NewMetricsResolution creates a new MetricsResolution instance used to track the resolutions for
// a specific time window
func NewMetricsResolution(resolution time.Duration, initSnapshots []*emitter.MetricsSnapshot) *MetricsResolution {
	snapshots := make(map[int64]*emitter.MetricsSnapshot)

	for _, snapshot := range initSnapshots {
		if snapshot == nil {
			continue
		}

		snapshots[snapshot.Window.Start().Unix()] = snapshot
	}

	return &MetricsResolution{
		resolution: resolution,
		snapshots:  snapshots,
	}
}

// Update will update the current snapshots
func (mr *MetricsResolution) Update(snapshots []*emitter.MetricsSnapshot) {
	// This is a valid state for a disabled resolution
	if len(snapshots) == 0 {
		return
	}

	for _, snapshot := range snapshots {
		mr.updateSnapshot(snapshot)
	}

	// drop oldest after reaching MaxBackfillSnapshots
	for len(mr.snapshots) > MaxBackfillSnapshots {
		oldest := time.Now().Unix()
		for t := range mr.snapshots {
			if t < oldest {
				oldest = t
			}
		}
		delete(mr.snapshots, oldest)
	}
}

func (mr *MetricsResolution) updateSnapshot(snapshot *emitter.MetricsSnapshot) {
	if snapshot == nil {
		return
	}

	snapshotWindow := snapshot.Window
	mr.snapshots[snapshotWindow.Start().Unix()] = snapshot
}

// SnapshotFor returns the snapshot that matches the provided start and end time
func (mr *MetricsResolution) SnapshotFor(start, end time.Time) *emitter.MetricsSnapshot {
	// ensure bounds are valid
	s := start.Truncate(mr.resolution)
	e := s.Add(mr.resolution)
	w := opencost.NewClosedWindow(s, e)

	snapshot, ok := mr.snapshots[s.Unix()]
	if !ok {
		return nil
	}

	// this is mostly an assertion -- we still want to return the snapshot, but definitely issue a
	// warning, as this shouldn't ever happen
	if !snapshot.Window.Equal(w) {
		log.Warnf("Snapshot Window not equal to Query Window: %s != %s", snapshot.Window, w)
	}

	return snapshot
}

// MetricsQuerierAdapter is an adapter for the OpenCost metrics querier interface. It allows
// the OpenCost emitter to work with the snapshotted metrics data provided by the exporter.
type MetricsQuerierAdapter struct {
	lock sync.RWMutex

	tenMinuteResolution *MetricsResolution
	hourlyResolution    *MetricsResolution
	dailyResolution     *MetricsResolution
}

// NewMetricsQuerierAdapter creates a new
func NewMetricsQuerierAdapter(summary *emitter.MetricsSummary) *MetricsQuerierAdapter {
	if summary == nil {
		summary = &emitter.MetricsSummary{}
	}

	return &MetricsQuerierAdapter{
		tenMinuteResolution: NewMetricsResolution(10*time.Minute, summary.Minutely),
		hourlyResolution:    NewMetricsResolution(time.Hour, summary.Hourly),
		dailyResolution:     NewMetricsResolution(24*time.Hour, summary.Daily),
	}
}

// Update refreshes the `MetricsSummary` data driving the adapter.
//
// A nil summary means metrics were not collected, so the snapshots already held are kept.
func (mqa *MetricsQuerierAdapter) Update(summary *emitter.MetricsSummary) {
	if summary == nil {
		return
	}

	mqa.lock.Lock()
	defer mqa.lock.Unlock()

	mqa.tenMinuteResolution.Update(summary.Minutely)
	mqa.hourlyResolution.Update(summary.Hourly)
	mqa.dailyResolution.Update(summary.Daily)
}

// must hold the read lock when calling this function
func (mqa *MetricsQuerierAdapter) metricsSnapshotFor(start, end time.Time) *emitter.MetricsSnapshot {
	t := end.Sub(start)

	if t == (10 * time.Minute) {
		snapshot := mqa.tenMinuteResolution.SnapshotFor(start, end)
		if snapshot != nil {
			return snapshot
		}

		log.Warnf("No metrics snapshot available for 10m duration. Must enable minutely metrics snapshotting!")
		return nil
	}

	if t == time.Hour {
		snapshot := mqa.hourlyResolution.SnapshotFor(start, end)
		if snapshot != nil {
			return snapshot
		}

		log.Warnf("No metrics snapshot available for the start and end times: %s, %s", start.Format(time.RFC3339), end.Format(time.RFC3339))
		return nil
	}

	if t == (24 * time.Hour) {
		snapshot := mqa.dailyResolution.SnapshotFor(start, end)
		if snapshot != nil {
			return snapshot
		}

		log.Warnf("No metrics snapshot available for the start and end times: %s, %s", start.Format(time.RFC3339), end.Format(time.RFC3339))
		return nil
	}

	return nil
}

func (mqa *MetricsQuerierAdapter) QueryPVCBytesUsedAverage(start, end time.Time) *source.Future[source.PVCUIDValueResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVCUIDValueResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVCBytesUsedAvg)
}

func (mqa *MetricsQuerierAdapter) QueryPVCBytesUsedMax(start, end time.Time) *source.Future[source.PVCUIDValueResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVCUIDValueResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVCBytesUsedMax)
}

func (mqa *MetricsQuerierAdapter) QueryKMPVInfo(start, end time.Time) *source.Future[source.PVInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.KMPVInfo)
}

func (mqa *MetricsQuerierAdapter) QueryPVActiveMinutes(start, end time.Time) *source.Future[source.PVActiveMinutesResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVActiveMinutesResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVActiveMinutes)
}

func (mqa *MetricsQuerierAdapter) QueryPVUsedAverage(start, end time.Time) *source.Future[source.PVUsedAvgResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVUsedAvgResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVUsedAverage)
}

func (mqa *MetricsQuerierAdapter) QueryPVUsedMax(start, end time.Time) *source.Future[source.PVUsedMaxResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVUsedMaxResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVUsedMax)
}

func (mqa *MetricsQuerierAdapter) QueryLocalStorageActiveMinutes(start, end time.Time) *source.Future[source.LocalStorageActiveMinutesResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLocalStorageActiveMinutesResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.LocalStorageActiveMinutes)
}

func (mqa *MetricsQuerierAdapter) QueryLocalStorageUsedAvg(start, end time.Time) *source.Future[source.LocalStorageUsedAvgResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLocalStorageUsedAvgResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.LocalStorageUsedAvg)
}

func (mqa *MetricsQuerierAdapter) QueryLocalStorageUsedMax(start, end time.Time) *source.Future[source.LocalStorageUsedMaxResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLocalStorageUsedMaxResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.LocalStorageUsedMax)
}

func (mqa *MetricsQuerierAdapter) QueryLocalStorageBytes(start, end time.Time) *source.Future[source.LocalStorageBytesResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLocalStorageBytesResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.LocalStorageBytes)
}

func (mqa *MetricsQuerierAdapter) QueryKMLocalStorageUsedAvg(start, end time.Time) *source.Future[source.NodeUIDValueResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeUIDValueResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.KMLocalStorageUsedAvg)
}

func (mqa *MetricsQuerierAdapter) QueryKMLocalStorageUsedMax(start, end time.Time) *source.Future[source.NodeUIDValueResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeUIDValueResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.KMLocalStorageUsedMax)
}

func (mqa *MetricsQuerierAdapter) QueryKMLocalStorageBytes(start, end time.Time) *source.Future[source.UIDValueResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUIDValueResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.KMLocalStorageBytes)
}

func (mqa *MetricsQuerierAdapter) QueryNodeActiveMinutes(start, end time.Time) *source.Future[source.NodeActiveMinutesResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeActiveMinutesResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeActiveMinutes)
}

func (mqa *MetricsQuerierAdapter) QueryNodeCPUCoresCapacity(start, end time.Time) *source.Future[source.NodeCPUCoresCapacityResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeCPUCoresCapacityResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeCPUCoresCapacity)
}

func (mqa *MetricsQuerierAdapter) QueryNodeCPUCoresAllocatable(start, end time.Time) *source.Future[source.NodeCPUCoresAllocatableResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeCPUCoresAllocatableResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeCPUCoresAllocatable)
}

func (mqa *MetricsQuerierAdapter) QueryNodeRAMBytesCapacity(start, end time.Time) *source.Future[source.NodeRAMBytesCapacityResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeRAMBytesCapacityResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeRAMBytesCapacity)
}

func (mqa *MetricsQuerierAdapter) QueryNodeRAMBytesAllocatable(start, end time.Time) *source.Future[source.NodeRAMBytesAllocatableResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeRAMBytesAllocatableResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeRAMBytesAllocatable)
}

func (mqa *MetricsQuerierAdapter) QueryNodeGPUCount(start, end time.Time) *source.Future[source.NodeGPUCountResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeGPUCountResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeGPUCount)
}

func (mqa *MetricsQuerierAdapter) QueryNodeCPUModeTotal(start, end time.Time) *source.Future[source.NodeCPUModeTotalResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeCPUModeTotalResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeCPUModeTotal)
}

func (mqa *MetricsQuerierAdapter) QueryNodeIsSpot(start, end time.Time) *source.Future[source.NodeIsSpotResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeIsSpotResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeIsSpot)
}

func (mqa *MetricsQuerierAdapter) QueryNodeRAMSystemPercent(start, end time.Time) *source.Future[source.NodeRAMSystemPercentResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeRAMSystemPercentResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeRAMSystemPercent)
}

func (mqa *MetricsQuerierAdapter) QueryNodeRAMUserPercent(start, end time.Time) *source.Future[source.NodeRAMUserPercentResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeRAMUserPercentResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeRAMUserPercent)
}

func (mqa *MetricsQuerierAdapter) QueryLBActiveMinutes(start, end time.Time) *source.Future[source.LBActiveMinutesResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLBActiveMinutesResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.LBActiveMinutes)
}

func (mqa *MetricsQuerierAdapter) QueryLBPricePerHr(start, end time.Time) *source.Future[source.LBPricePerHrResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLBPricePerHrResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.LBPricePerHr)
}
func (mqa *MetricsQuerierAdapter) QueryClusterInfo(start, end time.Time) *source.Future[source.ClusterInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeClusterInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ClusterInfo)
}

func (mqa *MetricsQuerierAdapter) QueryClusterKubeModelVersion(start, end time.Time) *source.Future[source.ClusterKubeModelVersionResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeClusterKubeModelVersionResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ClusterKubeModelVersion)
}

func (mqa *MetricsQuerierAdapter) QueryClusterUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ClusterUptime)
}

func (mqa *MetricsQuerierAdapter) QueryClusterManagementDuration(start, end time.Time) *source.Future[source.ClusterManagementDurationResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeClusterManagementDurationResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ClusterManagementDuration)
}

func (mqa *MetricsQuerierAdapter) QueryClusterManagementPricePerHr(start, end time.Time) *source.Future[source.ClusterManagementPricePerHrResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeClusterManagementPricePerHrResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ClusterManagementPricePerHr)
}

func (mqa *MetricsQuerierAdapter) QueryPods(start, end time.Time) *source.Future[source.PodsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.Pods)
}

func (mqa *MetricsQuerierAdapter) QueryPodsUID(start, end time.Time) *source.Future[source.PodsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodsUID)
}

func (mqa *MetricsQuerierAdapter) QueryPodInfo(start, end time.Time) *source.Future[source.PodInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodInfo)
}

func (mqa *MetricsQuerierAdapter) QueryPodUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodUptime)
}

func (mqa *MetricsQuerierAdapter) QueryPodOwners(start, end time.Time) *source.Future[source.OwnerResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeOwnerResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodOwners)
}

func (mqa *MetricsQuerierAdapter) QueryPodPVCVolumes(start, end time.Time) *source.Future[source.PodPVCVolumeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodPVCVolumeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodPVCVolumes)
}

func (mqa *MetricsQuerierAdapter) QueryPodNetworkEgressBytes(start, end time.Time) *source.Future[source.PodNetworkBytesResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodNetworkBytesResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodNetworkEgressBytes)
}

func (mqa *MetricsQuerierAdapter) QueryPodNetworkIngressBytes(start, end time.Time) *source.Future[source.PodNetworkBytesResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodNetworkBytesResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodNetworkIngressBytes)
}

func (mqa *MetricsQuerierAdapter) QueryContainerUptime(start, end time.Time) *source.Future[source.ContainerUptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeContainerUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ContainerUptime)
}

func (mqa *MetricsQuerierAdapter) QueryContainerResourceRequests(start, end time.Time) *source.Future[source.ContainerResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeContainerResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ContainerResourceRequests)
}

func (mqa *MetricsQuerierAdapter) QueryContainerResourceLimits(start, end time.Time) *source.Future[source.ContainerResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeContainerResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ContainerResourceLimits)
}

func (mqa *MetricsQuerierAdapter) QueryRAMBytesAllocated(start, end time.Time) *source.Future[source.RAMBytesAllocatedResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeRAMBytesAllocatedResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.RAMBytesAllocated)
}

func (mqa *MetricsQuerierAdapter) QueryRAMRequests(start, end time.Time) *source.Future[source.RAMRequestsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeRAMRequestsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.RAMRequests)
}

func (mqa *MetricsQuerierAdapter) QueryRAMLimits(start, end time.Time) *source.Future[source.RAMLimitsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeRAMLimitsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.RAMLimits)
}

func (mqa *MetricsQuerierAdapter) QueryRAMUsageAvg(start, end time.Time) *source.Future[source.RAMUsageAvgResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeRAMUsageAvgResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.RAMUsageAvg)
}

func (mqa *MetricsQuerierAdapter) QueryRAMUsageMax(start, end time.Time) *source.Future[source.RAMUsageMaxResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeRAMUsageMaxResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.RAMUsageMax)
}

func (mqa *MetricsQuerierAdapter) QueryNodeRAMPricePerGiBHr(start, end time.Time) *source.Future[source.NodeRAMPricePerGiBHrResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeRAMPricePerGiBHrResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeRAMPricePerGiBHr)
}

func (mqa *MetricsQuerierAdapter) QueryCPUCoresAllocated(start, end time.Time) *source.Future[source.CPUCoresAllocatedResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeCPUCoresAllocatedResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.CPUCoresAllocated)
}

func (mqa *MetricsQuerierAdapter) QueryCPURequests(start, end time.Time) *source.Future[source.CPURequestsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeCPURequestsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.CPURequests)
}

func (mqa *MetricsQuerierAdapter) QueryCPULimits(start, end time.Time) *source.Future[source.CPULimitsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeCPULimitsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.CPULimits)
}

func (mqa *MetricsQuerierAdapter) QueryCPUUsageAvg(start, end time.Time) *source.Future[source.CPUUsageAvgResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeCPUUsageAvgResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.CPUUsageAvg)
}

func (mqa *MetricsQuerierAdapter) QueryCPUUsageMax(start, end time.Time) *source.Future[source.CPUUsageMaxResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeCPUUsageMaxResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.CPUUsageMax)
}

func (mqa *MetricsQuerierAdapter) QueryNodeCPUPricePerHr(start, end time.Time) *source.Future[source.NodeCPUPricePerHrResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeCPUPricePerHrResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeCPUPricePerHr)
}

func (mqa *MetricsQuerierAdapter) QueryGPUsAllocated(start, end time.Time) *source.Future[source.GPUsAllocatedResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeGPUsAllocatedResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.GPUsAllocated)
}

func (mqa *MetricsQuerierAdapter) QueryGPUsRequested(start, end time.Time) *source.Future[source.GPUsRequestedResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeGPUsRequestedResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.GPUsRequested)
}

func (mqa *MetricsQuerierAdapter) QueryGPUsUsageAvg(start, end time.Time) *source.Future[source.GPUsUsageAvgResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeGPUsUsageAvgResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.GPUsUsageAvg)
}

func (mqa *MetricsQuerierAdapter) QueryGPUsUsageMax(start, end time.Time) *source.Future[source.GPUsUsageMaxResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeGPUsUsageMaxResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.GPUsUsageMax)
}

func (mqa *MetricsQuerierAdapter) QueryNodeGPUPricePerHr(start, end time.Time) *source.Future[source.NodeGPUPricePerHrResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeGPUPricePerHrResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeGPUPricePerHr)
}

func (mqa *MetricsQuerierAdapter) QueryGPUInfo(start, end time.Time) *source.Future[source.GPUInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeGPUInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.GPUInfo)
}

func (mqa *MetricsQuerierAdapter) QueryIsGPUShared(start, end time.Time) *source.Future[source.IsGPUSharedResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeIsGPUSharedResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.IsGPUShared)
}

func (mqa *MetricsQuerierAdapter) QueryPodPVCAllocation(start, end time.Time) *source.Future[source.PodPVCAllocationResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodPVCAllocationResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodPVCAllocation)
}

func (mqa *MetricsQuerierAdapter) QueryPVCBytesRequested(start, end time.Time) *source.Future[source.PVCBytesRequestedResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVCBytesRequestedResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVCBytesRequested)
}

func (mqa *MetricsQuerierAdapter) QueryPVCInfo(start, end time.Time) *source.Future[source.PVCInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVCInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVCInfo)
}

func (mqa *MetricsQuerierAdapter) QueryKMPVCInfo(start, end time.Time) *source.Future[source.PVCInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVCInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.KMPVCInfo)
}

func (mqa *MetricsQuerierAdapter) QueryPVBytes(start, end time.Time) *source.Future[source.PVBytesResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVBytesResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVBytes)
}

func (mqa *MetricsQuerierAdapter) QueryPVPricePerGiBHour(start, end time.Time) *source.Future[source.PVPricePerGiBHourResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVPricePerGiBHourResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVPricePerGiBHour)
}

func (mqa *MetricsQuerierAdapter) QueryPVInfo(start, end time.Time) *source.Future[source.PVInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePVInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVInfo)
}

func (mqa *MetricsQuerierAdapter) QueryNetZoneGiB(start, end time.Time) *source.Future[source.NetZoneGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetZoneGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetZoneGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetZonePricePerGiB(start, end time.Time) *source.Future[source.NetZonePricePerGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetZonePricePerGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetZonePricePerGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetRegionGiB(start, end time.Time) *source.Future[source.NetRegionGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetRegionGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetRegionGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetRegionPricePerGiB(start, end time.Time) *source.Future[source.NetRegionPricePerGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetRegionPricePerGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetRegionPricePerGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetInternetGiB(start, end time.Time) *source.Future[source.NetInternetGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetInternetGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetInternetGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetInternetPricePerGiB(start, end time.Time) *source.Future[source.NetInternetPricePerGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetInternetPricePerGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetInternetPricePerGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetInternetServiceGiB(start, end time.Time) *source.Future[source.NetInternetServiceGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetInternetServiceGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetInternetServiceGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetNatGatewayGiB(start, end time.Time) *source.Future[source.NetNatGatewayGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetNatGatewayGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetNatGatewayGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetNatGatewayPricePerGiB(start, end time.Time) *source.Future[source.NetNatGatewayPricePerGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetNatGatewayPricePerGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetNatGatewayPricePerGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetTransferBytes(start, end time.Time) *source.Future[source.NetTransferBytesResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetTransferBytesResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetTransferBytes)
}

func (mqa *MetricsQuerierAdapter) QueryNetZoneIngressGiB(start, end time.Time) *source.Future[source.NetZoneIngressGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetZoneIngressGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetZoneIngressGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetRegionIngressGiB(start, end time.Time) *source.Future[source.NetRegionIngressGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetRegionIngressGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetRegionIngressGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetInternetIngressGiB(start, end time.Time) *source.Future[source.NetInternetIngressGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetInternetIngressGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetInternetIngressGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetInternetServiceIngressGiB(start, end time.Time) *source.Future[source.NetInternetServiceIngressGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetInternetServiceIngressGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetInternetServiceIngressGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetNatGatewayIngressGiB(start, end time.Time) *source.Future[source.NetNatGatewayIngressGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetNatGatewayIngressGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetNatGatewayIngressGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetNatGatewayIngressPricePerGiB(start, end time.Time) *source.Future[source.NetNatGatewayPricePerGiBResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetNatGatewayPricePerGiBResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetNatGatewayIngressPricePerGiB)
}

func (mqa *MetricsQuerierAdapter) QueryNetReceiveBytes(start, end time.Time) *source.Future[source.NetReceiveBytesResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNetReceiveBytesResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NetReceiveBytes)
}

func (mqa *MetricsQuerierAdapter) QueryNamespaceUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NamespaceUptime)
}

func (mqa *MetricsQuerierAdapter) QueryNamespaceAnnotations(start, end time.Time) *source.Future[source.NamespaceAnnotationsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNamespaceAnnotationsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NamespaceAnnotations)
}

func (mqa *MetricsQuerierAdapter) QueryPodAnnotations(start, end time.Time) *source.Future[source.PodAnnotationsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodAnnotationsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodAnnotations)
}

func (mqa *MetricsQuerierAdapter) QueryNodeLabels(start, end time.Time) *source.Future[source.NodeLabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeLabels)
}

func (mqa *MetricsQuerierAdapter) QueryNamespaceLabels(start, end time.Time) *source.Future[source.NamespaceLabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNamespaceLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NamespaceLabels)
}

func (mqa *MetricsQuerierAdapter) QueryPodLabels(start, end time.Time) *source.Future[source.PodLabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodLabels)
}

func (mqa *MetricsQuerierAdapter) QueryServiceLabels(start, end time.Time) *source.Future[source.ServiceLabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeServiceLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ServiceLabels)
}

func (mqa *MetricsQuerierAdapter) QueryDeploymentLabels(start, end time.Time) *source.Future[source.LabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DeploymentLabels)
}

func (mqa *MetricsQuerierAdapter) QueryStatefulSetLabels(start, end time.Time) *source.Future[source.LabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.StatefulSetLabels)
}

func (mqa *MetricsQuerierAdapter) QueryDaemonSetLabels(start, end time.Time) *source.Future[source.LabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DaemonSetLabels)
}

func (mqa *MetricsQuerierAdapter) QueryJobLabels(start, end time.Time) *source.Future[source.LabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.JobLabels)
}

func (mqa *MetricsQuerierAdapter) QueryPodsWithReplicaSetOwner(start, end time.Time) *source.Future[source.PodsWithReplicaSetOwnerResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodsWithReplicaSetOwnerResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodsWithReplicaSetOwner)
}

func (mqa *MetricsQuerierAdapter) QueryReplicaSetsWithoutOwners(start, end time.Time) *source.Future[source.ReplicaSetsWithoutOwnersResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeReplicaSetsWithoutOwnersResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ReplicaSetsWithoutOwners)
}

func (mqa *MetricsQuerierAdapter) QueryReplicaSetsWithRollout(start, end time.Time) *source.Future[source.ReplicaSetsWithRolloutResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeReplicaSetsWithRolloutResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ReplicaSetsWithRollout)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaUptime)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaSpecCPURequestAverage(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaSpecCPURequestAvg)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaSpecCPURequestMax(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaSpecCPURequestMax)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaSpecRAMRequestAverage(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaSpecRAMRequestAvg)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaSpecRAMRequestMax(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaSpecRAMRequestMax)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaSpecCPULimitAverage(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaSpecCPULimitAvg)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaSpecCPULimitMax(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaSpecCPULimitMax)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaSpecRAMLimitAverage(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaSpecRAMLimitAvg)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaSpecRAMLimitMax(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaSpecRAMLimitMax)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaStatusUsedCPURequestAverage(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaStatusUsedCPURequestAvg)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaStatusUsedCPURequestMax(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaStatusUsedCPURequestMax)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaStatusUsedRAMRequestAverage(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaStatusUsedRAMRequestAvg)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaStatusUsedRAMRequestMax(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaStatusUsedRAMRequestMax)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaStatusUsedCPULimitAverage(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaStatusUsedCPULimitAvg)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaStatusUsedCPULimitMax(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaStatusUsedCPULimitMax)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaStatusUsedRAMLimitAverage(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaStatusUsedRAMLimitAvg)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaStatusUsedRAMLimitMax(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaStatusUsedRAMLimitMax)
}

func (mqa *MetricsQuerierAdapter) QueryDeploymentInfo(start, end time.Time) *source.Future[source.DeploymentInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeDeploymentInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DeploymentInfo)
}

func (mqa *MetricsQuerierAdapter) QueryDeploymentUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DeploymentUptime)
}

func (mqa *MetricsQuerierAdapter) QueryDeploymentAnnotations(start, end time.Time) *source.Future[source.AnnotationsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeAnnotationsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DeploymentAnnotations)
}

func (mqa *MetricsQuerierAdapter) QueryDeploymentMatchLabels(start, end time.Time) *source.Future[source.DeploymentLabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeDeploymentLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DeploymentMatchLabels)
}

func (mqa *MetricsQuerierAdapter) QueryStatefulSetInfo(start, end time.Time) *source.Future[source.StatefulSetInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeStatefulSetInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.StatefulSetInfo)
}

func (mqa *MetricsQuerierAdapter) QueryStatefulSetUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.StatefulSetUptime)
}

func (mqa *MetricsQuerierAdapter) QueryStatefulSetAnnotations(start, end time.Time) *source.Future[source.AnnotationsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeAnnotationsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.StatefulSetAnnotations)
}

func (mqa *MetricsQuerierAdapter) QueryStatefulSetMatchLabels(start, end time.Time) *source.Future[source.StatefulSetLabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeStatefulSetLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.StatefulSetMatchLabels)
}

func (mqa *MetricsQuerierAdapter) QueryDaemonSetInfo(start, end time.Time) *source.Future[source.DaemonSetInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeDaemonSetInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DaemonSetInfo)
}

func (mqa *MetricsQuerierAdapter) QueryDaemonSetUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DaemonSetUptime)
}

func (mqa *MetricsQuerierAdapter) QueryDaemonSetAnnotations(start, end time.Time) *source.Future[source.AnnotationsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeAnnotationsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DaemonSetAnnotations)
}

func (mqa *MetricsQuerierAdapter) QueryDaemonSetArguments(start, end time.Time) *source.Future[source.DaemonSetArgumentResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeDaemonSetArgumentResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DaemonSetArguments)
}

func (mqa *MetricsQuerierAdapter) QueryJobInfo(start, end time.Time) *source.Future[source.JobInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeJobInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.JobInfo)
}

func (mqa *MetricsQuerierAdapter) QueryJobUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.JobUptime)
}

func (mqa *MetricsQuerierAdapter) QueryJobAnnotations(start, end time.Time) *source.Future[source.AnnotationsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeAnnotationsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.JobAnnotations)
}

func (mqa *MetricsQuerierAdapter) QueryCronJobInfo(start, end time.Time) *source.Future[source.CronJobInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeCronJobInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.CronJobInfo)
}

func (mqa *MetricsQuerierAdapter) QueryCronJobUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.CronJobUptime)
}

func (mqa *MetricsQuerierAdapter) QueryCronJobLabels(start, end time.Time) *source.Future[source.LabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.CronJobLabels)
}

func (mqa *MetricsQuerierAdapter) QueryCronJobAnnotations(start, end time.Time) *source.Future[source.AnnotationsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeAnnotationsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.CronJobAnnotations)
}

func (mqa *MetricsQuerierAdapter) QueryReplicaSetInfo(start, end time.Time) *source.Future[source.ReplicaSetInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeReplicaSetInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ReplicaSetInfo)
}

func (mqa *MetricsQuerierAdapter) QueryReplicaSetUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ReplicaSetUptime)
}

func (mqa *MetricsQuerierAdapter) QueryReplicaSetLabels(start, end time.Time) *source.Future[source.LabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ReplicaSetLabels)
}

func (mqa *MetricsQuerierAdapter) QueryReplicaSetAnnotations(start, end time.Time) *source.Future[source.AnnotationsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeAnnotationsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ReplicaSetAnnotations)
}

func (mqa *MetricsQuerierAdapter) QueryReplicaSetOwners(start, end time.Time) *source.Future[source.OwnerResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeOwnerResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ReplicaSetOwners)
}

func (mqa *MetricsQuerierAdapter) QueryNamespaceInfo(start, end time.Time) *source.Future[source.NamespaceInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNamespaceInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NamespaceInfo)
}

func (mqa *MetricsQuerierAdapter) QueryServiceInfo(start, end time.Time) *source.Future[source.ServiceInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeServiceInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ServiceInfo)
}

func (mqa *MetricsQuerierAdapter) QueryServiceUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ServiceUptime)
}

func (mqa *MetricsQuerierAdapter) QueryNodeInfo(start, end time.Time) *source.Future[source.NodeInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeNodeInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeInfo)
}

func (mqa *MetricsQuerierAdapter) QueryNodeUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeUptime)
}

func (mqa *MetricsQuerierAdapter) QueryNodeResourceCapacities(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeResourceCapacities)
}

func (mqa *MetricsQuerierAdapter) QueryNodeResourcesAllocatable(start, end time.Time) *source.Future[source.ResourceResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.NodeResourcesAllocatable)
}

func (mqa *MetricsQuerierAdapter) QueryPVCUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVCUptime)
}

func (mqa *MetricsQuerierAdapter) QueryPVUptime(start, end time.Time) *source.Future[source.UptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PVUptime)
}

func (mqa *MetricsQuerierAdapter) QueryPodsWithDaemonSetOwner(start, end time.Time) *source.Future[source.PodsWithDaemonSetOwnerResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodsWithDaemonSetOwnerResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodsWithDaemonSetOwner)
}

func (mqa *MetricsQuerierAdapter) QueryPodsWithJobOwner(start, end time.Time) *source.Future[source.PodsWithJobOwnerResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodePodsWithJobOwnerResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.PodsWithJobOwner)
}

func (mqa *MetricsQuerierAdapter) QueryResourceQuotaInfo(start, end time.Time) *source.Future[source.ResourceQuotaInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeResourceQuotaInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ResourceQuotaInfo)
}

func (mqa *MetricsQuerierAdapter) QueryServiceSelectorLabels(start, end time.Time) *source.Future[source.ServiceLabelsResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeServiceLabelsResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.ServiceSelectorLabels)
}

func (mqa *MetricsQuerierAdapter) QueryDCGMDeviceInfo(start, end time.Time) *source.Future[source.DCGMDeviceInfoResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeDCGMDeviceInfoResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DCGMDeviceInfo)
}

func (mqa *MetricsQuerierAdapter) QueryDCGMDeviceUptime(start, end time.Time) *source.Future[source.DCGMDeviceUptimeResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeDCGMDeviceUptimeResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DCGMDeviceUptime)
}

func (mqa *MetricsQuerierAdapter) QueryDCGMContainerUsageAvg(start, end time.Time) *source.Future[source.DCGMDeviceContainerUsageResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeDCGMDeviceContainerUsageResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DCGMContainerUsageAvg)
}

func (mqa *MetricsQuerierAdapter) QueryDCGMContainerUsageMax(start, end time.Time) *source.Future[source.DCGMDeviceContainerUsageResult] {
	mqa.lock.RLock()
	defer mqa.lock.RUnlock()

	snapshot := mqa.metricsSnapshotFor(start, end)
	if snapshot == nil {
		return newErrorResult(source.DecodeDCGMDeviceContainerUsageResult, fmt.Errorf("invalid start/end duration: %s", end.Sub(start)))
	}

	return futureFrom(snapshot.DCGMContainerUsageMax)
}

// QueryDataCoverage is used for a non-compliant exporter -- we don't need to worry about implementation for now.
func (mqa *MetricsQuerierAdapter) QueryDataCoverage(limitDays int) (time.Time, time.Time, error) {
	return time.Time{}, time.Time{}, fmt.Errorf("not implemented")
}

// QueryInferencePromptTokens is not implemented for this adapter.
func (mqa *MetricsQuerierAdapter) QueryInferencePromptTokens(start, end time.Time) *source.Future[source.InferenceTokensResult] {
	return newErrorResult(source.DecodeInferenceTokensResult, fmt.Errorf("not implemented"))
}

// QueryInferenceGenerationTokens is not implemented for this adapter.
func (mqa *MetricsQuerierAdapter) QueryInferenceGenerationTokens(start, end time.Time) *source.Future[source.InferenceTokensResult] {
	return newErrorResult(source.DecodeInferenceTokensResult, fmt.Errorf("not implemented"))
}

// QueryInferenceInputProcessingTime is not implemented for this adapter.
func (mqa *MetricsQuerierAdapter) QueryInferenceInputProcessingTime(start, end time.Time) *source.Future[source.InferenceProcessingTimeResult] {
	return newErrorResult(source.DecodeInferenceProcessingTimeResult, fmt.Errorf("not implemented"))
}

// QueryInferenceOutputProcessingTime is not implemented for this adapter.
func (mqa *MetricsQuerierAdapter) QueryInferenceOutputProcessingTime(start, end time.Time) *source.Future[source.InferenceProcessingTimeResult] {
	return newErrorResult(source.DecodeInferenceProcessingTimeResult, fmt.Errorf("not implemented"))
}

// QueryInferenceCachedTokens is not implemented for this adapter.
func (mqa *MetricsQuerierAdapter) QueryInferenceCachedTokens(start, end time.Time) *source.Future[source.InferenceTokensResult] {
	return newErrorResult(source.DecodeInferenceTokensResult, fmt.Errorf("not implemented"))
}

// QueryInferenceCacheConfig is not implemented for this adapter.
func (mqa *MetricsQuerierAdapter) QueryInferenceCacheConfig(t time.Time) *source.Future[source.InferenceCacheConfigResult] {
	return newErrorResult(source.DecodeInferenceCacheConfigResult, fmt.Errorf("not implemented"))
}

func newErrorResult[T any](decoder source.ResultDecoder[T], err error) *source.Future[T] {
	ch := make(source.QueryResultsChan)
	go func() {
		results := source.NewQueryResults("")
		results.Error = err
		ch <- results
	}()

	return source.NewFuture(decoder, ch)
}

// futureFrom wraps a result set from a snapshot in a resolved Future.
//
// A nil result set must never reach source.NewFutureFrom. The core Future treats nil results as "not
// resolved yet" and waits on its results channel, which a passthrough Future leaves nil, so Await would
// block forever. Query results that were collected, even when there were no rows, are a non-nil empty
// slice. A nil one means the query was never collected for this snapshot, so it resolves to an error
// rather than to an empty result that would be read as "no data for this query".
func futureFrom[T any](results []*T) *source.Future[T] {
	if results == nil {
		return newErrorResult[T](nil, errNoSnapshotResults)
	}

	return source.NewFutureFrom(results)
}

var errNoSnapshotResults = errors.New("metrics snapshot holds no results for this query")

package emitter

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	stv1 "k8s.io/api/storage/v1"
	stats "k8s.io/kubelet/pkg/apis/stats/v1alpha1"

	"github.com/opencost/opencost/core/pkg/clusters"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
)

// KubernetesSnapshot contains the state of a Kubernetes cluster at a give n point in time.
type KubernetesSnapshot struct {
	Nodes                  []*v1.Node
	Pods                   []*v1.Pod
	ShortLivedPods         []*v1.Pod
	Namespaces             []*v1.Namespace
	Services               []*v1.Service
	DaemonSets             []*appsv1.DaemonSet
	Deployments            []*appsv1.Deployment
	StatefulSets           []*appsv1.StatefulSet
	ReplicaSets            []*appsv1.ReplicaSet
	PersistentVolumes      []*v1.PersistentVolume
	PersistentVolumeClaims []*v1.PersistentVolumeClaim
	StorageClasses         []*stv1.StorageClass
	Jobs                   []*batchv1.Job
	CronJobs               []*batchv1.CronJob
	PodDisruptionBudgets   []*policyv1.PodDisruptionBudget
	ReplicationControllers []*v1.ReplicationController
	ResourceQuotas         []*v1.ResourceQuota
}

// NodeStatsSummary contains summary data sets
type NodeStatsSummary struct {
	Stats []*stats.Summary
	CollectionErr error
}

// MetricsSummary contains the metrics results from opencost data source queries.
type MetricsSummary struct {
	Minutely []*MetricsSnapshot
	Hourly   []*MetricsSnapshot
	Daily    []*MetricsSnapshot
}

// MetricsSnapshot contains the metrics results from opencost data source queries.
type MetricsSnapshot struct {
	Window                               opencost.Window
	PVActiveMinutes                      []*source.PVActiveMinutesResult
	PVUsedAverage                        []*source.PVUsedAvgResult
	PVUsedMax                            []*source.PVUsedMaxResult
	LocalStorageActiveMinutes            []*source.LocalStorageActiveMinutesResult
	LocalStorageUsedAvg                  []*source.LocalStorageUsedAvgResult
	LocalStorageUsedMax                  []*source.LocalStorageUsedMaxResult
	KMLocalStorageBytes                  []*source.UIDValueResult
	KMLocalStorageUsedAvg                []*source.NodeUIDValueResult
	KMLocalStorageUsedMax                []*source.NodeUIDValueResult
	LocalStorageBytes                    []*source.LocalStorageBytesResult
	NodeActiveMinutes                    []*source.NodeActiveMinutesResult
	NodeCPUCoresCapacity                 []*source.NodeCPUCoresCapacityResult
	NodeCPUCoresAllocatable              []*source.NodeCPUCoresAllocatableResult
	NodeRAMBytesCapacity                 []*source.NodeRAMBytesCapacityResult
	NodeRAMBytesAllocatable              []*source.NodeRAMBytesAllocatableResult
	NodeGPUCount                         []*source.NodeGPUCountResult
	NodeCPUModeTotal                     []*source.NodeCPUModeTotalResult
	NodeIsSpot                           []*source.NodeIsSpotResult
	NodeRAMSystemPercent                 []*source.NodeRAMSystemPercentResult
	NodeRAMUserPercent                   []*source.NodeRAMUserPercentResult
	LBActiveMinutes                      []*source.LBActiveMinutesResult
	LBPricePerHr                         []*source.LBPricePerHrResult
	ClusterInfo                          []*source.ClusterInfoResult
	ClusterKubeModelVersion              []*source.ClusterKubeModelVersionResult
	ClusterUptime                        []*source.UptimeResult
	ClusterManagementDuration            []*source.ClusterManagementDurationResult
	ClusterManagementPricePerHr          []*source.ClusterManagementPricePerHrResult
	Pods                                 []*source.PodsResult
	PodsUID                              []*source.PodsResult
	RAMBytesAllocated                    []*source.RAMBytesAllocatedResult
	RAMRequests                          []*source.RAMRequestsResult
	RAMLimits                            []*source.RAMLimitsResult
	RAMUsageAvg                          []*source.RAMUsageAvgResult
	RAMUsageMax                          []*source.RAMUsageMaxResult
	NodeRAMPricePerGiBHr                 []*source.NodeRAMPricePerGiBHrResult
	CPUCoresAllocated                    []*source.CPUCoresAllocatedResult
	CPURequests                          []*source.CPURequestsResult
	CPULimits                            []*source.CPULimitsResult
	CPUUsageAvg                          []*source.CPUUsageAvgResult
	CPUUsageMax                          []*source.CPUUsageMaxResult
	NodeCPUPricePerHr                    []*source.NodeCPUPricePerHrResult
	GPUsAllocated                        []*source.GPUsAllocatedResult
	GPUsRequested                        []*source.GPUsRequestedResult
	GPUsUsageAvg                         []*source.GPUsUsageAvgResult
	GPUsUsageMax                         []*source.GPUsUsageMaxResult
	NodeGPUPricePerHr                    []*source.NodeGPUPricePerHrResult
	GPUInfo                              []*source.GPUInfoResult
	IsGPUShared                          []*source.IsGPUSharedResult
	PodPVCAllocation                     []*source.PodPVCAllocationResult
	PVCBytesRequested                    []*source.PVCBytesRequestedResult
	PVCBytesUsedAvg                      []*source.PVCUIDValueResult
	PVCBytesUsedMax                      []*source.PVCUIDValueResult
	PVCInfo                              []*source.PVCInfoResult
	KMPVCInfo                            []*source.PVCInfoResult
	PVBytes                              []*source.PVBytesResult
	PVPricePerGiBHour                    []*source.PVPricePerGiBHourResult
	PVInfo                               []*source.PVInfoResult
	KMPVInfo                             []*source.PVInfoResult
	NetZoneGiB                           []*source.NetZoneGiBResult
	NetZonePricePerGiB                   []*source.NetZonePricePerGiBResult
	NetRegionGiB                         []*source.NetRegionGiBResult
	NetRegionPricePerGiB                 []*source.NetRegionPricePerGiBResult
	NetInternetGiB                       []*source.NetInternetGiBResult
	NetInternetPricePerGiB               []*source.NetInternetPricePerGiBResult
	NetInternetServiceGiB                []*source.NetInternetServiceGiBResult
	NetNatGatewayPricePerGiB             []*source.NetNatGatewayPricePerGiBResult
	NetNatGatewayGiB                     []*source.NetNatGatewayGiBResult
	NetTransferBytes                     []*source.NetTransferBytesResult
	NetZoneIngressGiB                    []*source.NetZoneIngressGiBResult
	NetRegionIngressGiB                  []*source.NetRegionIngressGiBResult
	NetInternetIngressGiB                []*source.NetInternetIngressGiBResult
	NetInternetServiceIngressGiB         []*source.NetInternetServiceIngressGiBResult
	NetNatGatewayIngressPricePerGiB      []*source.NetNatGatewayPricePerGiBResult
	NetNatGatewayIngressGiB              []*source.NetNatGatewayIngressGiBResult
	NetReceiveBytes                      []*source.NetReceiveBytesResult
	NamespaceUptime                      []*source.UptimeResult
	NamespaceAnnotations                 []*source.NamespaceAnnotationsResult
	PodAnnotations                       []*source.PodAnnotationsResult
	NodeLabels                           []*source.NodeLabelsResult
	NamespaceLabels                      []*source.NamespaceLabelsResult
	PodLabels                            []*source.PodLabelsResult
	DeploymentLabels                     []*source.LabelsResult
	StatefulSetLabels                    []*source.LabelsResult
	DaemonSetLabels                      []*source.LabelsResult
	JobLabels                            []*source.LabelsResult
	PodsWithReplicaSetOwner              []*source.PodsWithReplicaSetOwnerResult
	ReplicaSetsWithoutOwners             []*source.ReplicaSetsWithoutOwnersResult
	ReplicaSetsWithRollout               []*source.ReplicaSetsWithRolloutResult
	ResourceQuotaUptime                  []*source.UptimeResult
	ResourceQuotaSpecCPURequestAvg       []*source.ResourceResult
	ResourceQuotaSpecCPURequestMax       []*source.ResourceResult
	ResourceQuotaSpecRAMRequestAvg       []*source.ResourceResult
	ResourceQuotaSpecRAMRequestMax       []*source.ResourceResult
	ResourceQuotaSpecCPULimitAvg         []*source.ResourceResult
	ResourceQuotaSpecCPULimitMax         []*source.ResourceResult
	ResourceQuotaSpecRAMLimitAvg         []*source.ResourceResult
	ResourceQuotaSpecRAMLimitMax         []*source.ResourceResult
	ResourceQuotaStatusUsedCPURequestAvg []*source.ResourceResult
	ResourceQuotaStatusUsedCPURequestMax []*source.ResourceResult
	ResourceQuotaStatusUsedRAMRequestAvg []*source.ResourceResult
	ResourceQuotaStatusUsedRAMRequestMax []*source.ResourceResult
	ResourceQuotaStatusUsedCPULimitAvg   []*source.ResourceResult
	ResourceQuotaStatusUsedCPULimitMax   []*source.ResourceResult
	ResourceQuotaStatusUsedRAMLimitAvg   []*source.ResourceResult
	ResourceQuotaStatusUsedRAMLimitMax   []*source.ResourceResult
	NodeInfo                             []*source.NodeInfoResult
	NodeUptime                           []*source.UptimeResult
	NodeResourceCapacities               []*source.ResourceResult
	NodeResourcesAllocatable             []*source.ResourceResult
	PodInfo                              []*source.PodInfoResult
	PodUptime                            []*source.UptimeResult
	PodOwners                            []*source.OwnerResult
	PodPVCVolumes                        []*source.PodPVCVolumeResult
	PodNetworkEgressBytes                []*source.PodNetworkBytesResult
	PodNetworkIngressBytes               []*source.PodNetworkBytesResult
	ContainerUptime                      []*source.ContainerUptimeResult
	ContainerResourceRequests            []*source.ContainerResourceResult
	ContainerResourceLimits              []*source.ContainerResourceResult
	DCGMDeviceInfo                       []*source.DCGMDeviceInfoResult
	DCGMDeviceUptime                     []*source.DCGMDeviceUptimeResult
	DCGMContainerUsageAvg                []*source.DCGMDeviceContainerUsageResult
	DCGMContainerUsageMax                []*source.DCGMDeviceContainerUsageResult
	PVCUptime                            []*source.UptimeResult
	PVUptime                             []*source.UptimeResult
	DeploymentInfo                       []*source.DeploymentInfoResult
	DeploymentUptime                     []*source.UptimeResult
	DeploymentAnnotations                []*source.AnnotationsResult
	DeploymentMatchLabels                []*source.DeploymentLabelsResult
	StatefulSetInfo                      []*source.StatefulSetInfoResult
	StatefulSetUptime                    []*source.UptimeResult
	StatefulSetAnnotations               []*source.AnnotationsResult
	StatefulSetMatchLabels               []*source.StatefulSetLabelsResult
	DaemonSetInfo                        []*source.DaemonSetInfoResult
	DaemonSetUptime                      []*source.UptimeResult
	DaemonSetAnnotations                 []*source.AnnotationsResult
	DaemonSetArguments                   []*source.DaemonSetArgumentResult
	JobInfo                              []*source.JobInfoResult
	JobUptime                            []*source.UptimeResult
	JobAnnotations                       []*source.AnnotationsResult
	CronJobInfo                          []*source.CronJobInfoResult
	CronJobUptime                        []*source.UptimeResult
	CronJobLabels                        []*source.LabelsResult
	CronJobAnnotations                   []*source.AnnotationsResult
	ReplicaSetInfo                       []*source.ReplicaSetInfoResult
	ReplicaSetUptime                     []*source.UptimeResult
	ReplicaSetLabels                     []*source.LabelsResult
	ReplicaSetAnnotations                []*source.AnnotationsResult
	ReplicaSetOwners                     []*source.OwnerResult
	NamespaceInfo                        []*source.NamespaceInfoResult
	ServiceInfo                          []*source.ServiceInfoResult
	ServiceUptime                        []*source.UptimeResult
	ServiceSelectorLabels                []*source.ServiceLabelsResult
	PodsWithDaemonSetOwner               []*source.PodsWithDaemonSetOwnerResult
	PodsWithJobOwner                     []*source.PodsWithJobOwnerResult
	ResourceQuotaInfo                    []*source.ResourceQuotaInfoResult
}

// ClusterSnapshot is a point-in-time view of the cluster made of independently collected components.
//
// A snapshot returned together with a non-nil error from `SnapshotProvider.SnapshotOf` is incomplete:
// each component that failed to collect is nil. Check for a component with `Has` before using it.
type ClusterSnapshot struct {
	ClusterInfo *clusters.ClusterInfo
	Kubernetes  *KubernetesSnapshot
	NodeStats   *NodeStatsSummary
	Metrics     *MetricsSummary
}

// SnapshotComponent names one independently collected part of a `ClusterSnapshot`.
type SnapshotComponent string

const (
	ComponentClusterInfo SnapshotComponent = "cluster-info"
	ComponentKubernetes  SnapshotComponent = "kubernetes"
	ComponentNodeStats   SnapshotComponent = "node-stats"
	ComponentMetrics     SnapshotComponent = "metrics"
)

// Has reports whether the snapshot holds the given component.
func (cs *ClusterSnapshot) Has(c SnapshotComponent) bool {
	if cs == nil {
		return false
	}

	switch c {
	case ComponentClusterInfo:
		return cs.ClusterInfo != nil
	case ComponentKubernetes:
		return cs.Kubernetes != nil
	case ComponentNodeStats:
		return cs.NodeStats != nil
	case ComponentMetrics:
		return cs.Metrics != nil
	}
	return false
}

// Missing returns the components out of `required` that the snapshot does not hold.
func (cs *ClusterSnapshot) Missing(required []SnapshotComponent) []SnapshotComponent {
	var missing []SnapshotComponent
	for _, c := range required {
		if !cs.Has(c) {
			missing = append(missing, c)
		}
	}
	return missing
}

// ComponentRequirer is an optional interface that an Emitter can implement to say which snapshot
// components it needs. The exporter only calls `Init` with a snapshot that holds every component in
// InitComponents, retrying on later intervals until it does, and skips an `Emit` whose snapshot lacks
// any component in EmitComponents.
//
// An emitter that does not implement it is only given complete snapshots (no component failed).
type ComponentRequirer interface {
	// InitComponents returns the components `Init` reads.
	InitComponents() []SnapshotComponent

	// EmitComponents returns the components `Emit` cannot run without. An emitter that can carry on with
	// whatever a snapshot holds, keeping what it already has for the rest, returns none.
	EmitComponents() []SnapshotComponent
}

// Emitter is a contract for an implementation which is directly sent cluster data snapshots on
// a regular interval.
type Emitter interface {
	// ID returns the identifier of the emitter for identification purposes.
	ID() EmitterID

	// Init is called with a `ClusterSnapshot` to pre-populate any emitter data before receiving
	// the regular interval snapshots from the exporter.
	Init(*ClusterSnapshot) error

	// Emit emits the `ClusterSnapshot` based on the emitter's implementation.
	Emit(context.Context, *ClusterSnapshot) error
}

// HealthDetailer is an optional interface that an Emitter can implement to describe a degraded state that
// does not fail the liveness check, such as never having been initialized. The agent shows the detail in the
// body of a healthy /healthz response so that an operator can see it. It returns an empty string when there
// is nothing to report.
type HealthDetailer interface {
	HealthDetail() string
}

// HealthChecker is an optional interface that an Emitter can implement to participate
// in the agent's /healthz liveness check. If Healthy() returns false, the agent reports
// itself unhealthy and the kubelet liveness probe will eventually restart it.
type HealthChecker interface {
	Healthy() bool
}

package metrics

import (
	"slices"
	"sync"

	finv1 "github.com/cybozu-go/fin/api/v1"
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

const (
	metricNamespace = "fin"

	backupKindFull        = "full"
	backupKindIncremental = "incremental"

	// Labels
	pvcLabel        = "pvc"
	pvcNSLabel      = "pvc_namespace"
	nsLabel         = "namespace"
	fbcLabel        = "finbackupconfig"
	cephNSLabel     = "ceph_namespace"
	nodeLabel       = "node"
	backupKindLabel = "backup_create_kind"
	statusLabel     = "status"
	restoreLabel    = "finrestore"
	finbackupLabel  = "finbackup"
	conditionLabel  = "condition"
)

var (
	finbackupconfigInfo = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "finbackupconfig_info",
			Help:      "Information about FinBackupConfig",
		},
		[]string{cephNSLabel, pvcLabel, pvcNSLabel, nsLabel, fbcLabel, nodeLabel},
	)

	backupDurationSeconds = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: metricNamespace,
			Name:      "backup_duration_seconds",
			Help:      "Duration of backup operations in seconds",
			Buckets:   []float64{600, 1800, 3600, 10800, 21600, 43200, 86400, 172800}, // 10m, 30m, 1h, 3h, 6h, 12h, 24h, 48h
		},
		[]string{cephNSLabel, pvcLabel, pvcNSLabel},
	)

	backupCreateStatus = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "backup_create_status",
			Help:      "Current backup execution state per PVC and backup kind",
		},
		[]string{cephNSLabel, pvcNSLabel, pvcLabel, backupKindLabel},
	)

	backupStatusCondition = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "backup_status_condition",
			Help:      "Current status condition per FinBackup. The status label is True, False or Unknown, as in the API",
		},
		[]string{cephNSLabel, nsLabel, finbackupLabel, pvcNSLabel, pvcLabel, conditionLabel, statusLabel},
	)

	backupSnapshotCreationTimestamp = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "backup_snapshot_creation_timestamp_seconds",
			Help:      "Unix time when the snapshot of the FinBackup was created",
		},
		[]string{cephNSLabel, nsLabel, finbackupLabel, pvcNSLabel, pvcLabel},
	)

	backupStartTimestamp = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "backup_start_timestamp_seconds",
			Help:      "Unix time when the FinBackup started to be stored to the node, after waiting for its turn",
		},
		[]string{cephNSLabel, nsLabel, finbackupLabel, pvcNSLabel, pvcLabel},
	)

	backupCompletionTimestamp = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "backup_completion_timestamp_seconds",
			Help:      "Unix time when the FinBackup was verified, or stored to the node if its verification is skipped",
		},
		[]string{cephNSLabel, nsLabel, finbackupLabel, pvcNSLabel, pvcLabel},
	)

	restoreInfo = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "restore_info",
			Help:      "Information about FinRestore and associated PVC",
		},
		[]string{cephNSLabel, nsLabel, restoreLabel, pvcNSLabel, pvcLabel},
	)

	restoreStatusCondition = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "restore_status_condition",
			Help:      "Current restore status condition per FinRestore",
		},
		[]string{nsLabel, restoreLabel, conditionLabel, statusLabel},
	)

	restoreCreationTimeStamp = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: metricNamespace,
			Name:      "restore_creation_timestamp",
			Help:      "Creation timestamp of the FinRestore resource",
		},
		[]string{nsLabel, restoreLabel},
	)

	registerOnce sync.Once
)

// finbackupconfigInfoKey identifies the FinBackupConfig a finbackupconfig_info series is for.
type finbackupconfigInfoKey struct {
	cephNamespace, namespace, name string
}

var (
	// finbackupconfigInfoLabels holds the label values each FinBackupConfig was last
	// reported with, so that a series with outdated values can be deleted exactly,
	// without scanning every series or leaving a moment without any series.
	finbackupconfigInfoMu     sync.Mutex
	finbackupconfigInfoLabels = map[finbackupconfigInfoKey][]string{}
)

// SetFinBackupConfigInfo reports status.node, which is spec.node when set and otherwise
// the node selected by the controller. The series of the FinBackupConfig with older
// label values, such as a previously selected node, is replaced.
func SetFinBackupConfigInfo(fbc *finv1.FinBackupConfig, cephNamespace string) {
	if fbc == nil {
		return
	}
	key := finbackupconfigInfoKey{cephNamespace, fbc.Namespace, fbc.Name}
	labels := []string{cephNamespace, fbc.Spec.PVC, fbc.Spec.PVCNamespace, fbc.Namespace, fbc.Name, fbc.Status.Node}

	finbackupconfigInfoMu.Lock()
	defer finbackupconfigInfoMu.Unlock()
	// The new series is set before the old one is deleted, so a scrape always sees one.
	finbackupconfigInfo.WithLabelValues(labels...).Set(1)
	if old, ok := finbackupconfigInfoLabels[key]; ok && !slices.Equal(old, labels) {
		finbackupconfigInfo.DeleteLabelValues(old...)
	}
	finbackupconfigInfoLabels[key] = labels
}

// DeleteFinBackupConfigInfo deletes the series of the FinBackupConfig named by name.
func DeleteFinBackupConfigInfo(name types.NamespacedName, cephNamespace string) {
	key := finbackupconfigInfoKey{cephNamespace, name.Namespace, name.Name}

	finbackupconfigInfoMu.Lock()
	defer finbackupconfigInfoMu.Unlock()
	if old, ok := finbackupconfigInfoLabels[key]; ok {
		finbackupconfigInfo.DeleteLabelValues(old...)
		delete(finbackupconfigInfoLabels, key)
	}
}

// FinBackupConfigInfoMetricForTest exposes the metric only so that tests in other
// packages can inspect it. Do not use it outside tests; update the metric through
// SetFinBackupConfigInfo and DeleteFinBackupConfigInfo instead.
func FinBackupConfigInfoMetricForTest() *prometheus.GaugeVec {
	return finbackupconfigInfo
}

// InitBackupDurationSeconds creates the series with empty labels, without observing, so that
// backup_duration_seconds_count is exported as 0 even before any backup completes
// (e.g. right after a controller restart).
func InitBackupDurationSeconds() {
	backupDurationSeconds.WithLabelValues("", "", "")
}

func SetBackupDurationSeconds(fb *finv1.FinBackup, untilCondition, cephNamespace string) {
	if fb == nil {
		return
	}
	start := fb.Status.BackupStartTime
	end := meta.FindStatusCondition(fb.Status.Conditions, untilCondition)
	if start.IsZero() || end == nil {
		return
	}
	duration := end.LastTransitionTime.Sub(start.Time)
	backupDurationSeconds.WithLabelValues(cephNamespace, fb.Spec.PVC, fb.Spec.PVCNamespace).Observe(float64(duration.Seconds()))
}

func SetBackupCreateStatus(fb *finv1.FinBackup, cephNamespace string, inProgress, fullBackup bool) {
	if fb == nil {
		return
	}
	var fullValue, incrementalValue float64
	if inProgress {
		if fullBackup {
			fullValue = 1.0
		} else {
			incrementalValue = 1.0
		}
	}
	backupCreateStatus.WithLabelValues(cephNamespace, fb.Spec.PVCNamespace, fb.Spec.PVC, backupKindFull).Set(fullValue)
	backupCreateStatus.WithLabelValues(cephNamespace, fb.Spec.PVCNamespace, fb.Spec.PVC, backupKindIncremental).Set(incrementalValue)
}

// SetBackupStatusCondition reports every condition of the FinBackup, setting the series
// of its current status to 1 and those of the other statuses to 0.
func SetBackupStatusCondition(fb *finv1.FinBackup, cephNamespace string) {
	if fb == nil {
		return
	}
	statuses := []metav1.ConditionStatus{metav1.ConditionTrue, metav1.ConditionFalse, metav1.ConditionUnknown}
	for _, cond := range fb.Status.Conditions {
		for _, status := range statuses {
			value := 0.0
			if cond.Status == status {
				value = 1.0
			}
			backupStatusCondition.WithLabelValues(
				cephNamespace, fb.Namespace, fb.Name, fb.Spec.PVCNamespace, fb.Spec.PVC, cond.Type, string(status),
			).Set(value)
		}
	}
}

// DeleteBackupStatusCondition deletes every series of the FinBackup named by name. It needs
// only the name, so that it works after the FinBackup is gone.
func DeleteBackupStatusCondition(name types.NamespacedName, cephNamespace string) {
	backupStatusCondition.DeletePartialMatch(prometheus.Labels{
		cephNSLabel:    cephNamespace,
		nsLabel:        name.Namespace,
		finbackupLabel: name.Name,
	})
}

// SetBackupTimestamps reports the times recorded in the status of the FinBackup. A time not
// recorded yet has no series.
func SetBackupTimestamps(fb *finv1.FinBackup, cephNamespace string) {
	set := func(vec *prometheus.GaugeVec, t metav1.Time) {
		if t.IsZero() {
			return
		}
		vec.WithLabelValues(
			cephNamespace, fb.Namespace, fb.Name, fb.Spec.PVCNamespace, fb.Spec.PVC,
		).Set(float64(t.Unix()))
	}
	set(backupSnapshotCreationTimestamp, fb.Status.CreatedAt)
	set(backupStartTimestamp, fb.Status.BackupStartTime)
	set(backupCompletionTimestamp, backupCompletionTime(fb))
}

// backupCompletionTime returns the end of the period backup_duration_seconds measures, or
// the zero time if the FinBackup has not completed successfully.
func backupCompletionTime(fb *finv1.FinBackup) metav1.Time {
	completed := finv1.BackupConditionVerified
	if fb.IsVerificationSkipped() {
		completed = finv1.BackupConditionStoredToNode
	}
	cond := meta.FindStatusCondition(fb.Status.Conditions, completed)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		return metav1.Time{}
	}
	return cond.LastTransitionTime
}

// DeleteBackupTimestamps deletes the series SetBackupTimestamps set for the FinBackup named
// by name. It needs only the name, so that it works after the FinBackup is gone.
func DeleteBackupTimestamps(name types.NamespacedName, cephNamespace string) {
	for _, vec := range []*prometheus.GaugeVec{
		backupSnapshotCreationTimestamp, backupStartTimestamp, backupCompletionTimestamp,
	} {
		vec.DeletePartialMatch(prometheus.Labels{
			cephNSLabel:    cephNamespace,
			nsLabel:        name.Namespace,
			finbackupLabel: name.Name,
		})
	}
}

func SetRestoreInfo(fr *finv1.FinRestore, cephNamespace, pvcNamespace, pvcName string) {
	if fr == nil {
		return
	}
	restoreInfo.WithLabelValues(cephNamespace, fr.Namespace, fr.Name, pvcNamespace, pvcName).Set(1)
}

func SetRestoreStatusCondition(fr *finv1.FinRestore) {
	if fr == nil {
		return
	}

	statuses := []metav1.ConditionStatus{metav1.ConditionTrue, metav1.ConditionFalse, metav1.ConditionUnknown}
	for _, cond := range fr.Status.Conditions {
		for _, status := range statuses {
			value := 0.0
			if cond.Status == status {
				value = 1.0
			}
			restoreStatusCondition.WithLabelValues(fr.Namespace, fr.Name, cond.Type, string(status)).Set(value)
		}
	}
}

func SetRestoreCreationTimestamp(fr *finv1.FinRestore) {
	if fr == nil {
		return
	}
	if fr.CreationTimestamp.IsZero() {
		return
	}
	restoreCreationTimeStamp.WithLabelValues(fr.Namespace, fr.Name).Set(float64(fr.CreationTimestamp.Unix()))
}

func DeleteRestoreMetrics(fr *finv1.FinRestore, cephNamespace, pvcNamespace, pvcName string) {
	if fr == nil {
		return
	}

	restoreInfo.DeleteLabelValues(cephNamespace, fr.Namespace, fr.Name, pvcNamespace, pvcName)

	statuses := []metav1.ConditionStatus{metav1.ConditionTrue, metav1.ConditionFalse, metav1.ConditionUnknown}
	for _, cond := range fr.Status.Conditions {
		for _, status := range statuses {
			restoreStatusCondition.DeleteLabelValues(fr.Namespace, fr.Name, cond.Type, string(status))
		}
	}
	restoreCreationTimeStamp.DeleteLabelValues(fr.Namespace, fr.Name)
}

func BackupCreateStatusMetricForTest() *prometheus.GaugeVec {
	return backupCreateStatus
}

func Register() {
	registerOnce.Do(func() {
		metrics.Registry.MustRegister(
			finbackupconfigInfo,
			backupCreateStatus,
			backupDurationSeconds,
			backupStatusCondition,
			backupSnapshotCreationTimestamp,
			backupStartTimestamp,
			backupCompletionTimestamp,
			restoreInfo,
			restoreStatusCondition,
			restoreCreationTimeStamp,
		)
	})
}

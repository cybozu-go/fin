package metrics

import (
	"fmt"
	"strings"
	"testing"

	finv1 "github.com/cybozu-go/fin/api/v1"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const testCephNS = "ceph"

func newFinBackupConfig(name, node string) *finv1.FinBackupConfig {
	return &finv1.FinBackupConfig{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
		Spec:       finv1.FinBackupConfigSpec{PVC: "pvc-" + name, PVCNamespace: "pvc-ns"},
		Status:     finv1.FinBackupConfigStatus{Node: node},
	}
}

// requireFinBackupConfigInfo asserts that finbackupconfig_info has exactly the series of
// the given FinBackupConfigs, each labeled with its status.node.
func requireFinBackupConfigInfo(t *testing.T, fbcs ...*finv1.FinBackupConfig) {
	t.Helper()
	expected := "# HELP fin_finbackupconfig_info Information about FinBackupConfig\n" +
		"# TYPE fin_finbackupconfig_info gauge\n"
	for _, fbc := range fbcs {
		expected += fmt.Sprintf(
			"fin_finbackupconfig_info{ceph_namespace=%q,finbackupconfig=%q,namespace=%q,node=%q,pvc=%q,pvc_namespace=%q} 1\n",
			testCephNS, fbc.Name, fbc.Namespace, fbc.Status.Node, fbc.Spec.PVC, fbc.Spec.PVCNamespace)
	}
	require.NoError(t, testutil.CollectAndCompare(finbackupconfigInfo, strings.NewReader(expected)))
}

func resetFinBackupConfigInfo() {
	finbackupconfigInfoMu.Lock()
	defer finbackupconfigInfoMu.Unlock()
	finbackupconfigInfo.Reset()
	clear(finbackupconfigInfoLabels)
}

func TestFinBackupConfigInfo(t *testing.T) {
	resetFinBackupConfigInfo()
	t.Cleanup(resetFinBackupConfigInfo)

	fbc := newFinBackupConfig("fbc", "")
	other := newFinBackupConfig("other", "node-x")
	SetFinBackupConfigInfo(other, testCephNS)

	// An unassigned FinBackupConfig reports an empty node.
	SetFinBackupConfigInfo(fbc, testCephNS)
	requireFinBackupConfigInfo(t, fbc, other)

	// The series with the old node is replaced, not left beside the new one.
	fbc.Status.Node = "node-a"
	SetFinBackupConfigInfo(fbc, testCephNS)
	requireFinBackupConfigInfo(t, fbc, other)

	// Setting the same values again keeps the series.
	SetFinBackupConfigInfo(fbc, testCephNS)
	requireFinBackupConfigInfo(t, fbc, other)

	// Only the series of the deleted FinBackupConfig goes away.
	DeleteFinBackupConfigInfo(client.ObjectKeyFromObject(fbc), testCephNS)
	requireFinBackupConfigInfo(t, other)
}

func newFinBackup(name string, conds ...metav1.Condition) *finv1.FinBackup {
	return &finv1.FinBackup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
		Spec:       finv1.FinBackupSpec{PVC: "pvc", PVCNamespace: "pvc-ns"},
		Status:     finv1.FinBackupStatus{Conditions: conds},
	}
}

func requireBackupStatusCondition(t *testing.T, expected string) {
	t.Helper()
	header := "# HELP fin_backup_status_condition Current status condition per FinBackup. The status label is True, False or Unknown, as in the API\n" +
		"# TYPE fin_backup_status_condition gauge\n"
	if expected == "" {
		header = ""
	}
	require.NoError(t, testutil.CollectAndCompare(backupStatusCondition, strings.NewReader(header+expected)))
}

func backupStatusConditionSeries(
	cephNS string, fb *finv1.FinBackup, condition string, current metav1.ConditionStatus,
) string {
	var s string
	for _, status := range []metav1.ConditionStatus{metav1.ConditionFalse, metav1.ConditionTrue, metav1.ConditionUnknown} {
		value := 0
		if status == current {
			value = 1
		}
		s += fmt.Sprintf(
			"fin_backup_status_condition{ceph_namespace=%q,condition=%q,finbackup=%q,namespace=%q,pvc=%q,pvc_namespace=%q,status=%q} %d\n",
			cephNS, condition, fb.Name, fb.Namespace, fb.Spec.PVC, fb.Spec.PVCNamespace, status, value)
	}
	return s
}

func TestBackupStatusCondition(t *testing.T) {
	backupStatusCondition.Reset()
	t.Cleanup(backupStatusCondition.Reset)

	failed := newFinBackup("failed",
		metav1.Condition{Type: finv1.BackupConditionStoredToNode, Status: metav1.ConditionTrue},
		metav1.Condition{Type: finv1.BackupConditionVerified, Status: metav1.ConditionFalse},
	)
	corrupted := newFinBackup("corrupted",
		metav1.Condition{Type: finv1.BackupConditionChecksumMismatched, Status: metav1.ConditionTrue},
	)
	SetBackupStatusCondition(failed, testCephNS)
	SetBackupStatusCondition(corrupted, testCephNS)
	requireBackupStatusCondition(t,
		backupStatusConditionSeries(testCephNS, corrupted, finv1.BackupConditionChecksumMismatched, metav1.ConditionTrue)+
			backupStatusConditionSeries(testCephNS, failed, finv1.BackupConditionStoredToNode, metav1.ConditionTrue)+
			backupStatusConditionSeries(testCephNS, failed, finv1.BackupConditionVerified, metav1.ConditionFalse))

	// A status change moves the 1 to the series of the new status.
	failed.Status.Conditions[1].Status = metav1.ConditionTrue
	SetBackupStatusCondition(failed, testCephNS)
	requireBackupStatusCondition(t,
		backupStatusConditionSeries(testCephNS, corrupted, finv1.BackupConditionChecksumMismatched, metav1.ConditionTrue)+
			backupStatusConditionSeries(testCephNS, failed, finv1.BackupConditionStoredToNode, metav1.ConditionTrue)+
			backupStatusConditionSeries(testCephNS, failed, finv1.BackupConditionVerified, metav1.ConditionTrue))

	// Only the series of the deleted FinBackup go away.
	DeleteBackupStatusCondition(client.ObjectKeyFromObject(failed), testCephNS)
	requireBackupStatusCondition(t,
		backupStatusConditionSeries(testCephNS, corrupted, finv1.BackupConditionChecksumMismatched, metav1.ConditionTrue))

	DeleteBackupStatusCondition(client.ObjectKeyFromObject(corrupted), testCephNS)
	requireBackupStatusCondition(t, "")
}

func TestBackupTimestamps(t *testing.T) {
	vecs := []*prometheus.GaugeVec{backupSnapshotCreationTimestamp, backupStartTimestamp, backupCompletionTimestamp}
	for _, vec := range vecs {
		vec.Reset()
		t.Cleanup(vec.Reset)
	}
	seriesOf := func(fb *finv1.FinBackup, cephNS string) prometheus.Labels {
		return prometheus.Labels{
			"ceph_namespace": cephNS, "namespace": fb.Namespace, "finbackup": fb.Name,
			"pvc_namespace": fb.Spec.PVCNamespace, "pvc": fb.Spec.PVC,
		}
	}

	verified := metav1.Condition{
		Type: finv1.BackupConditionVerified, Status: metav1.ConditionTrue, LastTransitionTime: metav1.Unix(3, 0),
	}
	older, newer := newFinBackup("older", verified), newFinBackup("newer", verified)
	for _, fb := range []*finv1.FinBackup{older, newer} {
		fb.Status.CreatedAt = metav1.Unix(1, 0)
		fb.Status.BackupStartTime = metav1.Unix(2, 0)
	}

	SetBackupTimestamps(newFinBackup("no-snapshot-yet"), testCephNS)
	SetBackupTimestamps(older, testCephNS)
	SetBackupTimestamps(older, "other-ceph")
	SetBackupTimestamps(newer, testCephNS)
	DeleteBackupTimestamps(client.ObjectKeyFromObject(older), testCephNS)
	for i, vec := range vecs {
		require.Equal(t, 2, testutil.CollectAndCount(vec))
		require.Equal(t, float64(i+1), testutil.ToFloat64(vec.With(seriesOf(older, "other-ceph"))))
		require.Equal(t, float64(i+1), testutil.ToFloat64(vec.With(seriesOf(newer, testCephNS))))
	}
}

func TestBackupCompletionTime(t *testing.T) {
	stored, verified := metav1.Unix(1, 0), metav1.Unix(2, 0)
	for name, tt := range map[string]struct {
		condition string
		status    metav1.ConditionStatus
		expected  metav1.Time
	}{
		"verified":             {finv1.BackupConditionVerified, metav1.ConditionTrue, verified},
		"failed verification":  {finv1.BackupConditionVerified, metav1.ConditionFalse, metav1.Time{}},
		"verification skipped": {finv1.BackupConditionVerificationSkipped, metav1.ConditionTrue, stored},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tt.expected, backupCompletionTime(newFinBackup("fb",
				metav1.Condition{Type: finv1.BackupConditionStoredToNode, Status: metav1.ConditionTrue, LastTransitionTime: stored},
				metav1.Condition{Type: tt.condition, Status: tt.status, LastTransitionTime: verified},
			)))
		})
	}
}

func TestDeleteBackupStatusConditionKeepsOtherCephNamespace(t *testing.T) {
	backupStatusCondition.Reset()
	t.Cleanup(backupStatusCondition.Reset)

	fb := newFinBackup("fb", metav1.Condition{Type: finv1.BackupConditionVerified, Status: metav1.ConditionFalse})
	SetBackupStatusCondition(fb, testCephNS)
	SetBackupStatusCondition(fb, "other-ceph")

	DeleteBackupStatusCondition(client.ObjectKeyFromObject(fb), testCephNS)
	requireBackupStatusCondition(t,
		backupStatusConditionSeries("other-ceph", fb, finv1.BackupConditionVerified, metav1.ConditionFalse))
}

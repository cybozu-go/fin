package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	finv1 "github.com/cybozu-go/fin/api/v1"
	"github.com/cybozu-go/fin/internal/infrastructure/nlv"
	"github.com/cybozu-go/fin/internal/model"
	"github.com/cybozu-go/fin/internal/pkg/metrics"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

const (
	FinBackupFinalizerName = "finbackup.fin.cybozu.io/finalizer"

	// Labels
	labelBackupTargetPVCUID   = "fin.cybozu.io/backup-target-pvc-uid"
	labelAppNameValue         = "fin"
	labelComponentBackupJob   = "backup-job"
	labelComponentCleanupJob  = "cleanup-job"
	labelComponentDeletionJob = "deletion-job"
	labelKeyAppName           = "app.kubernetes.io/name"
	labelKeyAppComponent      = "app.kubernetes.io/component"

	// Annotations
	AnnotationBackupTargetRBDImage = "fin.cybozu.io/backup-target-rbd-image"
	annotationDiffFrom             = "fin.cybozu.io/diff-from"
	annotationFinBackupName        = "fin.cybozu.io/finbackup-name"
	annotationFinBackupNamespace   = "fin.cybozu.io/finbackup-namespace"
	annotationRBDPool              = "fin.cybozu.io/rbd-pool"
	AnnotationSkipVerify           = "fin.cybozu.io/skip-verify"
	annotationSkipChecksumVerify   = "fin.cybozu.io/skip-checksum-verify"
	AnnotationFullBackup           = "fin.cybozu.io/full-backup"

	// Job container settings
	managerCommand              = "/manager"
	volumeNameCephConfig        = "ceph-config"
	volumeNameFin               = "fin-volume"
	envActionUID                = "ACTION_UID"
	envTargetSnapshotID         = "TARGET_SNAPSHOT_ID"
	envBackupTargetPVCName      = "BACKUP_TARGET_PVC_NAME"
	envBackupTargetPVCNamespace = "BACKUP_TARGET_PVC_NAMESPACE"
	envBackupTargetPVCUID       = "BACKUP_TARGET_PVC_UID"
	envBackupSnapshotID         = "BACKUP_SNAPSHOT_ID"

	maxOlderFinBackups  = 1
	annotationValueTrue = "true"

	// goneNodeSnapshotRetryPeriod runs from the deletion timestamp, not the first failure.
	goneNodeSnapshotRetryPeriod = time.Hour
)

var (
	errNonRetryableReconcile = errors.New("non retryable reconciliation error; " +
		"reconciliation must not keep going nor be retried")
	errVolumeLockedByAnother = errors.New("the volume is locked by another process")
)

// FinBackupReconciler reconciles a FinBackup object
type FinBackupReconciler struct {
	client.Client
	apiReader               client.Reader
	Scheme                  *runtime.Scheme
	cephClusterNamespace    string
	podImage                string
	maxPartSize             *resource.Quantity
	snapRepo                model.RBDSnapshotRepository
	imageLocker             model.RBDImageLocker
	rawImgExpansionUnitSize uint64
	rawChecksumChunkSize    uint64
	diffChecksumChunkSize   uint64
	maxBackupJobs           uint64
	// jobPodLabels are the labels added to the Pods of the Jobs created by this reconciler.
	jobPodLabels map[string]string
}

func NewFinBackupReconciler(
	client client.Client,
	apiReader client.Reader,
	scheme *runtime.Scheme,
	cephClusterNamespace string,
	podImage string,
	maxPartSize *resource.Quantity,
	snapRepo model.RBDSnapshotRepository,
	imageLocker model.RBDImageLocker,
	rawImgExpansionUnitSize,
	rawChecksumChunkSize,
	diffChecksumChunkSize uint64,
	maxBackupJobs uint64,
	jobPodLabels map[string]string,
) *FinBackupReconciler {
	return &FinBackupReconciler{
		Client:                  client,
		apiReader:               apiReader,
		Scheme:                  scheme,
		cephClusterNamespace:    cephClusterNamespace,
		podImage:                podImage,
		maxPartSize:             maxPartSize,
		snapRepo:                snapRepo,
		imageLocker:             imageLocker,
		rawImgExpansionUnitSize: rawImgExpansionUnitSize,
		rawChecksumChunkSize:    rawChecksumChunkSize,
		diffChecksumChunkSize:   diffChecksumChunkSize,
		maxBackupJobs:           maxBackupJobs,
		jobPodLabels:            jobPodLabels,
	}
}

//+kubebuilder:rbac:groups=fin.cybozu.io,resources=finbackups,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=fin.cybozu.io,resources=finbackups/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=fin.cybozu.io,resources=finbackups/finalizers,verbs=update
//+kubebuilder:rbac:groups=core,resources=persistentvolumeclaims,verbs=get;list;watch
//+kubebuilder:rbac:groups=core,resources=persistentvolumes,verbs=get;list;watch
//+kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch
//+kubebuilder:rbac:groups=core,resources=nodes,verbs=get;list;watch
//+kubebuilder:rbac:groups=core,resources=configmaps,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the FinBackup object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.17.3/pkg/reconcile
func (r *FinBackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	var backup finv1.FinBackup
	err := r.Get(ctx, req.NamespacedName, &backup)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			metrics.DeleteBackupStatusCondition(req.NamespacedName, r.cephClusterNamespace)
			return ctrl.Result{}, nil
		}
		logger.Error(err, "failed to get FinBackup")
		return ctrl.Result{}, err
	}

	pvc, gotFromStatus, err := getBackupTargetPVCFromSpecOrStatus(ctx, r.Client, &backup)
	if err != nil {
		logger.Error(err, "failed to get backup target PVC")
		return ctrl.Result{}, err
	}

	ok, err := checkCephCluster(ctx, r, pvc, r.cephClusterNamespace)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ok {
		logger.Info("FinBackup skipped: Ceph cluster is not managed by this instance",
			"pvc", fmt.Sprintf("%s/%s", pvc.Namespace, pvc.Name),
			"cephClusterNamespace", r.cephClusterNamespace)
		// A PVC recreated under the same name in another cluster moves the FinBackup away.
		metrics.DeleteBackupStatusCondition(req.NamespacedName, r.cephClusterNamespace)
		return ctrl.Result{}, nil
	}

	// Before the early returns below, which include the stops on corruption this metric reports.
	metrics.SetBackupStatusCondition(&backup, r.cephClusterNamespace)

	// After the ownership check: never act on a FinBackup this instance does not manage.
	nodeUID, nodeExists, err := lookupNodeConfirmingAbsence(ctx, r.Client, r.apiReader, backup.Spec.Node)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !nodeExists || !nodeHoldsBackupData(&backup, nodeUID) {
		metrics.SetBackupCreateStatus(&backup, r.cephClusterNamespace, false, isFullBackup(&backup))
		return r.reconcileGoneNode(ctx, &backup, gotFromStatus)
	}

	// export fin_backup_create_status metric according to the FinBackup status
	if status := r.deriveBackupCreateStatus(&backup); status != nil {
		metrics.SetBackupCreateStatus(&backup, r.cephClusterNamespace, *status, isFullBackup(&backup))
	}

	// Before the guards below, which stop for a human: without this record, a node recreated
	// under the same name cannot be told apart from the original.
	if backup.DeletionTimestamp.IsZero() {
		if err := r.ensureNodeUIDRecorded(ctx, &backup, nodeUID); err != nil {
			return ctrl.Result{}, err
		}
	}

	if backup.IsMetadataCorrupted() {
		logger.Info("metadata corruption detected; skip reconciling")
		return ctrl.Result{}, nil
	}

	if backup.IsChecksumMismatched() {
		annotations := backup.GetAnnotations()
		if annotations != nil && annotations[annotationSkipChecksumVerify] != annotationValueTrue {
			logger.Info("checksum mismatch detected")
			return ctrl.Result{}, nil
		}
	}

	if !backup.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, &backup, gotFromStatus)
	}

	if gotFromStatus {
		logger.Info("backup target PVC has already been deleted; skip reconciling")
		return ctrl.Result{}, nil
	}

	if !backup.IsStoredToNode() {
		result, err := r.reconcileBackup(ctx, backup, *pvc)
		if errors.Is(err, errNonRetryableReconcile) {
			return ctrl.Result{}, nil
		}
		// backup is stale here. Patching a condition from it would drop the ones just recorded.
		return result, err
	}

	if backup.IsVerifiedFalse() {
		return ctrl.Result{}, nil
	}
	if !backup.DoesVerifiedExist() {
		return r.reconcileVerification(ctx, &backup, *pvc)
	}

	if backup.IsAutoDeleteCompleted() {
		return ctrl.Result{}, nil
	}
	if err := r.deleteOldFinBackup(ctx, &backup, pvc); err != nil {
		logger.Error(err, "failed to perform automatic deletion of FinBackup")
		return ctrl.Result{}, err
	}
	logger.Info("automatic deletion of old FinBackup completed")
	return ctrl.Result{}, nil
}

func (r *FinBackupReconciler) reconcileGoneNode(
	ctx context.Context,
	backup *finv1.FinBackup,
	pvcDeleted bool,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// Unconditional: a job pinned to a node that is gone can never complete, whatever state
	// this FinBackup is in, so it would otherwise sit there permanently stuck.
	for _, name := range []string{
		backupJobName(backup),
		verificationJobName(backup),
		cleanupJobName(backup),
		deletionJobName(backup),
	} {
		if err := r.deleteJob(ctx, name); err != nil {
			return ctrl.Result{}, err
		}
	}

	if !backup.DeletionTimestamp.IsZero() {
		return r.reconcileDeleteOnGoneNode(ctx, backup, pvcDeleted)
	}

	logger.Info("the backup destination node no longer exists; delete this FinBackup",
		"node", backup.Spec.Node)
	if err := r.Delete(ctx, backup); err != nil && !k8serrors.IsNotFound(err) {
		return ctrl.Result{}, fmt.Errorf("failed to delete FinBackup on a vanished node: %w", err)
	}
	return ctrl.Result{}, nil
}

func (r *FinBackupReconciler) ensureNodeUIDRecorded(ctx context.Context, backup *finv1.FinBackup, nodeUID types.UID) error {
	// Anything non-empty here already matches nodeUID, since nodeHoldsBackupData sends a
	// mismatch to reconcileGoneNode instead; re-patching the same value is pure churn.
	if backup.Status.NodeUID != "" {
		return nil
	}

	// The caller keeps using this object, and a patch bumps the resourceVersion that its
	// later Update depends on.
	base := backup.DeepCopy()
	backup.Status.NodeUID = nodeUID
	if err := r.Status().Patch(ctx, backup, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("failed to record the node UID: %w", err)
	}
	return nil
}

func (r *FinBackupReconciler) deleteJob(ctx context.Context, name string) error {
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: r.cephClusterNamespace,
		},
	}
	if err := r.Delete(ctx, job, &client.DeleteOptions{
		PropagationPolicy: ptr.To(metav1.DeletePropagationBackground),
	}); err != nil && !k8serrors.IsNotFound(err) {
		return fmt.Errorf("failed to delete Job %s: %w", name, err)
	}
	return nil
}

func (r *FinBackupReconciler) setFinBackupChecksumMismatched(ctx context.Context, backup *finv1.FinBackup) (ctrl.Result, error) {
	if _, err := patchFinBackupCondition(ctx, r.Client, backup, metav1.Condition{
		Type:    finv1.BackupConditionChecksumMismatched,
		Status:  metav1.ConditionTrue,
		Reason:  "ChecksumMismatch",
		Message: "Data corruption detected: checksum mismatch",
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to set FinBackup ChecksumMismatched condition: %w", err)
	}
	return ctrl.Result{}, nil
}

func (r *FinBackupReconciler) setFinBackupMetadataCorrupted(ctx context.Context, backup *finv1.FinBackup) (ctrl.Result, error) {
	if _, err := patchFinBackupCondition(ctx, r.Client, backup, metav1.Condition{
		Type:    finv1.BackupConditionMetadataCorrupted,
		Status:  metav1.ConditionTrue,
		Reason:  "MetadataCorrupted",
		Message: "Backup metadata corruption detected",
	}); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to set FinBackup MetadataCorrupted condition: %w", err)
	}
	return ctrl.Result{}, nil
}

func (r *FinBackupReconciler) deriveBackupCreateStatus(backup *finv1.FinBackup) *bool {
	if !backup.DeletionTimestamp.IsZero() || (backup.IsStoredToNode() && r.checkSkipVerificationCondition(backup)) || backup.IsVerifiedTrue() {
		return ptr.To(false)
	} else if !backup.Status.BackupStartTime.IsZero() {
		return ptr.To(true)
	}
	return nil
}

// deleteOldFinBackup removes old FinBackup resources generated by FinBackupConfig.
func (r *FinBackupReconciler) deleteOldFinBackup(
	ctx context.Context,
	backup *finv1.FinBackup,
	pvc *corev1.PersistentVolumeClaim,
) error {
	var finBackupList finv1.FinBackupList
	err := r.List(ctx, &finBackupList, &client.ListOptions{
		Namespace:     backup.Namespace,
		LabelSelector: labels.SelectorFromSet(map[string]string{labelBackupTargetPVCUID: string(pvc.GetUID())})})
	if err != nil {
		return fmt.Errorf("failed to list FinBackups for automatic deletion: %w", err)
	}

	var candidates []finv1.FinBackup
	for _, fb := range finBackupList.Items {
		if fb.Status.SnapID == nil {
			continue
		}
		if *fb.Status.SnapID < *backup.Status.SnapID {
			candidates = append(candidates, fb)
		}
	}
	if len(candidates) > 1 {
		return fmt.Errorf(
			"only one older FinBackup is allowed (snapID < %d); found %d FinBackups",
			*backup.Status.SnapID, len(candidates),
		)
	}
	var msg string
	if len(candidates) == 1 {
		targetFB := &candidates[0]
		fbInfo := fmt.Sprintf("%s node=%s", client.ObjectKeyFromObject(targetFB), targetFB.Spec.Node)
		msg = fmt.Sprintf("Deleted older FinBackup %s", fbInfo)
		if err := r.Delete(ctx, targetFB); err != nil {
			if !k8serrors.IsNotFound(err) {
				return fmt.Errorf("failed to delete FinBackup %s: %w", fbInfo, err)
			}
			msg = fmt.Sprintf("Older FinBackup already deleted %s", fbInfo)
		}
	} else if len(candidates) == 0 {
		msg = "No older FinBackup to delete"
	}

	_, err = patchFinBackupCondition(ctx, r.Client, backup, metav1.Condition{
		Type:    finv1.BackupConditionAutoDeleteCompleted,
		Status:  metav1.ConditionTrue,
		Reason:  "AutoDeletionComplete",
		Message: msg,
	})
	if err != nil {
		return fmt.Errorf("failed to set auto deletion condition: %w", err)
	}
	return nil
}

func (r *FinBackupReconciler) canNewBackupJobBeCreated(ctx context.Context) (bool, error) {
	if r.maxBackupJobs == 0 {
		return true, nil
	}

	var jobList batchv1.JobList
	if err := r.List(ctx, &jobList, &client.ListOptions{
		Namespace: r.cephClusterNamespace,
		LabelSelector: labels.SelectorFromSet(map[string]string{
			labelKeyAppName:      labelAppNameValue,
			labelKeyAppComponent: labelComponentBackupJob,
		}),
	}); err != nil {
		return false, fmt.Errorf("failed to list backup jobs: %w", err)
	}

	var count uint64
	for i := range jobList.Items {
		done, err := jobCompleted(&jobList.Items[i])
		if err != nil {
			return false, fmt.Errorf("failed to check if backup job %s is completed: %w", jobList.Items[i].Name, err)
		}
		if !done {
			count++
		}
	}

	return count < r.maxBackupJobs, nil
}

func (r *FinBackupReconciler) reconcileBackup(
	ctx context.Context,
	backup finv1.FinBackup,
	pvc corev1.PersistentVolumeClaim,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	finalizersUpdated := controllerutil.AddFinalizer(&backup, FinBackupFinalizerName)
	if finalizersUpdated {
		err := r.Update(ctx, &backup)
		if err != nil {
			logger.Error(err, "failed to add finalizer")
			return ctrl.Result{}, err
		}
	}

	ret, err := r.createSnapshot(ctx, &backup)
	if err != nil {
		logger.Error(err, "failed to create snapshot")
		return ctrl.Result{}, err
	}
	if !ret.IsZero() {
		return ret, nil
	}

	err = checkPVCUIDConsistency(&backup, &pvc)
	if err != nil {
		logger.Error(err, "backup target PVC UID is inconsistent")
		return ctrl.Result{}, err
	}

	var finBackupList finv1.FinBackupList
	err = r.List(ctx, &finBackupList, &client.ListOptions{
		Namespace:     backup.GetNamespace(),
		LabelSelector: labels.SelectorFromSet(map[string]string{labelBackupTargetPVCUID: string(pvc.GetUID())}),
	})
	if err != nil {
		logger.Error(err, "failed to list FinBackups for the PVC")
		return ctrl.Result{}, err
	}
	otherFinBackups := slices.DeleteFunc(finBackupList.Items, func(fb finv1.FinBackup) bool {
		return fb.GetUID() == backup.GetUID()
	})

	if err := snapIDPreconditionSatisfied(&backup, otherFinBackups); err != nil {
		logger.Info("wait for other FinBackups to become ready or be deleted", "reason", err.Error())
		// FIXME: The following "requeue after" is temporary code.
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	diffFromStr, updated := findDiffSourceSnapID(&backup, otherFinBackups)
	if updated {
		annotations := backup.GetAnnotations()
		if annotations == nil {
			return ctrl.Result{}, errors.New("annotations must not be empty here")
		}
		annotations[annotationDiffFrom] = diffFromStr
		backup.SetAnnotations(annotations)
		err = r.Update(ctx, &backup)
		if err != nil {
			logger.Error(err, "failed to update FinBackup with diffFrom annotation")
			return ctrl.Result{}, err
		}
	}

	if backup.Status.BackupStartTime.IsZero() {
		ok, err := r.canNewBackupJobBeCreated(ctx)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to check backup job limit: %w", err)
		}
		if !ok {
			logger.Info("max-backup-jobs limit reached, waiting for other backup jobs to complete")
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}

		base := backup.DeepCopy()
		backup.Status.BackupStartTime = metav1.Now()
		if err := r.Status().Patch(ctx, &backup, client.MergeFrom(base)); err != nil {
			logger.Error(err, "failed to update FinBackup status")
			return ctrl.Result{}, err
		}
	}

	err = r.createOrUpdateBackupJob(ctx, &backup, diffFromStr, string(pvc.GetUID()), r.maxPartSize)
	if err != nil {
		logger.Error(err, "failed to create or update backup job")
		return ctrl.Result{}, err
	}

	jobStatus, err := CheckJobStatus(ctx, r.Client, backupJobName(&backup), r.cephClusterNamespace)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to check backup job status: %w", err)
	}
	switch jobStatus.Status {
	case JobStatusComplete:
		// do nothing
	case JobStatusInProgress:
		return ctrl.Result{}, errNonRetryableReconcile
	case JobStatusFailedWithExitCode2:
		return r.setFinBackupChecksumMismatched(ctx, &backup)
	case JobStatusFailedWithExitCode4:
		return r.setFinBackupMetadataCorrupted(ctx, &backup)
	default:
		return ctrl.Result{}, fmt.Errorf("unknown backup job status: %d", jobStatus.Status)
	}

	updatedBackup := backup.DeepCopy()
	meta.SetStatusCondition(&updatedBackup.Status.Conditions, metav1.Condition{
		Type:    finv1.BackupConditionStoredToNode,
		Status:  metav1.ConditionTrue,
		Reason:  "BackupCompleted",
		Message: "Backup completed successfully",
	})
	err = r.Status().Patch(ctx, updatedBackup, client.MergeFrom(&backup))
	if err != nil {
		logger.Error(err, "failed to update FinBackup status")
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

func (r *FinBackupReconciler) createSnapshot(ctx context.Context, backup *finv1.FinBackup) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	if backup.Status.SnapID != nil {
		return ctrl.Result{}, nil
	}

	var pvc corev1.PersistentVolumeClaim
	err := r.Get(ctx, client.ObjectKey{Namespace: backup.Spec.PVCNamespace, Name: backup.Spec.PVC}, &pvc)
	if err != nil {
		logger.Error(err, "failed to get backup target PVC")
		return ctrl.Result{}, err
	}

	labels := backup.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels[labelBackupTargetPVCUID] = string(pvc.GetUID())
	backup.SetLabels(labels)

	rbdPool, rbdImage, err := r.getRBDPoolAndImageFromPVC(ctx, &pvc)
	if err != nil {
		logger.Error(err, "failed to get pool/image from PVC")
		return ctrl.Result{}, err
	}

	annotations := backup.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[AnnotationBackupTargetRBDImage] = rbdImage
	annotations[annotationRBDPool] = rbdPool
	backup.SetAnnotations(annotations)

	err = r.Update(ctx, backup)
	if err != nil {
		logger.Error(err, "failed to add labels and annotations")
		return ctrl.Result{}, err
	}

	snap, err := r.createSnapshotIfNeeded(rbdPool, rbdImage, snapshotName(backup), lockID(backup))
	if err != nil {
		if errors.Is(err, errVolumeLockedByAnother) {
			logger.Info("the volume is locked by another process", "uid", string(backup.GetUID()))
			// FIXME: The following "requeue after" is temporary code.
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		logger.Error(err, "failed to create or get snapshot")
		return ctrl.Result{}, err
	}

	pvcManifest, err := json.Marshal(pvc)
	if err != nil {
		logger.Error(err, "failed to marshal PVC manifest")
		return ctrl.Result{}, err
	}
	updatedBackup := backup.DeepCopy()
	updatedBackup.Status.CreatedAt = metav1.NewTime(snap.Timestamp.Time)
	updatedBackup.Status.SnapID = &snap.ID
	updatedBackup.Status.SnapSize = ptr.To(int64(snap.Size))
	updatedBackup.Status.PVCManifest = string(pvcManifest)
	err = r.Status().Patch(ctx, updatedBackup, client.MergeFrom(backup))
	if err != nil {
		logger.Error(err, "failed to update FinBackup status")
		return ctrl.Result{}, err
	}
	// FIXME: The following "requeue after" is temporary code.
	return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
}

// reconcileDeleteOnGoneNode finishes a deletion the normal path cannot, since that one
// awaits jobs nothing can schedule. The caller removed them; this reclaims the rest.
func (r *FinBackupReconciler) reconcileDeleteOnGoneNode(
	ctx context.Context,
	backup *finv1.FinBackup,
	pvcDeleted bool,
) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(backup, FinBackupFinalizerName) {
		return ctrl.Result{}, nil
	}

	logger := log.FromContext(ctx)

	// ceph-csi has trashed the RBD image by now and rbd cannot open it by name, so trying
	// would wedge the deletion. The snapshot left behind blocks the trash purge, and
	// reaching it there needs the image id.
	if !pvcDeleted {
		if err := r.removeSnapshot(ctx, backup); err != nil {
			// Ceph is usually only briefly unreachable, so removal is retried until the
			// deadline. Past it the FinBackup is finalized regardless: holding it in
			// Terminating blocks every later backup of the same PVC.
			if time.Since(backup.DeletionTimestamp.Time) < goneNodeSnapshotRetryPeriod {
				return ctrl.Result{}, fmt.Errorf("failed to remove the RBD snapshot: %w", err)
			}
			logger.Error(err, "RBD snapshot left behind in Ceph: gave up after the retry period",
				"node", backup.Spec.Node, "retryPeriod", goneNodeSnapshotRetryPeriod)
		}
	}

	if err := r.deleteChecksumVerifyConfigMap(ctx, backup); err != nil {
		return ctrl.Result{}, err
	}

	// The poll loop the normal path needs guards against a stale cache creating another
	// cleanup job, and this path creates none.
	controllerutil.RemoveFinalizer(backup, FinBackupFinalizerName)
	if err := r.Update(ctx, backup); err != nil && !k8serrors.IsNotFound(err) {
		logger.Error(err, "failed to remove finalizer")
		return ctrl.Result{}, err
	}

	logger.Info("cleaned up FinBackup whose node no longer exists", "node", backup.Spec.Node)
	return ctrl.Result{}, nil
}

//nolint:gocyclo
func (r *FinBackupReconciler) reconcileDelete(
	ctx context.Context,
	backup *finv1.FinBackup,
	pvcDeleted bool,
) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(backup, FinBackupFinalizerName) {
		return ctrl.Result{}, nil
	}

	logger := log.FromContext(ctx)

	// Delete the backup job if it exists
	backupJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      backupJobName(backup),
			Namespace: r.cephClusterNamespace,
		},
	}
	propagationPolicy := metav1.DeletePropagationBackground
	err := r.Delete(ctx, backupJob,
		&client.DeleteOptions{
			PropagationPolicy: &propagationPolicy,
		})
	if err != nil {
		if !k8serrors.IsNotFound(err) {
			logger.Error(err, "failed to delete backup job")
			return ctrl.Result{}, err
		}
	} else {
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	// delete the verification job if it exists
	if err := r.deleteVerificationJob(ctx, backup); err != nil {
		return ctrl.Result{}, err
	}

	// If backup job does not exist, proceed to next step
	if backup.Status.SnapID != nil {
		err = r.createOrUpdateCleanupJob(ctx, backup)
		if err != nil {
			logger.Error(err, "failed to create or update cleanup job")
			return ctrl.Result{}, err
		}

		var cleanupJob batchv1.Job
		err = r.Get(ctx, client.ObjectKey{Namespace: r.cephClusterNamespace, Name: cleanupJobName(backup)}, &cleanupJob)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to get cleanup job: %w", err)
		}
		jobStatus, err := CheckJobStatus(ctx, r.Client, cleanupJobName(backup), r.cephClusterNamespace)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to check cleanup job status: %w", err)
		}
		switch jobStatus.Status {
		case JobStatusComplete:
			// do nothing
		case JobStatusInProgress:
			return ctrl.Result{}, nil
		case JobStatusFailedWithExitCode4:
			return r.setFinBackupMetadataCorrupted(ctx, backup)
		default:
			return ctrl.Result{}, fmt.Errorf("unknown cleanup job status: %d", jobStatus.Status)
		}
		err = r.createOrUpdateDeletionJob(ctx, backup)
		if err != nil {
			logger.Error(err, "failed to create or update deletion job")
			return ctrl.Result{}, err
		}

		var deletionJob batchv1.Job
		err = r.Get(ctx, client.ObjectKey{Namespace: r.cephClusterNamespace, Name: deletionJobName(backup)}, &deletionJob)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to get deletion job: %w", err)
		}

		jobStatus, err = CheckJobStatus(ctx, r.Client, deletionJobName(backup), r.cephClusterNamespace)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to check deletion job status: %w", err)
		}
		switch jobStatus.Status {
		case JobStatusComplete:
			// do nothing
		case JobStatusInProgress:
			return ctrl.Result{}, nil
		case JobStatusFailedWithExitCode2:
			return r.setFinBackupChecksumMismatched(ctx, backup)
		case JobStatusFailedWithExitCode4:
			return r.setFinBackupMetadataCorrupted(ctx, backup)
		default:
			return ctrl.Result{}, fmt.Errorf("unknown deletion job status: %d", jobStatus.Status)
		}

		propagationPolicy := metav1.DeletePropagationBackground
		err = r.Delete(ctx, &deletionJob,
			&client.DeleteOptions{
				PropagationPolicy: &propagationPolicy,
			})
		if err != nil && !k8serrors.IsNotFound(err) {
			logger.Error(err, "failed to delete deletion job")
			return ctrl.Result{}, err
		}
		err = r.Delete(ctx, &cleanupJob,
			&client.DeleteOptions{
				PropagationPolicy: &propagationPolicy,
			})
		if err != nil && !k8serrors.IsNotFound(err) {
			logger.Error(err, "failed to delete cleanup job")
			return ctrl.Result{}, err
		}
	}
	if !pvcDeleted {
		if err := r.removeSnapshot(ctx, backup); err != nil {
			return ctrl.Result{}, err
		}
	}

	if err := r.deleteChecksumVerifyConfigMap(ctx, backup); err != nil {
		return ctrl.Result{}, err
	}

	controllerutil.RemoveFinalizer(backup, FinBackupFinalizerName)
	if err = r.Update(ctx, backup); err != nil {
		logger.Error(err, "failed to remove finalizer")
		return ctrl.Result{}, err
	}

	/*
		The following Get loop is to make the deletion
		of the resource or the non-existence of the finalizer
		visible to the final reconciliation kicked by updating
		finalizers. Without this change, an extra cleanup job is
		created and this resource won't be deleted forever.

		Here is the mechanism:

		1. reconciler: Remove finalizer.
		2. k8s: Kick the reconciler because `finalizers` was updated.
		3. reconciler: Can't detect the removal of finalizer
		   because the resource in the client cache is old
		   and still have finalizer.
		4. reconciler: Create another cleanup job(!)
		5. reconciler: Fail to get cleanup job just after job creation.
		   Then reconciler fails with error.
		6. FinBackup is removed completely. The extra cleanup
		   job will exist forever.
	*/
	err = wait.PollUntilContextTimeout(ctx, 1*time.Second, 5*time.Second, false,
		wait.ConditionWithContextFunc(func(ctx context.Context) (bool, error) {
			err := r.Get(ctx, client.ObjectKey{Namespace: backup.Namespace, Name: backup.Name}, backup)
			if err != nil {
				if k8serrors.IsNotFound(err) {
					return true, nil
				}
				logger.Error(err, "failed to get FinBackup after removing finalizer")
				return false, err
			}
			if !controllerutil.ContainsFinalizer(backup, FinBackupFinalizerName) {
				return true, nil
			}
			return false, nil
		}))
	if err != nil {
		logger.Error(err, "failed to confirm FinBackup deletion or finalizer removal")
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *FinBackupReconciler) createSnapshotIfNeeded(rbdPool, rbdImage, snapName, lockID string) (*model.RBDSnapshot, error) {
	snap, err := findSnapshot(r.snapRepo, rbdPool, rbdImage, snapName)
	if err != nil {
		if !errors.Is(err, model.ErrNotFound) {
			return nil, fmt.Errorf("failed to get snapshot: %w", err)
		}

		lockSuccess, err := r.lockVolume(rbdPool, rbdImage, lockID)
		if err != nil {
			return nil, fmt.Errorf("failed to lock image: %w", err)
		}
		if !lockSuccess {
			return nil, errVolumeLockedByAnother
		}
		err = r.snapRepo.CreateSnapshot(rbdPool, rbdImage, snapName)
		if err != nil {
			return nil, fmt.Errorf("failed to create snapshot: %w", err)
		}
		snap, err = findSnapshot(r.snapRepo, rbdPool, rbdImage, snapName)
		if err != nil {
			return nil, fmt.Errorf("failed to get snapshot after creation: %w", err)
		}
	}
	if err := r.unlockVolume(rbdPool, rbdImage, lockID); err != nil {
		return nil, fmt.Errorf("failed to unlock image: %w", err)
	}

	return snap, nil
}

// removeSnapshot removes the RBD snapshot for the given FinBackup.
func (r *FinBackupReconciler) removeSnapshot(ctx context.Context, backup *finv1.FinBackup) error {
	logger := log.FromContext(ctx)
	rbdPool, rbdImage, err := r.getRBDPoolAndImage(ctx, backup)
	if err != nil {
		logger.Error(err, "failed to get RBD pool/image from FinBackup")
		return nil
	}

	snapName := snapshotName(backup)
	if _, err = findSnapshot(r.snapRepo, rbdPool, rbdImage, snapName); err != nil {
		if errors.Is(err, model.ErrNotFound) {
			logger.Info("RBD snapshot not found", "pool", rbdPool, "image", rbdImage, "snapName", snapName)
			return nil
		}
		return err
	}
	err = r.snapRepo.RemoveSnapshot(rbdPool, rbdImage, snapName)
	if err != nil {
		return fmt.Errorf("failed to remove snapshot: %w", err)
	}
	return nil
}

// lockVolume adds a lock to the specified RBD volume if the lock is not already held.
// It returns true if the lock is held by this caller, false if another lock is held or an error occurs.
func (r *FinBackupReconciler) lockVolume(
	poolName, imageName, lockID string,
) (bool, error) {
	// Add a lock.
	if errAdd := r.imageLocker.LockAdd(poolName, imageName, lockID); errAdd != nil {
		locks, errLs := r.imageLocker.LockLs(poolName, imageName)
		if errLs != nil {
			return false, fmt.Errorf("failed to add a lock and list locks on volume %s/%s: %w", poolName, imageName, errors.Join(errAdd, errLs))
		}

		switch len(locks) {
		case 0:
			// It may have been unlocked after the lock failed, but since other causes are also possible, an error is returned.
			return false, fmt.Errorf("failed to add a lock to the volume %s/%s: %w", poolName, imageName, errAdd)

		case 1:
			if locks[0].LockID == lockID {
				// Already locked by this FB.
				return true, nil
			}
			// Locked by another process.
			return false, nil

		default:
			// Multiple locks found; unexpected state.
			return false, fmt.Errorf("multiple locks found on volume %s/%s after failed lock attempt(%v)", poolName, imageName, locks)
		}
	}

	// Locked
	return true, nil
}

// unlockVolume removes the specified lock from the RBD volume if the lock is held.
// No action is taken if the lock is not found.
func (r *FinBackupReconciler) unlockVolume(
	poolName, imageName, lockID string,
) error {
	// List up locks to check if the lock is held.
	locks, err := r.imageLocker.LockLs(poolName, imageName)
	if err != nil {
		return fmt.Errorf("failed to list locks of the volume %s/%s: %w", poolName, imageName, err)
	}

	if len(locks) >= 2 {
		return fmt.Errorf("multiple locks found on volume %s/%s when unlocking (%v)", poolName, imageName, locks)
	}

	for _, lock := range locks {
		if lock.LockID == lockID {
			// Unlock
			if err := r.imageLocker.LockRm(poolName, imageName, lock); err != nil {
				return fmt.Errorf("failed to remove the lock from the volume %s/%s: %w", poolName, imageName, err)
			}
			return nil
		}
	}

	// Already unlocked.
	return nil
}

func (r *FinBackupReconciler) getRBDPoolAndImageFromPVC(
	ctx context.Context,
	pvc *corev1.PersistentVolumeClaim,
) (string, string, error) {
	if pvc == nil {
		return "", "", errors.New("pvc is nil")
	}
	var pv corev1.PersistentVolume
	if err := r.Get(ctx, client.ObjectKey{Name: pvc.Spec.VolumeName}, &pv); err != nil {
		return "", "", err
	}
	if pv.Spec.CSI == nil || pv.Spec.CSI.VolumeAttributes == nil {
		return "", "", errors.New("PV.Spec.CSI attributes missing")
	}
	pool := pv.Spec.CSI.VolumeAttributes["pool"]
	image := pv.Spec.CSI.VolumeAttributes["imageName"]
	if pool == "" || image == "" {
		return "", "", fmt.Errorf("pool %q or imageName %q is empty", pool, image)
	}
	return pool, image, nil
}

func (r *FinBackupReconciler) getRBDPoolAndImage(ctx context.Context, backup *finv1.FinBackup) (string, string, error) {
	rbdPool := backup.GetAnnotations()[annotationRBDPool]
	rbdImage := backup.GetAnnotations()[AnnotationBackupTargetRBDImage]
	if rbdPool != "" && rbdImage != "" {
		return rbdPool, rbdImage, nil
	}

	var pvc corev1.PersistentVolumeClaim
	if err := r.Get(ctx, client.ObjectKey{Namespace: backup.Spec.PVCNamespace, Name: backup.Spec.PVC}, &pvc); err != nil {
		return "", "", err
	}
	return r.getRBDPoolAndImageFromPVC(ctx, &pvc)
}

func checkPVCUIDConsistency(backup *finv1.FinBackup, pvc *corev1.PersistentVolumeClaim) error {
	if pvc.GetUID() != types.UID(backup.GetLabels()[labelBackupTargetPVCUID]) {
		return fmt.Errorf("backup target PVC UID does not match (inLabel=%s, actual=%s)",
			backup.GetLabels()[labelBackupTargetPVCUID], pvc.GetUID())
	}
	pvcFromManifest := &corev1.PersistentVolumeClaim{}
	err := json.Unmarshal([]byte(backup.Status.PVCManifest), pvcFromManifest)
	if err != nil {
		return fmt.Errorf("failed to unmarshal PVC manifest: %w", err)
	}
	if pvc.GetUID() != pvcFromManifest.GetUID() {
		return fmt.Errorf("backup target PVC UID does not match (inStatus=%s, actual=%s)",
			pvcFromManifest.GetUID(), pvc.GetUID())
	}
	return nil
}

func snapIDPreconditionSatisfied(backup *finv1.FinBackup, otherFinBackups []finv1.FinBackup) error {
	smallerIDs := 0
	targetSnapID := *backup.Status.SnapID
	for _, fb := range otherFinBackups {
		if fb.Status.SnapID == nil {
			return fmt.Errorf("found another FinBackup with nil SnapID: %s", fb.Name)
		}

		snapID := *fb.Status.SnapID
		if snapID > targetSnapID {
			continue
		}
		if (!fb.IsStoredToNode() || !fb.IsVerifiedTrue()) && fb.DeletionTimestamp.IsZero() {
			return fmt.Errorf("found FinBackup not yet stored to node or verified: %s/%d", fb.Name, snapID)
		}
		smallerIDs++
		if smallerIDs > maxOlderFinBackups {
			return fmt.Errorf("found too many older finbackups: %d (max: %d)", smallerIDs, maxOlderFinBackups)
		}
	}
	return nil
}

func findDiffSourceSnapID(backup *finv1.FinBackup, otherFinBackups []finv1.FinBackup) (string, bool) {
	diffFromStr := backup.GetAnnotations()[annotationDiffFrom]
	if diffFromStr != "" {
		return diffFromStr, false
	}

	var diffFrom *int
	for _, fb := range otherFinBackups {
		if *fb.Status.SnapID < *backup.Status.SnapID &&
			fb.DeletionTimestamp.IsZero() &&
			fb.Spec.Node == backup.Spec.Node {
			if diffFrom == nil || *diffFrom < *fb.Status.SnapID {
				diffFrom = fb.Status.SnapID
			}
		}
	}
	updated := false
	if diffFrom != nil {
		diffFromStr = strconv.Itoa(*diffFrom)
		updated = true
	}
	return diffFromStr, updated
}

func snapshotName(backup *finv1.FinBackup) string {
	return fmt.Sprintf("fin-backup-%s", backup.GetUID())
}

func backupJobName(backup *finv1.FinBackup) string {
	return "fin-backup-" + string(backup.GetUID())
}

func verificationJobName(backup *finv1.FinBackup) string {
	return "fin-verify-" + string(backup.GetUID())
}

func deletionJobName(backup *finv1.FinBackup) string {
	return "fin-deletion-" + string(backup.GetUID())
}

func cleanupJobName(backup *finv1.FinBackup) string {
	return "fin-cleanup-" + string(backup.GetUID())
}

func checksumVerifyConfigMapName(backup *finv1.FinBackup) string {
	return "fin-checksum-verify-" + string(backup.GetUID())
}

func lockID(backup *finv1.FinBackup) string {
	return string(backup.GetUID())
}

func (r *FinBackupReconciler) createOrUpdateChecksumVerifyConfigMap(
	ctx context.Context,
	backup *finv1.FinBackup,
) error {
	cm := corev1.ConfigMap{}
	cm.SetName(checksumVerifyConfigMapName(backup))
	cm.SetNamespace(r.cephClusterNamespace)

	_, err := ctrl.CreateOrUpdate(ctx, r.Client, &cm, func() error {
		labels := cm.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[labelKeyAppName] = labelAppNameValue
		labels[labelKeyAppComponent] = labelComponentBackupJob
		cm.SetLabels(labels)

		annotations := cm.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[annotationFinBackupName] = backup.GetName()
		annotations[annotationFinBackupNamespace] = backup.GetNamespace()
		cm.SetAnnotations(annotations)

		if cm.Data == nil {
			cm.Data = map[string]string{}
		}
		cm.Data[EnvEnableChecksumVerify] = strconv.FormatBool(
			backup.GetAnnotations()[annotationSkipChecksumVerify] != annotationValueTrue,
		)
		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to create or update checksum verify ConfigMap: %w", err)
	}
	return nil
}

func (r *FinBackupReconciler) deleteChecksumVerifyConfigMap(ctx context.Context, backup *finv1.FinBackup) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      checksumVerifyConfigMapName(backup),
			Namespace: r.cephClusterNamespace,
		},
	}
	if err := r.Delete(ctx, cm); err != nil && !k8serrors.IsNotFound(err) {
		return fmt.Errorf("failed to delete checksum verify ConfigMap: %w", err)
	}
	return nil
}

func (r *FinBackupReconciler) createOrUpdateBackupJob(
	ctx context.Context, backup *finv1.FinBackup, diffFrom string,
	backupTargetPVCUID string, maxPartSize *resource.Quantity,
) error {
	if err := r.createOrUpdateChecksumVerifyConfigMap(ctx, backup); err != nil {
		return err
	}

	var job batchv1.Job
	job.SetName(backupJobName(backup))
	job.SetNamespace(r.cephClusterNamespace)
	_, err := ctrl.CreateOrUpdate(ctx, r.Client, &job, func() error {
		labels := job.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[labelKeyAppName] = labelAppNameValue
		labels[labelKeyAppComponent] = labelComponentBackupJob
		job.SetLabels(labels)

		annotations := job.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[annotationFinBackupName] = backup.GetName()
		annotations[annotationFinBackupNamespace] = backup.GetNamespace()
		job.SetAnnotations(annotations)

		// Up to this point, we modify the mutable fields. From here on, we
		// modify the immutable fields, which cannot be changed after creation.
		if !job.CreationTimestamp.IsZero() {
			return nil
		}
		setJobPodLabels(&job, r.jobPodLabels)

		job.Spec.BackoffLimit = ptr.To(int32(maxJobBackoffLimit))

		job.Spec.Template.Spec.NodeName = backup.Spec.Node

		job.Spec.Template.Spec.SecurityContext = &corev1.PodSecurityContext{
			FSGroup:      ptr.To(int64(10000)),
			RunAsGroup:   ptr.To(int64(10000)),
			RunAsNonRoot: ptr.To(true),
			RunAsUser:    ptr.To(int64(10000)),
		}

		job.Spec.Template.Spec.ServiceAccountName = "fin-backup-job"

		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever

		job.Spec.PodFailurePolicy = &batchv1.PodFailurePolicy{
			Rules: []batchv1.PodFailurePolicyRule{
				{
					Action: batchv1.PodFailurePolicyActionFailJob,
					OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
						ContainerName: ptr.To("backup"),
						Operator:      batchv1.PodFailurePolicyOnExitCodesOpIn,
						Values:        []int32{2, 4},
					},
				},
			},
		}

		// Prepare Ceph config/keyring before running backup.
		job.Spec.Template.Spec.InitContainers = []corev1.Container{
			{
				Name:    "toolbox",
				Command: []string{"/bin/bash", "-c", embeddedToolboxScript},
				Env: []corev1.EnvVar{
					{
						Name: "ROOK_CEPH_USERNAME",
						ValueFrom: &corev1.EnvVarSource{
							SecretKeyRef: &corev1.SecretKeySelector{
								Key: "ceph-username",
								LocalObjectReference: corev1.LocalObjectReference{
									Name: "rook-ceph-mon",
								},
							},
						},
					},
				},
				Image:           r.podImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
				SecurityContext: &corev1.SecurityContext{
					RunAsGroup:   ptr.To(int64(2016)),
					RunAsNonRoot: ptr.To(true),
					RunAsUser:    ptr.To(int64(2016)),
				},
				VolumeMounts: []corev1.VolumeMount{
					{
						MountPath: "/var/lib/rook-ceph-mon",
						Name:      "ceph-admin-secret",
						ReadOnly:  true,
					},
					{
						MountPath: "/etc/ceph",
						Name:      volumeNameCephConfig,
					},
					{
						MountPath: "/etc/rook",
						Name:      "mon-endpoint-volume",
					},
				},
			},
		}

		job.Spec.Template.Spec.Containers = []corev1.Container{
			{
				Name:    "backup",
				Command: []string{managerCommand},
				Args:    []string{"backup"},
				Env: []corev1.EnvVar{
					{
						Name:  envActionUID,
						Value: string(backup.GetUID()),
					},
					{
						Name:  "RBD_POOL",
						Value: backup.GetAnnotations()[annotationRBDPool],
					},
					{
						Name:  "RBD_IMAGE_NAME",
						Value: backup.GetAnnotations()[AnnotationBackupTargetRBDImage],
					},
					{
						Name:  envBackupSnapshotID,
						Value: strconv.Itoa(*backup.Status.SnapID),
					},
					{
						Name:  "SOURCE_CANDIDATE_SNAPSHOT_ID",
						Value: diffFrom,
					},
					{
						Name:  envBackupTargetPVCName,
						Value: backup.Spec.PVC,
					},
					{
						Name:  envBackupTargetPVCNamespace,
						Value: backup.Spec.PVCNamespace,
					},
					{
						Name:  envBackupTargetPVCUID,
						Value: backupTargetPVCUID,
					},
					{
						Name:  "MAX_PART_SIZE",
						Value: strconv.FormatInt(maxPartSize.Value(), 10),
					},
					{
						Name:  EnvRawImgExpansionUnitSize,
						Value: strconv.FormatUint(r.rawImgExpansionUnitSize, 10),
					},
					{
						Name:  EnvRawChecksumChunkSize,
						Value: strconv.FormatUint(r.rawChecksumChunkSize, 10),
					},
					{
						Name:  EnvDiffChecksumChunkSize,
						Value: strconv.FormatUint(r.diffChecksumChunkSize, 10),
					},
					{
						Name: EnvEnableChecksumVerify,
						ValueFrom: &corev1.EnvVarSource{
							ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{
									Name: checksumVerifyConfigMapName(backup),
								},
								Key: EnvEnableChecksumVerify,
							},
						},
					},
				},
				Image:           r.podImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
				VolumeMounts: []corev1.VolumeMount{
					{
						MountPath: "/etc/ceph",
						Name:      volumeNameCephConfig,
					},
					{
						MountPath: nlv.VolumePath,
						Name:      volumeNameFin,
					},
				},
			},
		}

		job.Spec.Template.Spec.Volumes = []corev1.Volume{
			{
				Name: "ceph-admin-secret",
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{
						SecretName: "rook-ceph-mon",
						Optional:   ptr.To(false),
						Items: []corev1.KeyToPath{{
							Key:  "ceph-secret",
							Path: "secret.keyring",
						}},
					},
				},
			},
			{
				Name: volumeNameCephConfig,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			},
			{
				Name: volumeNameFin,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: finVolumePVCName(backup),
					},
				},
			},
			{
				Name: "mon-endpoint-volume",
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						Items: []corev1.KeyToPath{
							{
								Key:  "data",
								Path: "mon-endpoints",
							},
						},
						LocalObjectReference: corev1.LocalObjectReference{
							Name: "rook-ceph-mon-endpoints",
						},
					},
				},
			},
		}

		return nil
	})
	return err
}

//nolint:dupl
func (r *FinBackupReconciler) createOrUpdateDeletionJob(ctx context.Context, backup *finv1.FinBackup) error {
	if err := r.createOrUpdateChecksumVerifyConfigMap(ctx, backup); err != nil {
		return err
	}

	var job batchv1.Job
	job.SetName(deletionJobName(backup))
	job.SetNamespace(r.cephClusterNamespace)
	_, err := ctrl.CreateOrUpdate(ctx, r.Client, &job, func() error {
		labels := job.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[labelKeyAppName] = labelAppNameValue
		labels[labelKeyAppComponent] = labelComponentDeletionJob
		job.SetLabels(labels)

		annotations := job.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[annotationFinBackupName] = backup.GetName()
		annotations[annotationFinBackupNamespace] = backup.GetNamespace()
		job.SetAnnotations(annotations)

		// Up to this point, we modify the mutable fields. From here on, we
		// modify the immutable fields, which cannot be changed after creation.
		if !job.CreationTimestamp.IsZero() {
			return nil
		}
		setJobPodLabels(&job, r.jobPodLabels)

		job.Spec.BackoffLimit = ptr.To(int32(maxJobBackoffLimit))

		job.Spec.Template.Spec.NodeName = backup.Spec.Node

		job.Spec.Template.Spec.SecurityContext = &corev1.PodSecurityContext{
			FSGroup:      ptr.To(int64(10000)),
			RunAsGroup:   ptr.To(int64(10000)),
			RunAsNonRoot: ptr.To(true),
			RunAsUser:    ptr.To(int64(10000)),
		}

		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever

		job.Spec.PodFailurePolicy = &batchv1.PodFailurePolicy{
			Rules: []batchv1.PodFailurePolicyRule{
				{
					Action: batchv1.PodFailurePolicyActionFailJob,
					OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
						ContainerName: ptr.To("deletion"),
						Operator:      batchv1.PodFailurePolicyOnExitCodesOpIn,
						Values:        []int32{2, 4},
					},
				},
			},
		}

		job.Spec.Template.Spec.Containers = []corev1.Container{
			{
				Name:    "deletion",
				Command: []string{managerCommand},
				Args:    []string{"deletion"},
				Env: []corev1.EnvVar{
					{
						Name:  envActionUID,
						Value: string(backup.GetUID()),
					},
					{
						Name:  envTargetSnapshotID,
						Value: strconv.Itoa(*backup.Status.SnapID),
					},
					{
						Name:  envBackupTargetPVCName,
						Value: backup.Spec.PVC,
					},
					{
						Name:  envBackupTargetPVCNamespace,
						Value: backup.Spec.PVCNamespace,
					},
					{
						Name:  envBackupTargetPVCUID,
						Value: backup.GetLabels()[labelBackupTargetPVCUID],
					},
					{
						Name:  EnvRawImgExpansionUnitSize,
						Value: strconv.FormatUint(r.rawImgExpansionUnitSize, 10),
					},
					{
						Name: EnvEnableChecksumVerify,
						ValueFrom: &corev1.EnvVarSource{
							ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{
									Name: checksumVerifyConfigMapName(backup),
								},
								Key: EnvEnableChecksumVerify,
							},
						},
					},
				},
				Image:           r.podImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
				VolumeMounts: []corev1.VolumeMount{
					{
						MountPath: nlv.VolumePath,
						Name:      volumeNameFin,
					},
				},
			},
		}

		job.Spec.Template.Spec.Volumes = []corev1.Volume{
			{
				Name: volumeNameFin,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: finVolumePVCName(backup),
					},
				},
			},
		}

		return nil
	})
	return err
}

//nolint:dupl
func (r *FinBackupReconciler) createOrUpdateCleanupJob(ctx context.Context, backup *finv1.FinBackup) error {
	var job batchv1.Job
	job.SetName(cleanupJobName(backup))
	job.SetNamespace(r.cephClusterNamespace)
	_, err := ctrl.CreateOrUpdate(ctx, r.Client, &job, func() error {
		labels := job.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[labelKeyAppName] = labelAppNameValue
		labels[labelKeyAppComponent] = labelComponentCleanupJob
		job.SetLabels(labels)

		annotations := job.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[annotationFinBackupName] = backup.GetName()
		annotations[annotationFinBackupNamespace] = backup.GetNamespace()
		job.SetAnnotations(annotations)

		// Up to this point, we modify the mutable fields. From here on, we
		// modify the immutable fields, which cannot be changed after creation.
		if !job.CreationTimestamp.IsZero() {
			return nil
		}
		setJobPodLabels(&job, r.jobPodLabels)

		job.Spec.BackoffLimit = ptr.To(int32(maxJobBackoffLimit))

		job.Spec.Template.Spec.NodeName = backup.Spec.Node

		job.Spec.Template.Spec.SecurityContext = &corev1.PodSecurityContext{
			FSGroup:      ptr.To(int64(10000)),
			RunAsGroup:   ptr.To(int64(10000)),
			RunAsNonRoot: ptr.To(true),
			RunAsUser:    ptr.To(int64(10000)),
		}

		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever

		job.Spec.Template.Spec.Containers = []corev1.Container{
			{
				Name:    "cleanup",
				Command: []string{managerCommand},
				Args:    []string{"cleanup"},
				Env: []corev1.EnvVar{
					{
						Name:  envActionUID,
						Value: string(backup.GetUID()),
					},
					{
						Name:  envTargetSnapshotID,
						Value: strconv.Itoa(*backup.Status.SnapID),
					},
					{
						Name:  envBackupTargetPVCName,
						Value: backup.Spec.PVC,
					},
					{
						Name:  envBackupTargetPVCNamespace,
						Value: backup.Spec.PVCNamespace,
					},
					{
						Name:  envBackupTargetPVCUID,
						Value: backup.GetLabels()[labelBackupTargetPVCUID],
					},
				},
				Image:           r.podImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
				VolumeMounts: []corev1.VolumeMount{
					{
						MountPath: nlv.VolumePath,
						Name:      volumeNameFin,
					},
				},
			},
		}

		job.Spec.Template.Spec.Volumes = []corev1.Volume{
			{
				Name: volumeNameFin,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: finVolumePVCName(backup),
					},
				},
			},
		}

		job.Spec.PodFailurePolicy = &batchv1.PodFailurePolicy{
			Rules: []batchv1.PodFailurePolicyRule{
				{
					Action: batchv1.PodFailurePolicyActionFailJob,
					OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
						ContainerName: ptr.To("cleanup"),
						Operator:      batchv1.PodFailurePolicyOnExitCodesOpIn,
						Values:        []int32{4},
					},
				},
			},
		}

		return nil
	})
	return err
}

func (r *FinBackupReconciler) reconcileVerification(
	ctx context.Context,
	backup *finv1.FinBackup,
	pvc corev1.PersistentVolumeClaim,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	if r.checkSkipVerificationCondition(backup) {
		logger.Info("Skip verification as per condition")
		return r.skipVerification(ctx, backup)
	}

	if err := r.createOrUpdateVerificationJob(ctx, backup, &pvc); err != nil {
		return ctrl.Result{}, err
	}

	jobStatus, err := CheckJobStatus(ctx, r.Client, verificationJobName(backup), r.cephClusterNamespace)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to check verification job status: %w", err)
	}
	switch jobStatus.Status {
	case JobStatusComplete:
		// do nothing
	case JobStatusInProgress:
		return ctrl.Result{}, nil
	case JobStatusFailedWithExitCode2:
		return r.setFinBackupChecksumMismatched(ctx, backup)
	case JobStatusFailedWithExitCode3:
		if _, err := patchFinBackupCondition(ctx, r.Client, backup, metav1.Condition{
			Type:    finv1.BackupConditionVerified,
			Status:  metav1.ConditionFalse,
			Reason:  "VerificationFailed",
			Message: "Backup verification failed: fsck error",
		}); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to set FinBackup Verified condition to false: %w", err)
		}
		return ctrl.Result{}, nil
	case JobStatusFailedWithExitCode4:
		return r.setFinBackupMetadataCorrupted(ctx, backup)
	default:
		return ctrl.Result{}, fmt.Errorf("unknown verification job status: %d", jobStatus.Status)
	}

	backup, err = patchFinBackupCondition(ctx, r.Client, backup, metav1.Condition{
		Type:    finv1.BackupConditionVerified,
		Status:  metav1.ConditionTrue,
		Reason:  "VerificationComplete",
		Message: "Backup verification completed successfully: fsck passed",
	})
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to set FinBackup Verified condition to true: %w", err)
	}

	logger.Info("Verification completed successfully")
	metrics.SetBackupDurationSeconds(backup, finv1.BackupConditionVerified, r.cephClusterNamespace)
	return ctrl.Result{}, nil
}

func (r *FinBackupReconciler) checkSkipVerificationCondition(backup *finv1.FinBackup) bool {
	hasSkipVerifyAnnot := false
	if annots := backup.GetAnnotations(); annots != nil {
		hasSkipVerifyAnnot = annots[AnnotationSkipVerify] == annotationValueTrue
	}
	return !backup.DoesVerifiedExist() && (hasSkipVerifyAnnot || backup.IsVerificationSkipped())
}

func (r *FinBackupReconciler) skipVerification(
	ctx context.Context,
	backup *finv1.FinBackup,
) (ctrl.Result, error) {
	// A skipped FinBackup comes here on every reconciliation, but its duration must be counted once.
	if !backup.IsVerificationSkipped() {
		if _, err := patchFinBackupCondition(ctx, r.Client, backup, metav1.Condition{
			Type:   finv1.BackupConditionVerificationSkipped,
			Status: metav1.ConditionTrue,
			Reason: "AnnotationSet",
		}); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to set FinBackup VerificationSkipped condition: %w", err)
		}
		metrics.SetBackupDurationSeconds(backup, finv1.BackupConditionStoredToNode, r.cephClusterNamespace)
	}

	// delete the verification job if it exists
	if err := r.deleteVerificationJob(ctx, backup); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to delete verification Job: %w", err)
	}

	// create or update the cleanup job
	if err := r.createOrUpdateCleanupJob(ctx, backup); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to create or update cleanup Job: %w", err)
	}

	return ctrl.Result{}, nil
}

func (r *FinBackupReconciler) deleteVerificationJob(ctx context.Context, backup *finv1.FinBackup) error {
	// delete the verification job if it exists
	verificationJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      verificationJobName(backup),
			Namespace: r.cephClusterNamespace,
		},
	}
	if err := r.Delete(ctx, verificationJob,
		&client.DeleteOptions{
			PropagationPolicy: ptr.To(metav1.DeletePropagationBackground),
		},
	); err != nil {
		if !k8serrors.IsNotFound(err) {
			return fmt.Errorf("failed to delete verification Job: %w", err)
		}
	}
	return nil
}

func (r *FinBackupReconciler) createOrUpdateVerificationJob(
	ctx context.Context,
	backup *finv1.FinBackup,
	pvc *corev1.PersistentVolumeClaim,
) error {
	if err := r.createOrUpdateChecksumVerifyConfigMap(ctx, backup); err != nil {
		return err
	}

	var job batchv1.Job
	job.SetName(verificationJobName(backup))
	job.SetNamespace(r.cephClusterNamespace)
	_, err := ctrl.CreateOrUpdate(ctx, r.Client, &job, func() error {
		annotations := job.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[annotationFinBackupName] = backup.GetName()
		annotations[annotationFinBackupNamespace] = backup.GetNamespace()
		job.SetAnnotations(annotations)

		// Up to this point, we modify the mutable fields. From here on, we
		// modify the immutable fields, which cannot be changed after creation.
		if !job.CreationTimestamp.IsZero() {
			return nil
		}
		setJobPodLabels(&job, r.jobPodLabels)

		job.Spec.BackoffLimit = ptr.To(int32(maxJobBackoffLimit))

		job.Spec.Template.Spec.NodeName = backup.Spec.Node

		job.Spec.Template.Spec.SecurityContext = &corev1.PodSecurityContext{
			FSGroup:      ptr.To(int64(10000)),
			RunAsGroup:   ptr.To(int64(10000)),
			RunAsNonRoot: ptr.To(true),
			RunAsUser:    ptr.To(int64(10000)),
		}

		job.Spec.Template.Spec.ServiceAccountName = "fin-backup-job"

		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever

		job.Spec.PodFailurePolicy = &batchv1.PodFailurePolicy{
			Rules: []batchv1.PodFailurePolicyRule{
				{
					Action: batchv1.PodFailurePolicyActionFailJob,
					OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
						ContainerName: ptr.To("verification"),
						Operator:      batchv1.PodFailurePolicyOnExitCodesOpIn,
						Values:        []int32{2, 3, 4},
					},
				},
			},
		}

		job.Spec.Template.Spec.Containers = []corev1.Container{
			{
				Name:    "verification",
				Command: []string{managerCommand},
				Args:    []string{"verification"},
				Env: []corev1.EnvVar{
					{
						Name:  envActionUID,
						Value: string(backup.GetUID()),
					},
					{
						Name:  envBackupSnapshotID,
						Value: strconv.Itoa(*backup.Status.SnapID),
					},
					{
						Name:  envBackupTargetPVCName,
						Value: backup.Spec.PVC,
					},
					{
						Name:  envBackupTargetPVCNamespace,
						Value: backup.Spec.PVCNamespace,
					},
					{
						Name:  envBackupTargetPVCUID,
						Value: string(pvc.GetUID()),
					},
					{
						Name:  EnvRawImgExpansionUnitSize,
						Value: strconv.FormatUint(r.rawImgExpansionUnitSize, 10),
					},
					{
						Name: EnvEnableChecksumVerify,
						ValueFrom: &corev1.EnvVarSource{
							ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{
									Name: checksumVerifyConfigMapName(backup),
								},
								Key: EnvEnableChecksumVerify,
							},
						},
					},
				},
				Image:           r.podImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
				VolumeMounts: []corev1.VolumeMount{
					{
						MountPath: nlv.VolumePath,
						Name:      volumeNameFin,
					},
				},
			},
		}

		job.Spec.Template.Spec.Volumes = []corev1.Volume{
			{
				Name: volumeNameFin,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: finVolumePVCName(backup),
					},
				},
			},
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to create or update verification Job: %w", err)
	}

	return nil
}

// enqueueFinBackupsOnNode deliberately does not filter by state: a completed backup, or a
// stuck deletion, has nothing else reacting to its node going away.
func (r *FinBackupReconciler) enqueueFinBackupsOnNode(ctx context.Context, node client.Object) []ctrl.Request {
	var backups finv1.FinBackupList
	if err := r.List(ctx, &backups, client.MatchingFields{indexFinBackupNode: node.GetName()}); err != nil {
		log.FromContext(ctx).Error(err, "failed to list FinBackups for a node event", "node", node.GetName())
		return nil
	}

	requests := make([]ctrl.Request, 0, len(backups.Items))
	for i := range backups.Items {
		requests = append(requests, ctrl.Request{
			NamespacedName: client.ObjectKeyFromObject(&backups.Items[i]),
		})
	}
	return requests
}

// SetupWithManager sets up the controller with the Manager.
func (r *FinBackupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &finv1.FinBackup{}, indexFinBackupNode,
		func(o client.Object) []string {
			backup, ok := o.(*finv1.FinBackup)
			if !ok || backup.Spec.Node == "" {
				return nil
			}
			return []string{backup.Spec.Node}
		}); err != nil {
		return fmt.Errorf("failed to index FinBackup by %s: %w", indexFinBackupNode, err)
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&finv1.FinBackup{}).
		Watches(&batchv1.Job{},
			handler.EnqueueRequestsFromMapFunc(enqueueOnJobEvent(
				annotationFinBackupName, annotationFinBackupNamespace)),
			builder.WithPredicates(predicate.Funcs{
				UpdateFunc: enqueueOnJobCompletionOrFailure,
			})).
		// OnlyMetadata keeps the manager from caching node status, which is dominated by
		// the container image list. The node classification only needs metadata.
		Watches(&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.enqueueFinBackupsOnNode),
			builder.OnlyMetadata,
			builder.WithPredicates(predicate.Funcs{
				CreateFunc:  func(event.CreateEvent) bool { return false },
				UpdateFunc:  func(event.UpdateEvent) bool { return false },
				GenericFunc: func(event.GenericEvent) bool { return false },
			})).
		Complete(r)
}

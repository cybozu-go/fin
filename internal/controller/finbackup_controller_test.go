package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	finv1 "github.com/cybozu-go/fin/api/v1"
	"github.com/cybozu-go/fin/internal/infrastructure/fake"
	"github.com/cybozu-go/fin/internal/model"
	finmetrics "github.com/cybozu-go/fin/internal/pkg/metrics"
	"github.com/cybozu-go/fin/test/utils"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	configv1 "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	crtlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

var (
	defaultMaxPartSize               = resource.MustParse("100Mi")
	testRawChecksumChunkSize  uint64 = 4 * 1024 * 1024
	testDiffChecksumChunkSize uint64 = 2 * 1024 * 1024

	errMetricNotFound = errors.New("metric not found")
)

func makeJobFailWithExitCode(ctx SpecContext, jobName string, exitCode int32) {
	GinkgoHelper()
	Eventually(func(g Gomega, ctx SpecContext) {
		var pod corev1.Pod
		pod.SetName(fmt.Sprintf("%s-pod", jobName))
		pod.SetNamespace(cephNamespace)
		_, err := ctrl.CreateOrUpdate(ctx, k8sClient, &pod, func() error {
			pod.Labels = map[string]string{
				"batch.kubernetes.io/job-name": jobName,
			}
			pod.Spec = corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "container-name",
						Image: "container-image",
					},
				},
			}
			return nil
		})
		g.Expect(err).NotTo(HaveOccurred())
		pod.Status = corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode: exitCode,
						},
					},
				},
			},
		}
		err = k8sClient.Status().Update(ctx, &pod)
		g.Expect(err).NotTo(HaveOccurred())

		jobKey := types.NamespacedName{Name: jobName, Namespace: cephNamespace}
		var job batchv1.Job
		g.Expect(k8sClient.Get(ctx, jobKey, &job)).To(Succeed())
		job.Status.Conditions = []batchv1.JobCondition{
			{
				Type:   batchv1.JobFailed,
				Status: corev1.ConditionTrue,
				Reason: "PodFailurePolicy",
			},
			{
				Type:   batchv1.JobFailureTarget,
				Status: corev1.ConditionTrue,
				Reason: "PodFailurePolicy",
			},
		}
		if job.Status.StartTime == nil {
			job.Status.StartTime = &metav1.Time{Time: time.Now()}
		}
		job.Status.Failed = 1
		err = k8sClient.Status().Update(ctx, &job)
		g.Expect(err).ShouldNot(HaveOccurred())
	}, "5s", "1s").WithContext(ctx).Should(Succeed())
}

func createFinBackupWithSkipChecksumVerifyAnnotation(ctx context.Context, pvc *corev1.PersistentVolumeClaim) *finv1.FinBackup {
	GinkgoHelper()
	finbackup := NewFinBackup(workNamespace, utils.GetUniqueName("fb-full-"), pvc.Name, pvc.Namespace, "test-node")
	finbackup.SetAnnotations(map[string]string{
		annotationSkipChecksumVerify: annotationValueTrue,
	})
	Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())
	return finbackup
}

func expectEnableChecksumVerifyIsFalse(ctx SpecContext, jobName string) {
	GinkgoHelper()
	expectEnableChecksumVerifyEquals(ctx, jobName, "false")
}

func expectEnableChecksumVerifyIsTrue(ctx SpecContext, jobName string) {
	GinkgoHelper()
	expectEnableChecksumVerifyEquals(ctx, jobName, "true")
}

func expectEnableChecksumVerifyEquals(ctx SpecContext, jobName, expected string) {
	GinkgoHelper()
	jobKey := client.ObjectKey{Namespace: cephNamespace, Name: jobName}
	Eventually(func(g Gomega, ctx SpecContext) {
		var job batchv1.Job
		g.Expect(k8sClient.Get(ctx, jobKey, &job)).To(Succeed())
		g.Expect(job.Spec.Template.Spec.Containers).ToNot(BeEmpty())
		var envVar *corev1.EnvVar
		for i := range job.Spec.Template.Spec.Containers[0].Env {
			if job.Spec.Template.Spec.Containers[0].Env[i].Name == EnvEnableChecksumVerify {
				envVar = &job.Spec.Template.Spec.Containers[0].Env[i]
				break
			}
		}
		g.Expect(envVar).ToNot(BeNil())
		g.Expect(envVar.ValueFrom).ToNot(BeNil())
		g.Expect(envVar.ValueFrom.ConfigMapKeyRef).ToNot(BeNil())
		g.Expect(envVar.ValueFrom.ConfigMapKeyRef.Key).To(Equal(EnvEnableChecksumVerify))

		var cm corev1.ConfigMap
		cmKey := client.ObjectKey{Namespace: cephNamespace, Name: envVar.ValueFrom.ConfigMapKeyRef.Name}
		g.Expect(k8sClient.Get(ctx, cmKey, &cm)).To(Succeed())
		g.Expect(cm.Data).To(HaveKeyWithValue(EnvEnableChecksumVerify, expected))
	}, "5s", "1s").WithContext(ctx).Should(Succeed())
}

func expectChecksumChunkSizesInBackupJob(ctx SpecContext, jobName string) {
	GinkgoHelper()
	jobKey := client.ObjectKey{Namespace: cephNamespace, Name: jobName}
	Eventually(func(g Gomega, ctx SpecContext) {
		var job batchv1.Job
		g.Expect(k8sClient.Get(ctx, jobKey, &job)).To(Succeed())
		g.Expect(job.Spec.Template.Spec.Containers).ToNot(BeEmpty())
		envMap := map[string]string{}
		for _, e := range job.Spec.Template.Spec.Containers[0].Env {
			if e.Value != "" {
				envMap[e.Name] = e.Value
			}
		}
		g.Expect(envMap).To(HaveKeyWithValue(EnvRawChecksumChunkSize, strconv.FormatUint(testRawChecksumChunkSize, 10)))
		g.Expect(envMap).To(HaveKeyWithValue(EnvDiffChecksumChunkSize, strconv.FormatUint(testDiffChecksumChunkSize, 10)))
	}, "5s", "1s").WithContext(ctx).Should(Succeed())
}

var _ = Describe("FinBackup Controller integration test", Ordered, func() {
	var reconciler *FinBackupReconciler
	var rbdRepo *fake.RBDRepository2
	var stopFunc context.CancelFunc

	BeforeAll(func(ctx SpecContext) {
		volumeInfo := &fake.VolumeInfo{
			Namespace: utils.GetUniqueName("ns-"),
			PVCName:   utils.GetUniqueName("pvc-"),
			PVName:    utils.GetUniqueName("pv-"),
			PoolName:  rbdPoolName,
			ImageName: rbdImageName,
		}
		rbdRepo = fake.NewRBDRepository2(volumeInfo.PoolName, volumeInfo.ImageName)

		mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme.Scheme})
		Expect(err).ToNot(HaveOccurred())
		reconciler = &FinBackupReconciler{
			Client:                  mgr.GetClient(),
			apiReader:               mgr.GetAPIReader(),
			Scheme:                  mgr.GetScheme(),
			cephClusterNamespace:    cephNamespace,
			podImage:                podImage,
			maxPartSize:             &defaultMaxPartSize,
			snapRepo:                rbdRepo,
			imageLocker:             rbdRepo,
			rawImgExpansionUnitSize: 100 * 1 << 20,
			rawChecksumChunkSize:    testRawChecksumChunkSize,
			diffChecksumChunkSize:   testDiffChecksumChunkSize,
		}
		err = reconciler.SetupWithManager(mgr)
		Expect(err).ToNot(HaveOccurred())

		ctx2, cancel := context.WithCancel(context.Background())
		stopFunc = cancel
		go func() {
			defer GinkgoRecover()
			err := mgr.Start(ctx2)
			Expect(err).ToNot(HaveOccurred(), "failed to run controller")
		}()
	})

	AfterAll(func() {
		stopFunc()
	})

	// This is the first example test.
	// Description:
	//    Deleting a full backup when both full and incremental backups exist.
	//
	// Arrange:
	//    - Create both full and incremental backups.
	//
	// Act:
	//    - Delete the full backup.
	//
	// Assert:
	//    - The FinBackup for the full backup is deleted.
	//    - The FinBackup for the incremental backup is not deleted.
	//    - The snapshot for the full backup is deleted
	//    - The snapshot for the incremental backup is not deleted
	Describe("deleting a full backup when both full and incremental backups exist", func() {
		var pvc1 *corev1.PersistentVolumeClaim
		var pv1 *corev1.PersistentVolume
		var finbackup1 *finv1.FinBackup
		var finbackup2 *finv1.FinBackup
		BeforeEach(func(ctx SpecContext) {
			By("creating a pair of PVC and PV")
			pvc1, pv1 = NewPVCAndPV(normalSC, userNamespace, "pvc-sample", "pv-sample", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc1)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv1)).Should(Succeed())

			By("creating a full FinBackup")
			finbackup1 = NewFinBackup(workNamespace, "fb1-sample", pvc1.Name, pvc1.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)
			MakeFinBackupVerified(ctx, finbackup1)

			By("creating a incremental FinBackup")
			finbackup2 = NewFinBackup(workNamespace, "fb2-sample", pvc1.Name, pvc1.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup2)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup2)
			MakeFinBackupVerified(ctx, finbackup2)

			By("deleting the full FinBackup")
			Expect(k8sClient.Delete(ctx, finbackup1)).Should(Succeed())
		})

		AfterEach(func(ctx SpecContext) {
			if err := k8sClient.Delete(ctx, finbackup2); err == nil {
				WaitForFinBackupRemoved(ctx, finbackup2)
			}
			if err := k8sClient.Delete(ctx, finbackup1); err == nil {
				WaitForFinBackupRemoved(ctx, finbackup1)
			}
			DeletePVCAndPV(ctx, pvc1.Namespace, pvc1.Name)
		})

		It("should delete the FinBackup for the full backup", func(ctx SpecContext) {
			By("waiting for the FinBackup to be removed")
			WaitForFinBackupRemoved(ctx, finbackup1)

			By("waiting for the snapshot to be removed")
			Eventually(func(g Gomega) {
				snapshots, err := rbdRepo.ListSnapshots(rbdPoolName, rbdImageName)
				g.Expect(err).ShouldNot(HaveOccurred())
				snapshotIndex := slices.IndexFunc(snapshots, func(snapshot *model.RBDSnapshot) bool {
					return snapshot.Name == backupJobName(finbackup1)
				})
				Expect(snapshotIndex).Should(Equal(-1))
			}, "5s", "1s").Should(Succeed())
			By("checking another FinBackup is not deleted")
			Consistently(func(g Gomega) {
				var fb finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKey{Namespace: workNamespace, Name: finbackup2.Name}, &fb)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(fb.DeletionTimestamp).Should(BeNil())
			}, "5s", "1s").Should(Succeed())
		})
	})

	// CSATEST-1542
	// Description:
	//   FinBackup becomes StoredToNode when a backup-target PVC is recreated.
	//
	// Arrange:
	//   - Create a backup-target PVC.
	//   - Create a FinBackup and make it StoredToNode.
	//   - Recreate the backup-target PVC.
	//
	// Act:
	//   - Create a new FinBackup.
	//
	// Assert:
	//   - The new FinBackup becomes StoredToNode.
	Describe("FinBackup becomes StoredToNode when a backup-target PVC is recreated", func() {
		var pvc1 *corev1.PersistentVolumeClaim
		var pv1 *corev1.PersistentVolume
		var finbackup1 *finv1.FinBackup
		var finbackup2 *finv1.FinBackup
		BeforeEach(func(ctx SpecContext) {
			By("creating a pair of PVC and PV")
			pvc1, pv1 = NewPVCAndPV(normalSC, userNamespace, "pvc-1542", "pv-1542", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc1)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv1)).Should(Succeed())

			By("creating a full FinBackup")
			finbackup1 = NewFinBackup(workNamespace, "fb1-1542", pvc1.Name, pvc1.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)
			MakeFinBackupVerified(ctx, finbackup1)

			By("recreating the backup-target PVC")
			DeletePVCAndPV(ctx, pvc1.Namespace, pvc1.Name)
			pvc1, pv1 = NewPVCAndPV(normalSC, userNamespace, pvc1.Name, pv1.Name, rbdImageName)
			Expect(k8sClient.Create(ctx, pvc1)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv1)).Should(Succeed())

			By("reconciling a new FinBackup")
			finbackup2 = NewFinBackup(workNamespace, "fb2-1542", pvc1.Name, pvc1.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup2)).Should(Succeed())
		})
		AfterEach(func(ctx SpecContext) {
			if err := k8sClient.Delete(ctx, finbackup2); err == nil {
				WaitForFinBackupRemoved(ctx, finbackup2)
			}
			if err := k8sClient.Delete(ctx, finbackup1); err == nil {
				WaitForFinBackupRemoved(ctx, finbackup1)
			}
			DeletePVCAndPV(ctx, pvc1.Namespace, pvc1.Name)
		})

		It("should make the new FinBackup StoredToNode", func(ctx SpecContext) {
			By("waiting for the FinBackup to be ready")
			MakeFinBackupStoredToNode(ctx, finbackup2)
			MakeFinBackupVerified(ctx, finbackup2)
		})
	})

	// CSATEST-1621
	// Description:
	//   Ensure that appropriate labels and annotations are added when reconciling
	//   an incremental FinBackup.
	//
	// Arrange:
	//   - An RBD PVC exists.
	//   - A FinBackup as a full backup exists and is StoredToNode.
	//
	// Act:
	//   - Create a FinBackup (FB2) as an incremental backup.
	//
	// Assert:
	//   - The FinBackup (FB2) has the correct labels and annotations.
	Describe("creating an incremental backup after a full backup exists", func() {
		var pvc1 *corev1.PersistentVolumeClaim
		var pv1 *corev1.PersistentVolume
		var finbackup1 *finv1.FinBackup
		var finbackup2 *finv1.FinBackup
		BeforeEach(func(ctx SpecContext) {
			By("creating a pair of PVC and PV")
			pvc1, pv1 = NewPVCAndPV(normalSC, userNamespace, "pvc-1621", "pv-1621", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc1)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv1)).Should(Succeed())

			By("creating a full FinBackup")
			finbackup1 = NewFinBackup(workNamespace, "fb1-1621", pvc1.Name, pvc1.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)
			MakeFinBackupVerified(ctx, finbackup1)

			By("creating an incremental FinBackup")
			finbackup2 = NewFinBackup(workNamespace, "fb2-1621", pvc1.Name, pvc1.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup2)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup2)
			MakeFinBackupVerified(ctx, finbackup2)
		})

		AfterEach(func(ctx SpecContext) {
			if err := k8sClient.Delete(ctx, finbackup2); err == nil {
				WaitForFinBackupRemoved(ctx, finbackup2)
			}
			if err := k8sClient.Delete(ctx, finbackup1); err == nil {
				WaitForFinBackupRemoved(ctx, finbackup1)
			}
			DeletePVCAndPV(ctx, pvc1.Namespace, pvc1.Name)
		})

		It("should add appropriate labels and annotations for the incremental FinBackup", func(ctx SpecContext) {
			By("verifying labels and annotations on the incremental FinBackup")
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup2), finbackup2)).Should(Succeed())
			Expect(finbackup2.GetLabels()).To(HaveKeyWithValue(labelBackupTargetPVCUID, string(pvc1.GetUID())))
			annotations := finbackup2.GetAnnotations()
			Expect(annotations).To(HaveKeyWithValue(AnnotationBackupTargetRBDImage, rbdImageName))
			Expect(annotations).To(HaveKeyWithValue(annotationRBDPool, rbdPoolName))

			// Incremental backup specific: the diff-from annotation should exist and point to the SnapID of the full backup.
			var fb1 finv1.FinBackup
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &fb1)).Should(Succeed())
			Expect(annotations).To(HaveKeyWithValue(annotationDiffFrom, strconv.Itoa(*fb1.Status.SnapID)))
		})
	})

	// CSATEST-1505
	// Description:
	//   Prioritize the FinBackup with the smallest SnapID as the full backup.
	//
	// Arrange:
	//   - A backup-target PVC exists.
	//
	// Act:
	//   - Two FinBackups are created to target the same PVC.
	//
	// Assert:
	//   - A backup job is created only for the FinBackup with the smallest SnapID.
	Describe("prioritize the FinBackup with the smallest snapID for initial backup", func() {
		var pvc *corev1.PersistentVolumeClaim
		var pv *corev1.PersistentVolume
		var smallestFB *finv1.FinBackup
		var largerFB *finv1.FinBackup

		BeforeEach(func(ctx SpecContext) {
			By("creating a pair of PVC and PV")
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, "pvc-1505", "pv-1505", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())

			By("creating two FinBackups and ordering them by SnapID")
			fb1 := NewFinBackup(workNamespace, "fb1-1505", pvc.Name, pvc.Namespace, "test-node")
			fb2 := NewFinBackup(workNamespace, "fb2-1505", pvc.Name, pvc.Namespace, "test-node")
			smallestFB, largerFB = createTwoBackupsOrdered(ctx, k8sClient, fb1, fb2)
		})

		AfterEach(func(ctx SpecContext) {
			for _, fb := range []*finv1.FinBackup{smallestFB, largerFB} {
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(fb), fb)).To(Succeed())
				if err := k8sClient.Delete(ctx, fb); err == nil {
					WaitForFinBackupRemoved(ctx, fb)
				}
			}
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		})

		It("should back up the FinBackup with the smallest SnapID", func(ctx SpecContext) {
			By("waiting for a backup job for the FinBackup with the smallest SnapID")
			Eventually(func(g Gomega) {
				var job batchv1.Job
				key := client.ObjectKey{Namespace: cephNamespace, Name: backupJobName(smallestFB)}
				g.Expect(k8sClient.Get(ctx, key, &job)).To(Succeed())
			}, "10s", "1s").Should(Succeed())

			By("verifying no backup job exists for the FinBackup with the larger SnapID")
			Consistently(func(g Gomega) {
				ExpectNoJob(ctx, k8sClient, backupJobName(largerFB), cephNamespace)
			}, "5s", "1s").Should(Succeed())
		})
	})

	// CSATEST-1506
	// Description:
	//   Prioritize the FinBackup with the smallest SnapID as the next incremental backup.
	//
	// Arrange:
	//   - A backup-target PVC exists.
	//   - FinBackup referring this PVC and is ready to use.
	//   - Create two new incremental FinBackups for the same PVC.
	//
	// Assert:
	//   - A backup job is created only for the FinBackup with the smallest SnapID.
	Describe("prioritize the FinBackup with the smallest snapID among new incrementals", func() {
		var pvc *corev1.PersistentVolumeClaim
		var pv *corev1.PersistentVolume
		var finbackup *finv1.FinBackup
		var smallestFB *finv1.FinBackup
		var largerFB *finv1.FinBackup

		BeforeEach(func(ctx SpecContext) {
			By("creating a pair of PVC and PV")
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, "pvc-1506", "pv-1506", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())

			By("creating FinBackup as a full backup and waiting until it becomes StoredToNode")
			finbackup = NewFinBackup(workNamespace, "fb1-1506", pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup)
			MakeFinBackupVerified(ctx, finbackup)

			By("creating two FinBackups and ordering them by SnapID")
			fb2 := NewFinBackup(workNamespace, "fb2-1506", pvc.Name, pvc.Namespace, "test-node")
			fb3 := NewFinBackup(workNamespace, "fb3-1506", pvc.Name, pvc.Namespace, "test-node")
			smallestFB, largerFB = createTwoBackupsOrdered(ctx, k8sClient, fb2, fb3)
		})

		AfterEach(func(ctx SpecContext) {
			for _, fb := range []*finv1.FinBackup{finbackup, smallestFB, largerFB} {
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(fb), fb)).To(Succeed())
				if err := k8sClient.Delete(ctx, fb); err == nil {
					WaitForFinBackupRemoved(ctx, fb)
				}
			}
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		})

		It("should back up the FinBackup with the smallest SnapID", func(ctx SpecContext) {
			By("waiting for a backup job for the FinBackup with the smallest SnapID")
			Eventually(func(g Gomega) {
				var job batchv1.Job
				key := client.ObjectKey{Namespace: cephNamespace, Name: backupJobName(smallestFB)}
				g.Expect(k8sClient.Get(ctx, key, &job)).To(Succeed())
			}, "10s", "1s").Should(Succeed())

			By("verifying no backup job exists for the FinBackup with the larger SnapID")
			Consistently(func(g Gomega) {
				ExpectNoJob(ctx, k8sClient, backupJobName(largerFB), cephNamespace)
			}, "5s", "1s").Should(Succeed())
		})
	})

	Describe("verification process", func() {
		var pvc *corev1.PersistentVolumeClaim

		BeforeEach(func(ctx SpecContext) {
			By("creating a pair of PVC and PV")
			var pv *corev1.PersistentVolume
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, "pvc-sample", "pv-sample", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())
		})

		AfterEach(func(ctx SpecContext) {
			By("cleaning up PVC and PV")
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		})

		It("should set the condition Verified to False when fsck failed", func(ctx SpecContext) {
			// Description:
			//   Ensure that the condition Verified is set to False when fsck fails.
			//   In addition, when an incremental FinBackup is created after that,
			//   a backup Job is not created for the incremental FinBackup.
			//
			// Arrange:
			//   - Create a pair of PVC and PV, which is done in BeforeEach.
			//   - Create a FinBackup resource and make it StoredToNode.
			//
			// Act (1):
			//   Make the verification Job fail.
			//
			// Assert (1):
			//   The FinBackup has the condition Verified=False.
			//
			// Act (2):
			//   Create another FinBackup as an incremental backup.
			//
			// Assert (2):
			//   A backup Job is not created for the incremental FinBackup.

			// Arrange
			By("creating a full FinBackup")
			finbackup1 := NewFinBackup(workNamespace, "fb1-sample", pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)

			// Act (1)
			By("making the verification Job fail with exit code 3")
			makeJobFailWithExitCode(ctx, verificationJobName(finbackup1), 3)

			// Assert (1)
			By("checking the FinBackup has the condition Verified=False")
			Eventually(func(g Gomega) {
				var createdFinBackup finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &createdFinBackup)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(createdFinBackup.IsVerifiedFalse()).Should(BeTrue(), "FinBackup should meet the condition")
			}, "5s", "1s").Should(Succeed())

			// Act (2)
			By("creating an incremental FinBackup")
			finbackup2 := NewFinBackup(workNamespace, "fb2-sample", pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup2)).Should(Succeed())

			// Assert (2)
			By("checking a new backup Job is not created")
			Consistently(func(g Gomega) {
				key := types.NamespacedName{Name: backupJobName(finbackup2), Namespace: cephNamespace}
				var job batchv1.Job
				err := k8sClient.Get(ctx, key, &job)
				Expect(err).To(MatchError(k8serrors.IsNotFound, "should not find the Job"))
			}, "3s", "1s").Should(Succeed())

			By("cleaning up")
			if err := k8sClient.Delete(ctx, finbackup1); err == nil {
				WaitForFinBackupRemoved(ctx, finbackup1)
			}
			if err := k8sClient.Delete(ctx, finbackup2); err == nil {
				WaitForFinBackupRemoved(ctx, finbackup2)
			}
		})

		It("should skip verification when skip-verify annotation is set to true", func(ctx SpecContext) {
			// Description:
			//   Ensure that verification is skipped when the skip-verify annotation is set to true.
			//   In addition, when the annotation is removed, a verification Job is not created.
			//
			// Arrange:
			//   Create a pair of PVC and PV, which is done in BeforeEach.
			//
			// Act (1):
			//   - Create a FinBackup resource with the skip-verify annotation set to true.
			//   - Make the FinBackup StoredToNode.
			//
			// Assert (1):
			//   - The FinBackup has the condition VerificationSkipped=True.
			//   - A verification Job is not created.
			//   - A cleanup Job is created.
			//
			// Act (2):
			//   - Make the cleanup Job succeed.
			//   - Remove the skip-verify annotation.
			//
			// Assert (2):
			//   - A verification Job is not created.

			// Act (1)
			By("creating a full FinBackup")
			finbackup1 := NewFinBackup(workNamespace, "fb1-sample", pvc.Name, pvc.Namespace, "test-node")
			finbackup1.SetAnnotations(map[string]string{
				AnnotationSkipVerify: annotationValueTrue, // Set skip-verify annotation to true
			})
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)

			// Assert (1)
			By("checking the FinBackup has the condition VerificationSkipped=True")
			Eventually(func(g Gomega) {
				var createdFinBackup finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &createdFinBackup)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(createdFinBackup.IsVerificationSkipped()).Should(BeTrue(), "FinBackup should meet the condition")
			}, "5s", "1s").Should(Succeed())

			By("checking the verification Job is not found")
			ExpectNoJob(ctx, k8sClient, verificationJobName(finbackup1), cephNamespace)

			By("checking the cleanup Job is created")
			cleanupJobKey := client.ObjectKey{Namespace: cephNamespace, Name: cleanupJobName(finbackup1)}
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, cleanupJobKey, &job)).To(Succeed())
			}, "5s", "1s").WithContext(ctx).Should(Succeed())

			// Act (2)
			By("making the cleanup Job succeed", func() {
				var job batchv1.Job
				Expect(k8sClient.Get(ctx, cleanupJobKey, &job)).To(Succeed())
				makeJobSucceeded(&job)
				err := k8sClient.Status().Update(ctx, &job)
				Expect(err).ShouldNot(HaveOccurred())
			})

			By("removing the skip-verify annotation")
			Eventually(func(g Gomega, ctx SpecContext) {
				var fb finv1.FinBackup
				fb.SetName(finbackup1.GetName())
				fb.SetNamespace(finbackup1.GetNamespace())
				_, err := ctrl.CreateOrUpdate(ctx, k8sClient, &fb, func() error {
					fb.SetAnnotations(map[string]string{})
					return nil
				})
				g.Expect(err).NotTo(HaveOccurred())
			}, "5s", "1s").WithContext(ctx).Should(Succeed())

			// Assert (2)
			By("checking a verification Job is not created")
			Consistently(func(g Gomega, ctx SpecContext) {
				verifJobKey := client.ObjectKey{Namespace: cephNamespace, Name: verificationJobName(finbackup1)}
				var job batchv1.Job
				err := k8sClient.Get(ctx, verifJobKey, &job)
				g.Expect(err).To(MatchError(k8serrors.IsNotFound, "should not find the Job"))
			}, "3s", "1s").WithContext(ctx).Should(Succeed())

			By("deleting the FinBackup")
			Expect(k8sClient.Delete(ctx, finbackup1)).Should(Succeed())
			WaitForFinBackupRemoved(ctx, finbackup1)

			By("checking the cleanup Job is deleted")
			ExpectNoJob(ctx, k8sClient, cleanupJobName(finbackup1), cephNamespace)
		})

		It("should not create verification Job before the FinBackup becomes StoredToNode", func(ctx SpecContext) {
			// Description:
			//   Ensure that a verification Job is not created before the FinBackup becomes StoredToNode.
			//
			// Arrange:
			//   Create a pair of PVC and PV, which is done in BeforeEach.
			//
			// Act:
			//   Create a FinBackup resource, but do not make it StoredToNode.
			//
			// Assert:
			//   A verification Job is not created.

			// Act
			By("creating a full FinBackup")
			finbackup1 := NewFinBackup(workNamespace, "fb1-sample", pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())

			// Assert
			Consistently(func(g Gomega, ctx SpecContext) {
				verifJobKey := client.ObjectKey{Namespace: cephNamespace, Name: verificationJobName(finbackup1)}
				var job batchv1.Job
				err := k8sClient.Get(ctx, verifJobKey, &job)
				g.Expect(err).To(MatchError(k8serrors.IsNotFound, "should not find the Job"))
			}, "3s", "1s").WithContext(ctx).Should(Succeed())

			By("cleaning up")
			Expect(k8sClient.Delete(ctx, finbackup1)).Should(Succeed())
			WaitForFinBackupRemoved(ctx, finbackup1)
		})

		It("should delete verification Job when the FinBackup is deleted", func(ctx SpecContext) {
			// Description:
			//   Ensure that a verification Job is deleted when the FinBackup is deleted.
			//
			// Arrange:
			//   - Create a pair of PVC and PV, which is done in BeforeEach.
			//   - Create a FinBackup resource and make it StoredToNode.
			//
			// Act:
			//   Delete the FinBackup.
			//
			// Assert:
			//   The verification Job is deleted.

			// Arrange
			By("creating a full FinBackup")
			finbackup1 := NewFinBackup(workNamespace, "fb1-sample", pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)

			By("waiting for the verification Job to be created")
			verifJobKey := client.ObjectKey{Namespace: cephNamespace, Name: verificationJobName(finbackup1)}
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, verifJobKey, &job)).To(Succeed())
			}, "5s", "1s").WithContext(ctx).Should(Succeed())

			// Act
			By("deleting the FinBackup")
			Expect(k8sClient.Delete(ctx, finbackup1)).Should(Succeed())
			WaitForFinBackupRemoved(ctx, finbackup1)

			// Assert
			By("checking the verification Job is deleted")
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				err := k8sClient.Get(ctx, verifJobKey, &job)
				g.Expect(err).To(MatchError(k8serrors.IsNotFound, "should not find the Job"))
			}, "5s", "1s").WithContext(ctx).Should(Succeed())
		})
	})

	Describe("checksum verification features", func() {
		var pvc *corev1.PersistentVolumeClaim
		var pv *corev1.PersistentVolume

		BeforeEach(func(ctx SpecContext) {
			By("creating a pair of PVC and PV for checksum verification cases")
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, utils.GetUniqueName("pvc-csum-"), utils.GetUniqueName("pv-csum-"), rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())
		})

		AfterEach(func(ctx SpecContext) {
			By("cleaning up PVC and PV")
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		})

		It("should set ENABLE_CHECKSUM_VERIFY=false in verification Job when skip-checksum-verify annotation is set", func(ctx SpecContext) {
			// Description:
			//   Ensure that when a FinBackup has the skip-checksum-verify annotation,
			//   the verification Job gets ENABLE_CHECKSUM_VERIFY=false environment variable
			//   to disable checksum verification during the verification process.
			//
			// Arrange:
			//   - Create a FinBackup with skip-checksum-verify annotation set to true.
			//
			// Act:
			//   - Make the FinBackup StoredToNode to trigger verification Job creation.
			//
			// Assert:
			//   - The verification Job has ENABLE_CHECKSUM_VERIFY environment variable set to false.

			// Arrange & Act
			By("creating a full FinBackup with skip-checksum-verify annotation")
			finbackup1 := createFinBackupWithSkipChecksumVerifyAnnotation(ctx, pvc)
			MakeFinBackupStoredToNode(ctx, finbackup1)

			// Assert
			By("checking ENABLE_CHECKSUM_VERIFY is false in the verification Job")
			expectEnableChecksumVerifyIsFalse(ctx, verificationJobName(finbackup1))
		})

		It("should set ENABLE_CHECKSUM_VERIFY=false in backup Job when skip-checksum-verify annotation is set", func(ctx SpecContext) {
			// Description:
			//   Ensure that when a FinBackup has the skip-checksum-verify annotation,
			//   the backup Job gets ENABLE_CHECKSUM_VERIFY=false environment variable
			//   to disable checksum verification during the backup process.
			//
			// Arrange:
			//   - Create a FinBackup with skip-checksum-verify annotation set to true.
			//
			// Act:
			//   - Make the FinBackup StoredToNode to trigger backup Job creation.
			//
			// Assert:
			//   - The backup Job has ENABLE_CHECKSUM_VERIFY environment variable set to false.

			// Arrange & Act
			By("creating a full FinBackup with skip-checksum-verify annotation")
			finbackup1 := createFinBackupWithSkipChecksumVerifyAnnotation(ctx, pvc)
			MakeFinBackupStoredToNode(ctx, finbackup1)

			// Assert
			By("checking ENABLE_CHECKSUM_VERIFY is false in the backup Job")
			expectEnableChecksumVerifyIsFalse(ctx, backupJobName(finbackup1))
		})

		It("should set ENABLE_CHECKSUM_VERIFY=false in deletion Job when skip-checksum-verify annotation is set", func(ctx SpecContext) {
			// Description:
			//   Ensure that when a FinBackup has the skip-checksum-verify annotation,
			//   the deletion Job gets ENABLE_CHECKSUM_VERIFY=false environment variable
			//   to disable checksum verification during the deletion process.
			//
			// Arrange:
			//   - Create a FinBackup with skip-checksum-verify annotation set to true.
			//   - Make the FinBackup StoredToNode and Verified.
			//
			// Act:
			//   - Delete the FinBackup to trigger deletion reconciliation.
			//   - Wait for cleanup Job to be created and make it succeed.
			//   - Wait for deletion Job to be created.
			//
			// Assert:
			//   - The deletion Job has ENABLE_CHECKSUM_VERIFY environment variable set to false.

			// Arrange
			By("creating a full FinBackup with skip-checksum-verify annotation")
			finbackup1 := createFinBackupWithSkipChecksumVerifyAnnotation(ctx, pvc)
			MakeFinBackupStoredToNode(ctx, finbackup1)
			MakeFinBackupVerified(ctx, finbackup1)

			// Act
			By("deleting the FinBackup to trigger deletion reconciliation")
			Expect(k8sClient.Delete(ctx, finbackup1)).Should(Succeed())

			By("waiting for the cleanup Job to be created")
			cleanupJobKey := client.ObjectKey{Namespace: cephNamespace, Name: cleanupJobName(finbackup1)}
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, cleanupJobKey, &job)).To(Succeed())
			}, "30s", "1s").WithContext(ctx).Should(Succeed())

			By("making the cleanup Job succeed")
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, cleanupJobKey, &job)).To(Succeed())
				makeJobSucceeded(&job)
				g.Expect(k8sClient.Status().Update(ctx, &job)).Should(Succeed())
			}, "5s", "1s").WithContext(ctx).Should(Succeed())

			By("waiting for the deletion Job to be created")
			delJobKey := client.ObjectKey{Namespace: cephNamespace, Name: deletionJobName(finbackup1)}
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, delJobKey, &job)).To(Succeed())
			}, "30s", "1s").WithContext(ctx).Should(Succeed())

			// Assert
			By("checking ENABLE_CHECKSUM_VERIFY is false in the deletion Job")
			expectEnableChecksumVerifyIsFalse(ctx, deletionJobName(finbackup1))
		})

		It("should set ENABLE_CHECKSUM_VERIFY=true and checksum chunk sizes when skip-checksum-verify annotation is absent", func(ctx SpecContext) {
			// Description:
			//   Ensure that when a FinBackup does not have the skip-checksum-verify annotation,
			//   the backup Job uses ENABLE_CHECKSUM_VERIFY=true and sets checksum chunk sizes.
			//
			// Arrange:
			//   - Create a FinBackup without skip-checksum-verify annotation.
			//
			// Act:
			//   - Make the FinBackup StoredToNode to trigger backup Job creation.
			//
			// Assert:
			//   - The backup Job has ENABLE_CHECKSUM_VERIFY=true.
			//   - The backup Job has checksum chunk sizes set.

			By("creating a full FinBackup without skip-checksum-verify annotation")
			finbackup1 := NewFinBackup(workNamespace, utils.GetUniqueName("fb-full-"), pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())

			// Act
			By("making the FinBackup StoredToNode to trigger backup Job creation")
			MakeFinBackupStoredToNode(ctx, finbackup1)

			// Assert
			By("checking ENABLE_CHECKSUM_VERIFY is true in the backup Job")
			expectEnableChecksumVerifyIsTrue(ctx, backupJobName(finbackup1))
			By("checking checksum chunk sizes are set in the backup Job")
			expectChecksumChunkSizesInBackupJob(ctx, backupJobName(finbackup1))
		})

		//nolint:dupl
		It("should set ChecksumMismatched=True when backup Job exits with code 2", func(ctx SpecContext) {
			// Description:
			//   Ensure that when backup Job detects a checksum mismatch (exit code 2),
			//   the FinBackup is set to ChecksumMismatched=True and subsequent
			//   incremental backups are blocked from being created.
			//
			// Arrange:
			//   - Create a full FinBackup to trigger backup Job creation.
			//
			// Act:
			//   - Wait for the backup Job to be created.
			//   - Make the backup Job fail with exit code 2 (checksum mismatch).
			//
			// Assert:
			//   - The first FinBackup has ChecksumMismatched=True condition.
			//   - The first FinBackup does not have StoredToNode=True condition.

			// Arrange
			By("creating a full FinBackup")
			finbackup1 := NewFinBackup(workNamespace, utils.GetUniqueName("fb-full-"), pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())

			// Act
			By("waiting for the backup Job to be created")
			backupJobKey := client.ObjectKey{Namespace: cephNamespace, Name: backupJobName(finbackup1)}
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, backupJobKey, &job)).To(Succeed())
			}, "5s", "1s").WithContext(ctx).Should(Succeed())

			By("making the backup Job fail with exit code 2")
			makeJobFailWithExitCode(ctx, backupJobKey.Name, 2)

			// Assert
			By("checking the FinBackup has the condition ChecksumMismatched=True")
			Eventually(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.IsChecksumMismatched()).Should(BeTrue())
			}, "5s", "1s").Should(Succeed())

			By("checking the FinBackup does not have StoredToNode=True condition")
			Consistently(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.IsStoredToNode()).Should(BeFalse())
			}, "3s", "1s").Should(Succeed())

			By("cleaning up")
			ForceDeleteFinBackupAndWaitForRemoved(ctx, finbackup1)
		})

		It("should set ChecksumMismatched=True when verification Job exits with code 2", func(ctx SpecContext) {
			// Description:
			//   Ensure that when the verification Job exits with code 2 (checksum mismatch),
			//   FinBackup is set to ChecksumMismatched=True and subsequent incremental backups
			//   do not start a backup Job.
			//
			// Arrange:
			//   - Create a full FinBackup and make it StoredToNode.
			//
			// Act:
			//   - Make the verification Job fail with exit code 2.
			//
			// Assert:
			//   - The FinBackup has ChecksumMismatched=True condition.
			//   - The FinBackup does not have Verified=True condition.

			// Arrange
			By("creating a full FinBackup")
			finbackup1 := NewFinBackup(workNamespace, utils.GetUniqueName("fb-full-"), pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)

			// Act
			By("making the verification Job fail with exit code 2")
			makeJobFailWithExitCode(ctx, verificationJobName(finbackup1), 2)

			// Assert
			By("checking the FinBackup has the condition ChecksumMismatched=True")
			Eventually(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.IsChecksumMismatched()).Should(BeTrue())
			}, "5s", "1s").Should(Succeed())

			By("checking the FinBackup does not have Verified=True condition")
			Consistently(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.IsVerifiedTrue()).Should(BeFalse())
			}, "3s", "1s").Should(Succeed())

			By("cleaning up")
			ForceDeleteFinBackupAndWaitForRemoved(ctx, finbackup1)
		})

		//nolint:dupl
		It("should set ChecksumMismatched=True when deletion Job exits with code 2", func(ctx SpecContext) {
			// Description:
			//   Ensure that when deletion Job detects a checksum mismatch (exit code 2),
			//   the FinBackup is set to ChecksumMismatched=True and the deletion process
			//   is stopped to prevent data corruption.
			//
			// Arrange:
			//   - Create a full FinBackup, make it StoredToNode and Verified.
			//
			// Act:
			//   - Delete the FinBackup to trigger deletion reconciliation.
			//   - Wait for cleanup Job to be created and make it succeed.
			//   - Wait for deletion Job to be created and make it fail with exit code 2.
			//
			// Assert:
			//   - The FinBackup has ChecksumMismatched=True condition.
			//   - The FinBackup has DeletionTimestamp set (deletion was initiated).
			//   - The deletion process is stopped (Finalizer remains).

			// Arrange
			By("creating a full FinBackup")
			finbackup1 := NewFinBackup(workNamespace, utils.GetUniqueName("fb-full-"), pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)
			MakeFinBackupVerified(ctx, finbackup1)

			// Act
			By("deleting the FinBackup to trigger deletion reconciliation")
			Expect(k8sClient.Delete(ctx, finbackup1)).Should(Succeed())

			By("waiting for the cleanup Job to be created")
			cleanupJobKey := client.ObjectKey{Namespace: cephNamespace, Name: cleanupJobName(finbackup1)}
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, cleanupJobKey, &job)).To(Succeed())
			}, "30s", "1s").WithContext(ctx).Should(Succeed())

			By("making the cleanup Job succeed")
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, cleanupJobKey, &job)).To(Succeed())
				makeJobSucceeded(&job)
				g.Expect(k8sClient.Status().Update(ctx, &job)).Should(Succeed())
			}, "5s", "1s").WithContext(ctx).Should(Succeed())

			By("waiting for the deletion Job to be created")
			delJobKey := client.ObjectKey{Namespace: cephNamespace, Name: deletionJobName(finbackup1)}
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, delJobKey, &job)).To(Succeed())
			}, "30s", "1s").WithContext(ctx).Should(Succeed())

			By("making the deletion Job fail with exit code 2")
			makeJobFailWithExitCode(ctx, delJobKey.Name, 2)

			// Assert
			By("checking the FinBackup has ChecksumMismatched=True and deletion is stopped")
			Eventually(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.IsChecksumMismatched()).Should(BeTrue())
				g.Expect(updated.DeletionTimestamp.IsZero()).Should(BeFalse())
			}, "5s", "1s").Should(Succeed())

			By("confirming the deletion process is stopped (Finalizer remains)")
			Consistently(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.Finalizers).Should(ContainElement("finbackup.fin.cybozu.io/finalizer"))
			}, "3s", "1s").Should(Succeed())

			By("cleaning up")
			ForceDeleteFinBackupAndWaitForRemoved(ctx, finbackup1)
		})
	})

	Describe("fin.sqlite3 corruption (MetadataCorrupted)", func() {
		var pvc *corev1.PersistentVolumeClaim
		var pv *corev1.PersistentVolume

		BeforeEach(func(ctx SpecContext) {
			By("creating a pair of PVC and PV for fin.sqlite3 corruption cases")
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, utils.GetUniqueName("pvc-csum-"), utils.GetUniqueName("pv-csum-"), rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())
		})

		AfterEach(func(ctx SpecContext) {
			By("cleaning up PVC and PV")
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		})

		//nolint:dupl
		It("should set MetadataCorrupted=True when backup Job exits with code 4", func(ctx SpecContext) {
			// Description:
			//   Ensure that when backup Job detects fin.sqlite3 corruption (exit code 4),
			//   the FinBackup is set to MetadataCorrupted=True and subsequent
			//   reconciliation is stopped.
			//
			// Arrange:
			//   - Create a full FinBackup to trigger backup Job creation.
			//
			// Act:
			//   - Wait for the backup Job to be created.
			//   - Make the backup Job fail with exit code 4 (fin.sqlite3 corruption).
			//
			// Assert:
			//   - The FinBackup has MetadataCorrupted=True condition.
			//   - The FinBackup does not have StoredToNode=True condition.

			// Arrange
			By("creating a full FinBackup")
			finbackup1 := NewFinBackup(workNamespace, utils.GetUniqueName("fb-full-"), pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())

			// Act
			By("waiting for the backup Job to be created")
			backupJobKey := client.ObjectKey{Namespace: cephNamespace, Name: backupJobName(finbackup1)}
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, backupJobKey, &job)).To(Succeed())
			}, "5s", "1s").WithContext(ctx).Should(Succeed())

			By("making the backup Job fail with exit code 4")
			makeJobFailWithExitCode(ctx, backupJobKey.Name, 4)

			// Assert
			By("checking the FinBackup has the condition MetadataCorrupted=True")
			Eventually(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.IsMetadataCorrupted()).Should(BeTrue())
			}, "5s", "1s").Should(Succeed())

			By("checking the FinBackup does not have StoredToNode=True condition")
			Consistently(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.IsStoredToNode()).Should(BeFalse())
			}, "3s", "1s").Should(Succeed())

			By("cleaning up")
			ForceDeleteFinBackupAndWaitForRemoved(ctx, finbackup1)
		})

		//nolint:dupl
		It("should set MetadataCorrupted=True when verification Job exits with code 4", func(ctx SpecContext) {
			// Description:
			//   Ensure that when the verification Job exits with code 4 (fin.sqlite3 corruption),
			//   FinBackup is set to MetadataCorrupted=True and subsequent reconciliation is stopped.
			//
			// Arrange:
			//   - Create a full FinBackup and make it StoredToNode.
			//
			// Act:
			//   - Make the verification Job fail with exit code 4.
			//
			// Assert:
			//   - The FinBackup has MetadataCorrupted=True condition.
			//   - The FinBackup does not have Verified=True condition.

			// Arrange
			By("creating a full FinBackup")
			finbackup1 := NewFinBackup(workNamespace, utils.GetUniqueName("fb-full-"), pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)

			// Act
			By("making the verification Job fail with exit code 4")
			makeJobFailWithExitCode(ctx, verificationJobName(finbackup1), 4)

			// Assert
			By("checking the FinBackup has the condition MetadataCorrupted=True")
			Eventually(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.IsMetadataCorrupted()).Should(BeTrue())
			}, "5s", "1s").Should(Succeed())

			By("checking the FinBackup does not have Verified=True condition")
			Consistently(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.IsVerifiedTrue()).Should(BeFalse())
			}, "3s", "1s").Should(Succeed())

			By("cleaning up")
			ForceDeleteFinBackupAndWaitForRemoved(ctx, finbackup1)
		})

		//nolint:dupl
		It("should set MetadataCorrupted=True when cleanup Job exits with code 4", func(ctx SpecContext) {
			// Description:
			//   Ensure that when cleanup Job detects fin.sqlite3 corruption (exit code 4),
			//   the FinBackup is set to MetadataCorrupted=True and the deletion process
			//   is stopped before the deletion Job is created.
			//
			// Arrange:
			//   - Create a full FinBackup, make it StoredToNode and Verified.
			//
			// Act:
			//   - Delete the FinBackup to trigger deletion reconciliation.
			//   - Wait for cleanup Job to be created and make it fail with exit code 4.
			//
			// Assert:
			//   - The FinBackup has MetadataCorrupted=True condition.
			//   - The FinBackup has DeletionTimestamp set.
			//   - The deletion process is stopped.
			//   - No deletion Job is created.

			// Arrange
			By("creating a full FinBackup")
			finbackup1 := NewFinBackup(workNamespace, utils.GetUniqueName("fb-full-"), pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)
			MakeFinBackupVerified(ctx, finbackup1)

			// Act
			By("deleting the FinBackup to trigger deletion reconciliation")
			Expect(k8sClient.Delete(ctx, finbackup1)).Should(Succeed())

			By("waiting for the cleanup Job to be created")
			cleanupJobKey := client.ObjectKey{Namespace: cephNamespace, Name: cleanupJobName(finbackup1)}
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, cleanupJobKey, &job)).To(Succeed())
			}, "30s", "1s").WithContext(ctx).Should(Succeed())

			By("making the cleanup Job fail with exit code 4")
			makeJobFailWithExitCode(ctx, cleanupJobKey.Name, 4)

			// Assert
			By("checking the FinBackup has MetadataCorrupted=True and deletion is stopped")
			Eventually(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.IsMetadataCorrupted()).Should(BeTrue())
				g.Expect(updated.DeletionTimestamp.IsZero()).Should(BeFalse())
			}, "5s", "1s").Should(Succeed())

			By("confirming the deletion process is stopped")
			Consistently(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.Finalizers).Should(ContainElement("finbackup.fin.cybozu.io/finalizer"))
			}, "3s", "1s").Should(Succeed())

			By("checking no deletion Job is created")
			ExpectNoJob(ctx, k8sClient, deletionJobName(finbackup1), cephNamespace)

			By("cleaning up")
			ForceDeleteFinBackupAndWaitForRemoved(ctx, finbackup1)
		})

		//nolint:dupl
		It("should set MetadataCorrupted=True when deletion Job exits with code 4", func(ctx SpecContext) {
			// Description:
			//   Ensure that when deletion Job detects fin.sqlite3 corruption (exit code 4),
			//   the FinBackup is set to MetadataCorrupted=True and the deletion process
			//   is stopped.
			//
			// Arrange:
			//   - Create a full FinBackup, make it StoredToNode and Verified.
			//
			// Act:
			//   - Delete the FinBackup to trigger deletion reconciliation.
			//   - Wait for cleanup Job to be created and make it succeed.
			//   - Wait for deletion Job to be created and make it fail with exit code 4.
			//
			// Assert:
			//   - The FinBackup has MetadataCorrupted=True condition.
			//   - The FinBackup has DeletionTimestamp set.
			//   - The deletion process is stopped.

			// Arrange
			By("creating a full FinBackup")
			finbackup1 := NewFinBackup(workNamespace, utils.GetUniqueName("fb-full-"), pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)
			MakeFinBackupVerified(ctx, finbackup1)

			// Act
			By("deleting the FinBackup to trigger deletion reconciliation")
			Expect(k8sClient.Delete(ctx, finbackup1)).Should(Succeed())

			By("waiting for the cleanup Job to be created")
			cleanupJobKey := client.ObjectKey{Namespace: cephNamespace, Name: cleanupJobName(finbackup1)}
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, cleanupJobKey, &job)).To(Succeed())
			}, "30s", "1s").WithContext(ctx).Should(Succeed())

			By("making the cleanup Job succeed")
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, cleanupJobKey, &job)).To(Succeed())
				makeJobSucceeded(&job)
				g.Expect(k8sClient.Status().Update(ctx, &job)).Should(Succeed())
			}, "5s", "1s").WithContext(ctx).Should(Succeed())

			By("waiting for the deletion Job to be created")
			delJobKey := client.ObjectKey{Namespace: cephNamespace, Name: deletionJobName(finbackup1)}
			Eventually(func(g Gomega, ctx SpecContext) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, delJobKey, &job)).To(Succeed())
			}, "30s", "1s").WithContext(ctx).Should(Succeed())

			By("making the deletion Job fail with exit code 4")
			makeJobFailWithExitCode(ctx, delJobKey.Name, 4)

			// Assert
			By("checking the FinBackup has MetadataCorrupted=True and deletion is stopped")
			Eventually(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.IsMetadataCorrupted()).Should(BeTrue())
				g.Expect(updated.DeletionTimestamp.IsZero()).Should(BeFalse())
			}, "5s", "1s").Should(Succeed())

			By("confirming the deletion process is stopped")
			Consistently(func(g Gomega) {
				var updated finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &updated)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(updated.Finalizers).Should(ContainElement("finbackup.fin.cybozu.io/finalizer"))
			}, "3s", "1s").Should(Succeed())

			By("cleaning up")
			ForceDeleteFinBackupAndWaitForRemoved(ctx, finbackup1)
		})
	})

	Describe("Auto Deletion Feature", func() {
		var pvc *corev1.PersistentVolumeClaim

		BeforeEach(func(ctx SpecContext) {
			By("creating a pair of PVC and PV")
			var pv *corev1.PersistentVolume
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, "pvc-sample", "pv-sample", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())
		})

		AfterEach(func(ctx SpecContext) {
			By("cleaning up PVC and PV")
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		})

		It("should set AutoDeleteCompleted condition even when there is no old FinBackup to delete", func(ctx SpecContext) {
			finbackup1 := NewFinBackup(workNamespace, "fb1-sample", pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup1)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, finbackup1)

			By("making the verification job succeed")
			Eventually(func(g Gomega) {
				jobKey := client.ObjectKey{Namespace: cephNamespace, Name: verificationJobName(finbackup1)}
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, jobKey, &job)).To(Succeed())
				makeJobSucceeded(&job)
				err := k8sClient.Status().Update(ctx, &job)
				g.Expect(err).ShouldNot(HaveOccurred())
			}, "5s", "1s").Should(Succeed())

			By("checking the FinBackup has the condition AutoDeleteCompleted=True")
			Eventually(func(g Gomega) {
				var createdFinBackup finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup1), &createdFinBackup)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(createdFinBackup.IsAutoDeleteCompleted()).Should(BeTrue(), "FinBackup should meet the condition")
			}, "5s", "1s").Should(Succeed())
		})
	})

	// Description:
	//   The backup destination node is missing or disappears.
	//
	// Assert:
	//   - A FinBackup on an existing node records that node's UID in its status.
	//   - A FinBackup naming a node that does not exist is deleted, leaving no snapshot
	//     and no job behind.
	//   - A FinBackup is deleted when its node disappears, together with its running job
	//     and without anyone completing a cleanup job.
	//   - It is deleted whatever state it is in, including metadata marked corrupted and a
	//     backup-target PVC that is gone but recorded in the status.
	//   - One marked corrupted still records the UID, so a node recreated under the same
	//     name can be told apart from the original.
	//   - It is kept while Ceph rejects the snapshot removal, and finalized once Ceph
	//     recovers.
	Describe("a FinBackup whose backup destination node is unavailable", func() {
		var pvc *corev1.PersistentVolumeClaim
		var pv *corev1.PersistentVolume
		var finbackup *finv1.FinBackup
		var node *corev1.Node

		expectFinBackupGone := func(ctx SpecContext, fb *finv1.FinBackup) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				var got finv1.FinBackup
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(fb), &got)
				g.Expect(k8serrors.IsNotFound(err)).To(BeTrue())
			}, "10s", "1s").Should(Succeed())
		}

		BeforeEach(func(ctx SpecContext) {
			node = nil

			By("creating a pair of PVC and PV")
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, "pvc-node-gone", "pv-node-gone", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())
		})

		// The node is removed before the FinBackup so that teardown takes the gone-node
		// path. Leaving the node in place would make the FinBackup wait for a cleanup
		// job that nothing in this suite completes.
		AfterEach(func(ctx SpecContext) {
			if node != nil {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, node))).Should(Succeed())
			}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, finbackup))).Should(Succeed())
			expectFinBackupGone(ctx, finbackup)
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		})

		It("should record the UID of its node", func(ctx SpecContext) {
			node = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-uid-node"}}
			Expect(k8sClient.Create(ctx, node)).Should(Succeed())
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())

			finbackup = NewFinBackup(workNamespace, "fb-node-uid", pvc.Name, pvc.Namespace, node.Name)
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())

			Eventually(func(g Gomega) {
				var got finv1.FinBackup
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup), &got)).To(Succeed())
				g.Expect(got.Status.NodeUID).To(Equal(node.UID))
			}, "10s", "1s").Should(Succeed())
		})

		It("should delete a never-started FinBackup and leave no snapshot or job behind", func(ctx SpecContext) {
			finbackup = NewFinBackup(workNamespace, "fb-missing-node", pvc.Name, pvc.Namespace, "no-such-node")
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())

			expectFinBackupGone(ctx, finbackup)

			Consistently(func(g Gomega) {
				snapshots, err := rbdRepo.ListSnapshots(rbdPoolName, rbdImageName)
				g.Expect(err).ShouldNot(HaveOccurred())
				g.Expect(slices.IndexFunc(snapshots, func(snapshot *model.RBDSnapshot) bool {
					return snapshot.Name == snapshotName(finbackup)
				})).To(Equal(-1))

				var job batchv1.Job
				err = k8sClient.Get(ctx,
					client.ObjectKey{Namespace: cephNamespace, Name: backupJobName(finbackup)}, &job)
				g.Expect(k8serrors.IsNotFound(err)).To(BeTrue())
			}, "3s", "1s").Should(Succeed())
		})

		It("should delete an in-progress backup and its job when the node disappears", func(ctx SpecContext) {
			node = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "retiring-node"}}
			Expect(k8sClient.Create(ctx, node)).Should(Succeed())

			finbackup = NewFinBackup(workNamespace, "fb-retiring", pvc.Name, pvc.Namespace, node.Name)
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())

			backupJobKey := client.ObjectKey{Namespace: cephNamespace, Name: backupJobName(finbackup)}
			Eventually(func(g Gomega) {
				var job batchv1.Job
				g.Expect(k8sClient.Get(ctx, backupJobKey, &job)).To(Succeed())
			}, "10s", "1s").Should(Succeed())

			By("deleting the node")
			Expect(k8sClient.Delete(ctx, node)).Should(Succeed())

			By("checking the FinBackup is removed without anyone completing a job")
			expectFinBackupGone(ctx, finbackup)

			Eventually(func(g Gomega) {
				var job batchv1.Job
				err := k8sClient.Get(ctx, backupJobKey, &job)
				g.Expect(k8serrors.IsNotFound(err)).To(BeTrue())
			}, "10s", "1s").Should(Succeed())
		})

		It("should record the node UID on a FinBackup marked corrupted", func(ctx SpecContext) {
			node = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "corrupt-node-uid-node"}}
			Expect(k8sClient.Create(ctx, node)).Should(Succeed())
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(node), node)).To(Succeed())

			finbackup = NewFinBackup(workNamespace, "fb-corrupt-node-uid", pvc.Name, pvc.Namespace, node.Name)
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())
			Eventually(func(g Gomega) {
				var got finv1.FinBackup
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup), &got)).To(Succeed())
				meta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
					Type:    finv1.BackupConditionMetadataCorrupted,
					Status:  metav1.ConditionTrue,
					Reason:  reasonMetadataCorrupted,
					Message: "Backup metadata corruption detected",
				})
				g.Expect(k8sClient.Status().Update(ctx, &got)).To(Succeed())
			}, "10s", "1s").Should(Succeed())

			Eventually(func(g Gomega) {
				var got finv1.FinBackup
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup), &got)).To(Succeed())
				g.Expect(got.Status.NodeUID).To(Equal(node.UID))
			}, "10s", "1s").Should(Succeed())
		})

		It("should delete a FinBackup whose metadata is marked corrupted", func(ctx SpecContext) {
			node = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "corrupt-node"}}
			Expect(k8sClient.Create(ctx, node)).Should(Succeed())

			finbackup = NewFinBackup(workNamespace, "fb-corrupt", pvc.Name, pvc.Namespace, node.Name)
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())

			Eventually(func(g Gomega) {
				var got finv1.FinBackup
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup), &got)).To(Succeed())
				g.Expect(got.Status.SnapID).NotTo(BeNil())
			}, "10s", "1s").Should(Succeed())

			By("marking the FinBackup as metadata-corrupted")
			Eventually(func(g Gomega) {
				var got finv1.FinBackup
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup), &got)).To(Succeed())
				meta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
					Type:    finv1.BackupConditionMetadataCorrupted,
					Status:  metav1.ConditionTrue,
					Reason:  reasonMetadataCorrupted,
					Message: "Backup metadata corruption detected",
				})
				g.Expect(k8sClient.Status().Update(ctx, &got)).To(Succeed())
			}, "5s", "1s").Should(Succeed())

			By("deleting the node")
			Expect(k8sClient.Delete(ctx, node)).Should(Succeed())

			expectFinBackupGone(ctx, finbackup)
		})

		It("should delete a FinBackup whose backup-target PVC is gone as well", func(ctx SpecContext) {
			node = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "orphan-node"}}
			Expect(k8sClient.Create(ctx, node)).Should(Succeed())

			finbackup = NewFinBackup(workNamespace, "fb-orphan", pvc.Name, pvc.Namespace, node.Name)
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())

			By("waiting for the snapshot to be taken")
			Eventually(func(g Gomega) {
				var got finv1.FinBackup
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup), &got)).To(Succeed())
				g.Expect(got.Status.SnapID).NotTo(BeNil())
			}, "10s", "1s").Should(Succeed())

			By("deleting the backup-target PVC and then the node")
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
			Expect(k8sClient.Delete(ctx, node)).Should(Succeed())

			expectFinBackupGone(ctx, finbackup)
		})

		It("should keep retrying while Ceph rejects the snapshot removal", func(ctx SpecContext) {
			node = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "ceph-down-node"}}
			Expect(k8sClient.Create(ctx, node)).Should(Succeed())

			finbackup = NewFinBackup(workNamespace, "fb-ceph-down", pvc.Name, pvc.Namespace, node.Name)
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())

			By("waiting for the snapshot to be taken")
			Eventually(func(g Gomega) {
				var got finv1.FinBackup
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup), &got)).To(Succeed())
				g.Expect(got.Status.SnapID).NotTo(BeNil())
			}, "10s", "1s").Should(Succeed())

			By("making Ceph unreachable and deleting the node")
			rbdRepo.SetError(errors.New("ceph is unreachable"))
			DeferCleanup(func() { rbdRepo.SetError(nil) })
			Expect(k8sClient.Delete(ctx, node)).Should(Succeed())

			By("checking the FinBackup is kept instead of being finalized")
			Consistently(func(g Gomega) {
				var got finv1.FinBackup
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup), &got)).To(Succeed())
				g.Expect(got.Finalizers).To(ContainElement(FinBackupFinalizerName))
			}, "5s", "1s").Should(Succeed())

			By("checking it is finalized once Ceph recovers")
			rbdRepo.SetError(nil)
			expectFinBackupGone(ctx, finbackup)
		})

		It("should delete a completed backup without a cleanup job when the node disappears",
			func(ctx SpecContext) {
				node = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: goneNodeName}}
				Expect(k8sClient.Create(ctx, node)).Should(Succeed())

				finbackup = NewFinBackup(workNamespace, "fb-gone-node", pvc.Name, pvc.Namespace, node.Name)
				Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())
				MakeFinBackupStoredToNode(ctx, finbackup)
				MakeFinBackupVerified(ctx, finbackup)

				By("deleting the node")
				Expect(k8sClient.Delete(ctx, node)).Should(Succeed())

				By("checking the FinBackup is removed without anyone completing a job")
				expectFinBackupGone(ctx, finbackup)

				By("checking no cleanup or deletion job was left behind")
				for _, name := range []string{cleanupJobName(finbackup), deletionJobName(finbackup)} {
					var job batchv1.Job
					err := k8sClient.Get(ctx, client.ObjectKey{Namespace: cephNamespace, Name: name}, &job)
					Expect(k8serrors.IsNotFound(err)).To(BeTrue(), "job %s should not exist", name)
				}

				By("checking the snapshot is removed")
				Eventually(func(g Gomega) {
					snapshots, err := rbdRepo.ListSnapshots(rbdPoolName, rbdImageName)
					g.Expect(err).ShouldNot(HaveOccurred())
					g.Expect(slices.IndexFunc(snapshots, func(snapshot *model.RBDSnapshot) bool {
						return snapshot.Name == snapshotName(finbackup)
					})).To(Equal(-1))
				}, "5s", "1s").Should(Succeed())
			})
	})
})

var _ = Describe("FinBackup Controller Reconcile Test", Ordered, func() {
	var reconciler *FinBackupReconciler
	var rbdRepo *fake.RBDRepository2

	BeforeEach(func(ctx SpecContext) {
		volumeInfo := &fake.VolumeInfo{
			Namespace: utils.GetUniqueName("ns-"),
			PVCName:   utils.GetUniqueName("pvc-"),
			PVName:    utils.GetUniqueName("pv-"),
			PoolName:  rbdPoolName,
			ImageName: rbdImageName,
		}

		rbdRepo = fake.NewRBDRepository2(volumeInfo.PoolName, volumeInfo.ImageName)
		reconciler = &FinBackupReconciler{
			Client:                  k8sClient,
			Scheme:                  scheme.Scheme,
			cephClusterNamespace:    cephNamespace,
			podImage:                podImage,
			maxPartSize:             &defaultMaxPartSize,
			snapRepo:                rbdRepo,
			imageLocker:             rbdRepo,
			rawImgExpansionUnitSize: 100 * 1 << 20,
		}
	})

	// CSATEST-1620
	// Description:
	//   Confirm that the FinBackup is created with the correct labels and annotations.
	//
	// Arrange:
	//   - Create a pair of PVC and PV.
	//   - Create a FinBackup resource.
	//
	// Act:
	//   - Run FinBackup Controller's Reconcile().
	//
	// Assert:
	//   - Reconcile() does not return an error.
	//   - The FinBackup has the correct labels and annotations.
	Context("when reconciling a full backup", func() {
		var pvc *corev1.PersistentVolumeClaim
		var pv *corev1.PersistentVolume
		var finbackup *finv1.FinBackup

		BeforeAll(func(ctx SpecContext) {
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, "test-pvc-labels", "test-pv-labels", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())

			finbackup = NewFinBackup(workNamespace, "test-full-backup-labels", pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())
		})
		AfterEach(func(ctx SpecContext) {
			controllerutil.RemoveFinalizer(finbackup, "finbackup.fin.cybozu.io/finalizer")
			Expect(k8sClient.Delete(ctx, finbackup)).Should(Succeed())
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		})

		It("should add spec-defined labels and annotations for a full backup", func(ctx SpecContext) {
			_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(finbackup)})
			Expect(err).ShouldNot(HaveOccurred())

			var updated finv1.FinBackup
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup), &updated)).Should(Succeed())
			Expect(updated.GetLabels()).To(HaveKeyWithValue(labelBackupTargetPVCUID, string(pvc.GetUID())))
			Expect(updated.GetAnnotations()).To(HaveKeyWithValue(AnnotationBackupTargetRBDImage, rbdImageName))
			Expect(updated.GetAnnotations()).To(HaveKeyWithValue(annotationRBDPool, rbdPoolName))
		})
	})

	// CSATEST-1607
	// Description:
	//   Prevent backups from being created for PVCs by wrong Fin instances.
	//
	// Arrange:
	//   - Create another storage class for another ceph cluster.
	//   - Create a PVC with the other StorageClass.
	//
	// Act:
	//   - Create a FinBackup targeting a PVC in a different CephCluster
	//
	// Assert:
	//   - The reconciler does not return any errors.
	//   - The reconciler does not create a backup job.
	Context("Prevent backups from being created for PVCs by wrong Fin instances", func() {
		var pvc2 *corev1.PersistentVolumeClaim
		var pv2 *corev1.PersistentVolume
		var finbackup *finv1.FinBackup

		BeforeEach(func(ctx SpecContext) {
			By("creating PVC in the other storage class")
			pvc2, pv2 = NewPVCAndPV(otherSC, otherNamespace, "test-pvc-2", "test-pv-2", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc2)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv2)).Should(Succeed())

			By("creating a FinBackup targeting a PVC in a different CephCluster")
			finbackup = NewFinBackup(workNamespace, "test-fin-backup-1", pvc2.Name, pvc2.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())
		})

		AfterEach(func(ctx SpecContext) {
			Expect(k8sClient.Delete(ctx, finbackup)).Should(Succeed())
			DeletePVCAndPV(ctx, pvc2.Namespace, pvc2.Name)
		})

		It("should neither return an error nor create a backup job during reconciliation", func(ctx SpecContext) {
			By("reconciling the FinBackup")
			_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(finbackup)})
			Expect(err).ShouldNot(HaveOccurred())

			By("checking that no backup job is created")
			ExpectNoJob(ctx, k8sClient, backupJobName(finbackup), cephNamespace)
		})
	})

	It("should keep StoredToNode=True and count the duration once when verification is skipped", func(ctx SpecContext) {
		finmetrics.Register()
		pvc, pv := NewPVCAndPV(normalSC, userNamespace, utils.GetUniqueName("pvc-"), utils.GetUniqueName("pv-"), rbdImageName)
		Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
		Expect(k8sClient.Create(ctx, pv)).Should(Succeed())
		fb := NewFinBackup(workNamespace, utils.GetUniqueName("fb-"), pvc.Name, pvc.Namespace, "test-node")
		fb.SetAnnotations(map[string]string{AnnotationSkipVerify: annotationValueTrue})
		Expect(k8sClient.Create(ctx, fb)).Should(Succeed())
		reconcile := func() {
			GinkgoHelper()
			_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fb)})
			Expect(err).ShouldNot(HaveOccurred())
		}

		By("reconciling until the backup Job is created, and completing it")
		reconcile()
		reconcile()
		var job batchv1.Job
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: cephNamespace, Name: backupJobName(fb)}, &job)).To(Succeed())
		makeJobSucceeded(&job)
		Expect(k8sClient.Status().Update(ctx, &job)).To(Succeed())

		for range 3 {
			reconcile()
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(fb), fb)).To(Succeed())
			Expect(fb.IsStoredToNode()).To(BeTrue())
		}
		Expect(fb.IsVerificationSkipped()).To(BeTrue())
		duration, err := gatherMetric("fin_backup_duration_seconds", pvcLabels(pvc.Namespace, pvc.Name))
		Expect(err).NotTo(HaveOccurred())
		Expect(duration.GetHistogram().GetSampleCount()).To(Equal(uint64(1)))

		ForceDeleteFinBackupAndWaitForRemoved(ctx, fb)
		DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
	})

	It("should not overwrite conditions recorded after the FinBackup was read", func(ctx SpecContext) {
		fb := NewFinBackup(workNamespace, utils.GetUniqueName("fb-"), "pvc-sample", userNamespace, "test-node")
		Expect(k8sClient.Create(ctx, fb)).Should(Succeed())
		stale := fb.DeepCopy()
		condition := func(condType string) metav1.Condition {
			return metav1.Condition{Type: condType, Status: metav1.ConditionTrue, Reason: "Test"}
		}

		_, err := patchFinBackupCondition(ctx, k8sClient, fb, condition(finv1.BackupConditionChecksumMismatched))
		Expect(err).NotTo(HaveOccurred())
		_, err = patchFinBackupCondition(ctx, k8sClient, stale, condition(finv1.BackupConditionVerificationSkipped))
		Expect(err).To(MatchError(k8serrors.IsConflict, "should conflict"))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(fb), fb)).To(Succeed())
		Expect(fb.IsChecksumMismatched()).To(BeTrue())
		Expect(k8sClient.Delete(ctx, fb)).To(Succeed())
	})

	// Description:
	//   Ensure that a FinBackup already marked MetadataCorrupted=True is not
	//   reconciled further: the reconciler must exit early without creating a
	//   backup job.
	//
	// Arrange:
	//   - Create a pair of PVC and PV.
	//   - Create a FinBackup with MetadataCorrupted=True set on its status.
	//
	// Act:
	//   - Run FinBackup Controller's Reconcile().
	//
	// Assert:
	//   - The reconciler does not return any errors.
	//   - The reconciler does not create a backup job.
	Context("Prevent reconciliation of a FinBackup with MetadataCorrupted=True", func() {
		var pvc *corev1.PersistentVolumeClaim
		var pv *corev1.PersistentVolume
		var finbackup *finv1.FinBackup

		BeforeEach(func(ctx SpecContext) {
			By("creating a pair of PVC and PV")
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, "test-pvc-corrupted", "test-pv-corrupted", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())

			By("creating a FinBackup with MetadataCorrupted=True")
			finbackup = NewFinBackup(workNamespace, "test-fin-backup-corrupted", pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())
			finbackup.Status.Conditions = append(finbackup.Status.Conditions, metav1.Condition{
				Type:               finv1.BackupConditionMetadataCorrupted,
				Status:             metav1.ConditionTrue,
				Reason:             reasonMetadataCorrupted,
				Message:            "fin.sqlite3 corruption detected",
				LastTransitionTime: metav1.Now(),
			})
			Expect(k8sClient.Status().Update(ctx, finbackup)).Should(Succeed())
		})

		AfterEach(func(ctx SpecContext) {
			Expect(k8sClient.Delete(ctx, finbackup)).Should(Succeed())
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		})

		It("should neither return an error nor create a backup job during reconciliation", func(ctx SpecContext) {
			By("reconciling the FinBackup")
			_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(finbackup)})
			Expect(err).ShouldNot(HaveOccurred())

			By("checking that no backup job is created")
			ExpectNoJob(ctx, k8sClient, backupJobName(finbackup), cephNamespace)
		})
	})

	// CSATEST-1629
	// Description:
	//	Prevent backups from being created for non-Ceph PVCs.
	//
	// Arrange:
	//   - Create a StorageClass with a non-Ceph provisioner.
	//   - Create a PVC using that non-Ceph StorageClass.
	//
	// Act:
	//   - Create a FinBackup targeting the non-Ceph PVC.
	//
	// Assert:
	//   - The reconciler does not return any errors.
	//   - The reconciler does not create a backup job.
	Context("Prevent backups from being created for non-Ceph PVCs", func() {
		var nonCephStorageClass *storagev1.StorageClass
		var pvc2 *corev1.PersistentVolumeClaim
		var pv2 *corev1.PersistentVolume
		var finbackup *finv1.FinBackup

		BeforeEach(func(ctx SpecContext) {
			By("creating another namespace for non-Ceph tests")
			nonCephNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "test-namespace-non-ceph"}}
			Expect(k8sClient.Create(ctx, nonCephNamespace)).Should(Succeed())

			By("creating a non-Ceph StorageClass")
			nonCephStorageClass = &storagev1.StorageClass{
				ObjectMeta:  metav1.ObjectMeta{Name: "non-ceph"},
				Provisioner: "non-ceph-provisioner.csi.com",
			}
			Expect(k8sClient.Create(ctx, nonCephStorageClass)).Should(Succeed())

			By("creating a PVC in the non-Ceph StorageClass")
			pvc2, pv2 = NewPVCAndPV(nonCephStorageClass, nonCephNamespace.Name, "test-pvc-2", "test-pv-2", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc2)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv2)).Should(Succeed())

			By("creating a FinBackup targeting the non-Ceph PVC")
			finbackup = NewFinBackup(workNamespace, "test-fin-backup-1", pvc2.Name, pvc2.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())
		})

		AfterEach(func(ctx SpecContext) {
			Expect(k8sClient.Delete(ctx, finbackup)).Should(Succeed())
			DeletePVCAndPV(ctx, pvc2.Namespace, pvc2.Name)
			Expect(k8sClient.Delete(ctx, nonCephStorageClass)).Should(Succeed())
		})

		It("should neither return an error nor create a backup job during reconciliation", func(ctx SpecContext) {
			By("reconciling the FinBackup")
			_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(finbackup)})
			Expect(err).ShouldNot(HaveOccurred())

			By("checking that no backup job is created")
			ExpectNoJob(ctx, k8sClient, backupJobName(finbackup), cephNamespace)
		})
	})

	// CSATEST-1628
	// Description:
	//  Do not create backup job when a FinBackup with a SnapID is created.
	//
	// Arrange:
	//   - Create a pair of PVC and PV
	//   - Create a FinBackup with a SnapID.
	//
	// Act:
	//   - Run FinBackup Controller's Reconcile().
	//
	// Assert:
	//   - Reconcile() does not return an error.
	//   - No backup job is created.
	Context("when reconciling a deleted FinBackup without SnapID", Ordered, func() {
		var pvc *corev1.PersistentVolumeClaim
		var pv *corev1.PersistentVolume
		var finbackup *finv1.FinBackup
		BeforeAll(func(ctx SpecContext) {
			By("creating a pair of PVC and PV")
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, "test-pvc-snapid", "test-pv-snapid", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())

			By("creating a FinBackup with a SnapID")
			finbackup = NewFinBackup(workNamespace, "test-finbackup-snapid", pvc.Name, pvc.Namespace, "test-node")
			finbackup.Status.SnapID = ptr.To(1)
			Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())
		})
		AfterAll(func(ctx SpecContext) {
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		})

		It("should neither return an error nor create a backup job during reconciliation", func(ctx SpecContext) {
			By("reconciling the FinBackup")
			_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(finbackup)})
			Expect(err).ShouldNot(HaveOccurred())

			By("checking that no backup job is created")
			ExpectNoJob(ctx, k8sClient, backupJobName(finbackup), cephNamespace)
		})

		// CSATEST-1626
		// Description:
		//  Do not create any cleanup or deletion jobs when a FinBackup without SnapID is deleted
		//
		// Arrange:
		//   - Create a PVC and PV.
		//   - Create a FinBackup resource and set a deletion timestamp.
		//   - Remove the SnapID from the FinBackup.
		//
		// Act:
		//   - Run FinBackup Controller's Reconcile().
		//
		// Assert:
		//   - Reconcile() does not return an error.
		//   - No cleanup or deletion jobs are created.
		When("the FinBackup is deleted without SnapID", func() {
			BeforeAll(func(ctx SpecContext) {
				// This FinBackup has a SnapID in the BeforeAll of the parent Context.
				// To simulate the condition where a FinBackup without SnapID is deleted,
				// we remove the SnapID here and add a deletion timestamp.
				By("removing SnapID from the FinBackup")
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup), finbackup)).Should(Succeed())
				finbackup.Status.SnapID = nil
				Expect(k8sClient.Status().Update(ctx, finbackup)).Should(Succeed())
				By("adding a deletion timestamp")
				Expect(k8sClient.Delete(ctx, finbackup)).Should(Succeed())
			})

			It("should not create any cleanup or deletion jobs", func(ctx SpecContext) {
				By("reconciling the FinBackup after removing SnapID and adding the deletion timestamp")
				_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(finbackup)})
				Expect(err).ShouldNot(HaveOccurred())

				By("checking that the FinBackup is deleted")
				err = k8sClient.Get(ctx, client.ObjectKeyFromObject(finbackup), finbackup)
				Expect(err).Should(HaveOccurred())
				Expect(err).To(MatchError(k8serrors.IsNotFound, "should not find the FinBackup"))

				By("checking that no cleanup or deletion jobs are created")
				ExpectNoJob(ctx, k8sClient, cleanupJobName(finbackup), cephNamespace)
				ExpectNoJob(ctx, k8sClient, deletionJobName(finbackup), cephNamespace)
			})
		})
	})

	// CSATEST-1612
	// Description:
	//   Do not create a backup when the PVC UID recorded by FinBackup differs
	//   from the UID of the actual backup-target PVC.
	//
	// Arrange:
	//   - A backup-target PVC.
	//   - A FinBackup corresponding to the backup-target PVC.
	//
	// Act:
	//   1. Change the FinBackup label "fin.cybozu.io/backup-target-pvc-uid"
	//      to a different UID and run Reconcile().
	//   2. Change the PVC UID embedded in FinBackup.status.pvcManifest
	//      and run Reconcile().
	//
	// Assert:
	//   - Reconcile() returns an error.
	//   - No backup job is created.
	Context("Prevent backup when PVC UID differs", func() {
		var pvc *corev1.PersistentVolumeClaim
		var pv *corev1.PersistentVolume

		BeforeAll(func(ctx SpecContext) {
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, "test-pvc-uid", "test-pv-uid", rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())

			var ppvc corev1.PersistentVolumeClaim
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pvc), &ppvc)).Should(Succeed())
		})
		AfterAll(func(ctx SpecContext) {
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		})

		When("The label in FinBackup differs the PVC UID", func() {
			var finbackup *finv1.FinBackup
			BeforeEach(func(ctx SpecContext) {
				finbackup = NewFinBackup(workNamespace, "test-fin-backup-uid-1", pvc.Name, pvc.Namespace, "test-node")
				Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())
				finbackup.Status.SnapID = ptr.To(1)
				finbackup.Labels = map[string]string{labelBackupTargetPVCUID: "invalid-uid"}
				Expect(k8sClient.Status().Update(ctx, finbackup)).Should(Succeed())
			})
			AfterEach(func(ctx SpecContext) {
				controllerutil.RemoveFinalizer(finbackup, "finbackup.fin.cybozu.io/finalizer")
				Expect(k8sClient.Delete(ctx, finbackup)).Should(Succeed())
			})

			It("should return an error and not create a backup job during reconciliation", func(ctx SpecContext) {
				By("reconciling the FinBackup")
				_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(finbackup)})
				Expect(err).Should(HaveOccurred())
				Expect(err).Should(MatchError(ContainSubstring("backup target PVC UID does not match (inLabel=")))

				By("checking that no backup job is created")
				ExpectNoJob(ctx, k8sClient, backupJobName(finbackup), cephNamespace)
			})
		})

		When("The UID in status.pvcManifest differs from the PVC UID", func() {
			var finbackup *finv1.FinBackup
			BeforeEach(func(ctx SpecContext) {
				finbackup = NewFinBackup(workNamespace, "test-fin-backup-uid-2", pvc.Name, pvc.Namespace, "test-node")
				finbackup.Labels = map[string]string{labelBackupTargetPVCUID: string(pvc.GetUID())}
				Expect(k8sClient.Create(ctx, finbackup)).Should(Succeed())
				finbackup.Status.SnapID = ptr.To(1)
				finbackup.Status.PVCManifest = `{"metadata":{"uid":"invalid-uid"}}`
				Expect(k8sClient.Status().Update(ctx, finbackup)).Should(Succeed())

			})
			AfterEach(func(ctx SpecContext) {
				controllerutil.RemoveFinalizer(finbackup, "finbackup.fin.cybozu.io/finalizer")
				Expect(k8sClient.Delete(ctx, finbackup)).Should(Succeed())
			})

			It("should return an error and not create a backup job during reconciliation", func(ctx SpecContext) {
				By("reconciling the FinBackup")
				_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(finbackup)})
				Expect(err).Should(HaveOccurred())
				Expect(err).Should(MatchError(ContainSubstring("backup target PVC UID does not match (inStatus=")))

				By("checking that no backup job is created")
				ExpectNoJob(ctx, k8sClient, backupJobName(finbackup), cephNamespace)
			})
		})
	})

	Context("Automatic deletion feature for FinBackup", func() {
		var oldFinBackup *finv1.FinBackup
		var finBackup *finv1.FinBackup
		var pvc *corev1.PersistentVolumeClaim
		var pv *corev1.PersistentVolume
		var imgName = "image-for-cleanup"
		var labels map[string]string

		var newFinBackup = func(
			ctx context.Context,
			name, node string,
			labels map[string]string,
			snapID int,
		) *finv1.FinBackup {
			fb := NewFinBackup(workNamespace, name, pvc.Name, pvc.Namespace, node)
			fb.Labels = labels
			Expect(k8sClient.Create(ctx, fb)).Should(Succeed())
			fb.Status.SnapID = ptr.To(snapID)
			Expect(k8sClient.Status().Update(ctx, fb)).Should(Succeed())
			return fb
		}

		BeforeEach(func(ctx SpecContext) {
			pvc, pv = NewPVCAndPV(normalSC, userNamespace, "test-pvc-cleanup", "test-pv-cleanup", imgName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())

			labels = map[string]string{labelBackupTargetPVCUID: string(pvc.GetUID())}

			oldFinBackup = NewFinBackup(workNamespace, "old-finbackup", pvc.Name, pvc.Namespace, "test-node")
			oldFinBackup.Labels = labels
			Expect(k8sClient.Create(ctx, oldFinBackup)).Should(Succeed())
			oldFinBackup.Status.SnapID = ptr.To(1)
			Expect(k8sClient.Status().Update(ctx, oldFinBackup)).Should(Succeed())
		})

		AfterEach(func(ctx SpecContext) {
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
			Expect(k8sClient.Delete(ctx, finBackup)).Should(Succeed())
			_ = k8sClient.Delete(ctx, oldFinBackup)
		})

		// Description:
		//   Delete the single older FinBackup targeting the same PVC.
		//
		// Preconditions:
		//   - A backup-target PVC and PV exist.
		//   - One older FinBackup is labeled with the backup-target PVC UID.
		//
		// Arrange:
		//   - Create a newer FinBackup with the backup-target PVC UID label.
		//
		// Act:
		//   - Call deleteOldFinBackup().
		//
		// Assert:
		//   - deleteOldFinBackup() returns no error.
		//   - The older FinBackup is deleted.
		It("should delete the older FinBackup targeting the same PVC", func(ctx SpecContext) {
			By("creating the newer FinBackup")
			finBackup = newFinBackup(ctx, "finbackup-test", "test-node", labels, 2)

			By("calling deleteOldFinBackup()")
			err := reconciler.deleteOldFinBackup(ctx, finBackup, pvc)
			Expect(err).ShouldNot(HaveOccurred())

			By("verifying the AutoDeleteCompleted condition is true")
			Eventually(func(g Gomega, ctx SpecContext) {
				var updated finv1.FinBackup
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(finBackup), &updated)).To(Succeed())
				g.Expect(updated.IsAutoDeleteCompleted()).To(BeTrue())
			}, "5s", "1s").WithContext(ctx).Should(Succeed())

			By("verifying the older FinBackup is deleted")
			var fb finv1.FinBackup
			err = k8sClient.Get(ctx, client.ObjectKeyFromObject(oldFinBackup), &fb)
			Expect(err).To(MatchError(k8serrors.IsNotFound, "should not find the older FinBackup"))
		})

		// Description:
		//   Return an error and retain all older FinBackups if more than one exists on the same node.
		//
		// Preconditions:
		//   - A backup-target PVC and PV exist.
		//   - One older FinBackup is labeled with backup-target PVC UID.
		//
		// Arrange:
		//   - Create a second older FinBackup with the same labels on the same node.
		//   - Create a newer FinBackup with a larger SnapID on the same node.
		//
		// Act:
		//   - Call deleteOldFinBackup().
		//
		// Assert:
		//   - deleteOldFinBackup() returns an error indicating only one older FinBackup is allowed.
		//   - Both older FinBackups exist.
		It("should return an error when more than one older FinBackup exists on the same node", func(ctx SpecContext) {
			By("creating the second older FinBackup")
			oldFinBackup2 := newFinBackup(ctx, "older-finbackup-test-2", "test-node", labels, 2)

			By("creating the newer FinBackup")
			finBackup = newFinBackup(ctx, "finbackup-test", "test-node", labels, 3)

			By("calling deleteOldFinBackup()")
			err := reconciler.deleteOldFinBackup(ctx, finBackup, pvc)
			Expect(err).To(MatchError(ContainSubstring("only one older FinBackup is allowed")))

			By("verifying both older FinBackups exist")
			var fb finv1.FinBackup
			err = k8sClient.Get(ctx, client.ObjectKeyFromObject(oldFinBackup), &fb)
			Expect(err).ShouldNot(HaveOccurred())

			err = k8sClient.Get(ctx, client.ObjectKeyFromObject(oldFinBackup2), &fb)
			Expect(err).ShouldNot(HaveOccurred())

			// Cleanup the additionally created older FinBackup
			Expect(k8sClient.Delete(ctx, oldFinBackup2)).Should(Succeed())
		})

		// Description:
		//   Delete the older FinBackup that resides on a different node.
		//
		// Preconditions:
		//   - A backup-target PVC and PV exist.
		//   - One older FinBackup is labeled with the backup-target PVC UID.
		//
		// Arrange:
		//   - Create a newer FinBackup on a different node.
		//
		// Act:
		//   - Call deleteOldFinBackup().
		//
		// Assert:
		//   - deleteOldFinBackup() returns no error.
		//   - The older FinBackup on the different node is deleted.
		It("should delete the older FinBackup on a different node", func(ctx SpecContext) {
			By("creating the newer FinBackup on a different node")
			finBackup = newFinBackup(ctx, "finbackup-test", "different-node", labels, 2)

			By("calling deleteOldFinBackup()")
			err := reconciler.deleteOldFinBackup(ctx, finBackup, pvc)
			Expect(err).ShouldNot(HaveOccurred())

			By("verifying the older FinBackup on the different node is deleted")
			var fb finv1.FinBackup
			err = k8sClient.Get(ctx, client.ObjectKeyFromObject(oldFinBackup), &fb)
			Expect(k8serrors.IsNotFound(err)).To(BeTrue())
		})

	})
})

var _ = Describe("FinBackup Controller Unit Tests", Ordered, func() {
	Context("lockVolume", func() {
		var reconciler *FinBackupReconciler
		var rbdRepo *fake.RBDRepository2

		lock := func(poolName, imageName, lockID string, rbdErr error) (bool, error) {
			rbdRepo.SetError(rbdErr)
			defer rbdRepo.SetError(nil)

			locked, err := reconciler.lockVolume(poolName, imageName, lockID)
			if err != nil {
				return locked, err
			}
			// Check if the lock with lockID exists
			locks, err := rbdRepo.LockLs(poolName, imageName)
			if err != nil {
				return locked, err
			}
			lockExists := false
			for _, lock := range locks {
				if lock.LockID == lockID {
					lockExists = true
					break
				}
			}
			Expect(locked).To(Equal(lockExists))
			return locked, nil
		}

		It("setup", func(ctx SpecContext) {
			volumeInfo := &fake.VolumeInfo{
				Namespace: utils.GetUniqueName("ns-"),
				PVCName:   utils.GetUniqueName("pvc-"),
				PVName:    utils.GetUniqueName("pv-"),
				PoolName:  rbdPoolName,
				ImageName: rbdImageName,
			}
			rbdRepo = fake.NewRBDRepository2(volumeInfo.PoolName, volumeInfo.ImageName)

			mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme.Scheme})
			Expect(err).ToNot(HaveOccurred())
			reconciler = &FinBackupReconciler{
				Client:                  mgr.GetClient(),
				Scheme:                  mgr.GetScheme(),
				cephClusterNamespace:    cephNamespace,
				podImage:                podImage,
				maxPartSize:             &defaultMaxPartSize,
				snapRepo:                rbdRepo,
				imageLocker:             rbdRepo,
				rawImgExpansionUnitSize: 100 * 1 << 20,
			}
		})

		It("lock a volume successfully", func() {
			locked, err := lock("pool", "image1", "lock1", nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeTrue())
		})
		It("lock a volume that is already locked by the same lockID", func() {
			locked, err := lock("pool", "image1", "lock1", nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeTrue())
		})
		It("fail to lock a volume that is already locked by a different lockID", func() {
			locked, err := lock("pool", "image1", "lock2", nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeFalse())
		})
		It("lock a different volume successfully", func() {
			locked, err := lock("pool", "image2", "lock1", nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeTrue())
		})
		It("error when rbd lock ls fails", func() {
			locked, err := lock("pool", "image1", "lock1", errors.New("rbd lock ls error"))
			Expect(err).To(HaveOccurred())
			Expect(locked).To(BeFalse())
		})
	})

	Context("unlockVolume", func() {
		var reconciler *FinBackupReconciler
		var rbdRepo *fake.RBDRepository2

		It("setup", func(ctx SpecContext) {
			volumeInfo := &fake.VolumeInfo{
				Namespace: utils.GetUniqueName("ns-"),
				PVCName:   utils.GetUniqueName("pvc-"),
				PVName:    utils.GetUniqueName("pv-"),
				PoolName:  rbdPoolName,
				ImageName: rbdImageName,
			}
			rbdRepo = fake.NewRBDRepository2(volumeInfo.PoolName, volumeInfo.ImageName)

			mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme.Scheme})
			Expect(err).ToNot(HaveOccurred())
			reconciler = &FinBackupReconciler{
				Client:                  mgr.GetClient(),
				Scheme:                  mgr.GetScheme(),
				cephClusterNamespace:    cephNamespace,
				podImage:                podImage,
				maxPartSize:             &defaultMaxPartSize,
				snapRepo:                rbdRepo,
				imageLocker:             rbdRepo,
				rawImgExpansionUnitSize: 100 * 1 << 20,
			}
		})

		It("locks a volume", func(ctx SpecContext) {
			locked, err := reconciler.lockVolume("pool", "image", "lock1")
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeTrue())
		})

		DescribeTable("", func(
			ctx SpecContext,
			poolName, imageName, lockID string, rbdErr error,
			expectErr bool,
		) {
			rbdRepo.SetError(rbdErr)
			defer rbdRepo.SetError(nil)

			err := reconciler.unlockVolume(poolName, imageName, lockID)
			if expectErr {
				Expect(err).To(HaveOccurred())
			} else {
				Expect(err).NotTo(HaveOccurred())
			}
			// Check if the lock is removed
			locks, err := rbdRepo.LockLs(poolName, imageName)
			if expectErr {
				Expect(err).To(HaveOccurred())
			} else {
				Expect(err).NotTo(HaveOccurred())
				for _, l := range locks {
					Expect(l.LockID).NotTo(Equal(lockID))
				}
			}
		},
			Entry("unlock a volume successfully",
				"pool", "image", "lock1", nil,
				false),
			Entry("unlock the same volume again (no-op)",
				"pool", "image", "lock1", nil,
				false),
			Entry("error when rbd unlock fails",
				"pool", "image", "lock1", errors.New("rbd unlock error"),
				true),
		)
	})
})

// CSATEST-1627
// Description:
//
//	Do not proceed reconciliation until all FinBackups
//	for the backup target PVC satisfy the preconditions.
//
// Arrange
//   - The FinBackup resource that is the subject of reconciliation
//   - For each test case, prepare an appropriate FinBackupList
//
// Act
//   - Run snapIDPreconditionSatisfied
//
// Assert
//   - If only self is present in the list, returns true.
//   - If another backup has a nil SnapID, returns false (nil SnapID blocks reconciliation).
//   - For Finbackups with a smaller SnapID:
//     . On a different node, returns true.
//     . On the same node but is being deleted, returns true.
//     . On the same node, not ready and is not being deleted, returns false.
//     . On the same node, two Finbackups exists, returns false.
//   - If a larger SnapID exists, returns true.
func Test_snapIDPreconditionSatisfied(t *testing.T) {
	deletionTimestamp := metav1.Now()
	createFinBackup := func(
		uid string, snapID int, node string, ready bool, deletionTimestamp *metav1.Time,
	) *finv1.FinBackup {
		fb := &finv1.FinBackup{
			ObjectMeta: metav1.ObjectMeta{
				UID:               types.UID(uid),
				DeletionTimestamp: deletionTimestamp,
			},
			Spec: finv1.FinBackupSpec{
				Node: node,
			},
		}
		if snapID > 0 {
			fb.Status.SnapID = ptr.To(snapID)
		}
		if ready {
			fb.Status.Conditions = []metav1.Condition{
				{
					Type:   finv1.BackupConditionStoredToNode,
					Status: metav1.ConditionTrue,
				},
				{
					Type:   finv1.BackupConditionVerified,
					Status: metav1.ConditionTrue,
				},
			}
		}
		return fb
	}

	tests := []struct {
		name            string
		backup          *finv1.FinBackup
		otherFinBackups []finv1.FinBackup
		wantErr         bool
	}{
		{
			name:   "another FinBackup with nil SnapID",
			backup: createFinBackup("new-backup", 2, "node1", true, nil),
			otherFinBackups: []finv1.FinBackup{
				*createFinBackup("backup", 0, "node1", true, nil),
			},
			wantErr: true,
		},
		{
			name:   "another FinBackup in different node",
			backup: createFinBackup("new-backup", 3, "node1", true, nil),
			otherFinBackups: []finv1.FinBackup{
				*createFinBackup("backup", 2, "node1", true, nil),
				*createFinBackup("other-backup", 1, "node2", true, nil),
			},
			wantErr: true,
		},
		{
			name:   "only FinBackup in different node",
			backup: createFinBackup("new-backup", 2, "node1", true, nil),
			otherFinBackups: []finv1.FinBackup{
				*createFinBackup("other-backup", 1, "node2", true, nil),
			},
			wantErr: false,
		},
		{
			name:   "another FinBackup is deleted",
			backup: createFinBackup("new-backup", 2, "node1", true, nil),
			otherFinBackups: []finv1.FinBackup{
				*createFinBackup("backup-1", 1, "node1", false, &deletionTimestamp),
			},
			wantErr: false,
		},
		{
			name:   "another FinBackup is not ready",
			backup: createFinBackup("new-backup", 3, "node1", true, nil),
			otherFinBackups: []finv1.FinBackup{
				*createFinBackup("backup-2", 2, "node1", true, nil),
				*createFinBackup("backup-1", 1, "node1", false, nil),
			},
			wantErr: true,
		},
		{
			name:   "another FinBackup has a larger SnapID",
			backup: createFinBackup("new-backup", 3, "node1", true, nil),
			otherFinBackups: []finv1.FinBackup{
				*createFinBackup("larger-backup", 4, "node1", true, nil),
			},
			wantErr: false,
		},
		{
			name:   "two smaller SnapIDs",
			backup: createFinBackup("new-backup", 3, "node1", false, nil),
			otherFinBackups: []finv1.FinBackup{
				*createFinBackup("backup", 1, "node1", true, nil),
				*createFinBackup("other", 2, "node1", true, nil),
			},
			wantErr: true,
		},
		{
			name:   "two smaller SnapIDs one being deleted",
			backup: createFinBackup("new-backup", 3, "node1", false, nil),
			otherFinBackups: []finv1.FinBackup{
				*createFinBackup("backup", 1, "node1", true, &deletionTimestamp),
				*createFinBackup("other", 2, "node1", true, nil),
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotErr := snapIDPreconditionSatisfied(tt.backup, tt.otherFinBackups)
			if gotErr != nil {
				if !tt.wantErr {
					t.Errorf("snapIDPreconditionSatisfied() failed: %v", gotErr)
				}
				return
			}
			if tt.wantErr {
				t.Fatal("snapIDPreconditionSatisfied() succeeded unexpectedly")
			}
		})
	}
}

func gatherMetric(name string, labelSubset map[string]string) (*dto.Metric, error) {
	families, err := crtlmetrics.Registry.Gather()
	if err != nil {
		return nil, err
	}
	for _, mf := range families {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := make(map[string]string)
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			matched := true
			for k, v := range labelSubset {
				if got, ok := labels[k]; !ok || got != v {
					matched = false
					break
				}
			}
			if matched {
				return m, nil
			}
		}
	}
	return nil, errMetricNotFound
}

func gatherGauge(name string, labelSubset map[string]string) (float64, error) {
	m, err := gatherMetric(name, labelSubset)
	if err != nil {
		return 0, err
	}
	return m.GetGauge().GetValue(), nil
}

func pvcLabels(pvcNamespace, pvcName string) map[string]string {
	return map[string]string{"pvc_namespace": pvcNamespace, "pvc": pvcName}
}

func gatherBackupCreateStatus(pvcNamespace, pvcName, kind string) (float64, error) {
	labels := pvcLabels(pvcNamespace, pvcName)
	labels["backup_create_kind"] = kind
	return gatherGauge("fin_backup_create_status", labels)
}

//nolint:unparam // kind parameter will be used not only for "full" but also "incremental" in the future.
func waitFinBackupCreateStatus(pvcNamespace, pvcName, kind string, expected float64) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		value, err := gatherBackupCreateStatus(pvcNamespace, pvcName, kind)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(value).To(Equal(expected))
	}, "5s", "0.1s").Should(Succeed())
}

var _ = Describe("fin_backup_create_status metric", Ordered, func() {
	var rbdRepo *fake.RBDRepository2
	var stopFunc context.CancelFunc

	startController := func() context.CancelFunc {
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme: scheme.Scheme,
			Metrics: metricsserver.Options{
				BindAddress: "0",
			},
			Controller: configv1.Controller{
				SkipNameValidation: ptr.To(true),
			},
		})
		Expect(err).ToNot(HaveOccurred())
		reconciler := &FinBackupReconciler{
			Client:                  mgr.GetClient(),
			Scheme:                  mgr.GetScheme(),
			cephClusterNamespace:    cephNamespace,
			podImage:                podImage,
			maxPartSize:             &defaultMaxPartSize,
			snapRepo:                rbdRepo,
			imageLocker:             rbdRepo,
			rawImgExpansionUnitSize: 100 * 1 << 20,
			rawChecksumChunkSize:    testRawChecksumChunkSize,
			diffChecksumChunkSize:   testDiffChecksumChunkSize,
		}
		err = reconciler.SetupWithManager(mgr)
		Expect(err).ToNot(HaveOccurred())

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			defer GinkgoRecover()
			err := mgr.Start(ctx)
			Expect(err).ToNot(HaveOccurred(), "failed to run controller")
		}()
		return cancel
	}

	BeforeAll(func(ctx SpecContext) {
		finmetrics.Register()
		rbdRepo = fake.NewRBDRepository2(rbdPoolName, rbdImageName)
		stopFunc = startController()
	})

	AfterAll(func() {
		stopFunc()
	})

	var pvc *corev1.PersistentVolumeClaim
	var pv *corev1.PersistentVolume
	var fb *finv1.FinBackup

	BeforeEach(func(ctx SpecContext) {
		By("creating a PVC and PV")
		pvc, pv = NewPVCAndPV(normalSC, userNamespace, utils.GetUniqueName("pvc-"), utils.GetUniqueName("pv-"), rbdImageName)
		Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
		Expect(k8sClient.Create(ctx, pv)).Should(Succeed())

		By("creating a FinBackup")
		fb = NewFinBackup(workNamespace, utils.GetUniqueName("fb-"), pvc.Name, pvc.Namespace, "test-node")
		Expect(k8sClient.Create(ctx, fb)).Should(Succeed())

		By("waiting for the fin_backup_create_status metric to be set 1")
		waitFinBackupCreateStatus(pvc.Namespace, pvc.Name, "full", 1.0)
	})

	It("should set fin_backup_create_status during backup", func(ctx SpecContext) {
		By("making the FinBackup stored to node")
		MakeFinBackupStoredToNode(ctx, fb)

		By("checking the fin_backup_create_status metric remains 1")
		Consistently(func(g Gomega) {
			value, err := gatherBackupCreateStatus(pvc.Namespace, pvc.Name, "full")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(value).To(Equal(1.0))
		}, "1s", "0.1s").Should(Succeed())

		By("making the FinBackup verified")
		MakeFinBackupVerified(ctx, fb)

		By("waiting for the fin_backup_create_status metric to be set 0")
		waitFinBackupCreateStatus(pvc.Namespace, pvc.Name, "full", 0.0)
	})

	It("should set fin_backup_create_status to 0 when backup deleted", func(ctx SpecContext) {
		By("deleting the FinBackup")
		Expect(k8sClient.Delete(ctx, fb)).Should(Succeed())

		By("waiting for the fin_backup_create_status metric to be set 0")
		waitFinBackupCreateStatus(pvc.Namespace, pvc.Name, "full", 0.0)
	})

	It("should set fin_backup_create_status to 0 when verification skipped", func(ctx SpecContext) {
		By("annotate the FinBackup to skip verification")
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(fb), fb)).Should(Succeed())
			fb.SetAnnotations(map[string]string{
				AnnotationSkipVerify: annotationValueTrue,
			})
			g.Expect(k8sClient.Update(ctx, fb)).Should(Succeed())
		}, "1s", "0.1s").Should(Succeed())

		By("checking the fin_backup_create_status metric remains 1")
		Consistently(func(g Gomega) {
			value, err := gatherBackupCreateStatus(pvc.Namespace, pvc.Name, "full")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(value).To(Equal(1.0))
		}, "1s", "0.1s").Should(Succeed())

		By("making the FinBackup stored to node")
		MakeFinBackupStoredToNode(ctx, fb)

		By("waiting for the fin_backup_create_status metric to be set 0")
		waitFinBackupCreateStatus(pvc.Namespace, pvc.Name, "full", 0.0)
	})

	It("should restore fin_backup_create_status after controller restart", func(ctx SpecContext) {
		By("completing the FinBackup")
		MakeFinBackupStoredToNode(ctx, fb)
		MakeFinBackupVerified(ctx, fb)

		By("waiting for the fin_backup_create_status metric to be updated")
		Eventually(func(g Gomega) {
			value, err := gatherBackupCreateStatus(pvc.Namespace, pvc.Name, "full")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(value).To(Equal(0.0))
		}, "1s", "0.1s").Should(Succeed())

		By("stopping the controller")
		stopFunc()

		By("setting a sentinel value to simulate stale metrics after process restart")
		gaugeVec := finmetrics.BackupCreateStatusMetricForTest()
		gaugeVec.Reset()
		_, err := gatherBackupCreateStatus(pvc.Namespace, pvc.Name, "full")
		Expect(err).To(MatchError(errMetricNotFound))

		By("starting a new controller")
		stopFunc = startController()

		By("verifying the controller recomputes the metric from object state")
		Eventually(func(g Gomega) {
			value, err := gatherBackupCreateStatus(pvc.Namespace, pvc.Name, "full")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(value).To(Equal(0.0))
		}, "1s", "0.1s").Should(Succeed())
	})
})

var _ = Describe("fin_backup_status_condition metric", Ordered, func() {
	var stopFunc context.CancelFunc

	BeforeAll(func(ctx SpecContext) {
		finmetrics.Register()
		rbdRepo := fake.NewRBDRepository2(rbdPoolName, rbdImageName)
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:     scheme.Scheme,
			Metrics:    metricsserver.Options{BindAddress: "0"},
			Controller: configv1.Controller{SkipNameValidation: ptr.To(true)},
		})
		Expect(err).ToNot(HaveOccurred())
		reconciler := &FinBackupReconciler{
			Client:                  mgr.GetClient(),
			Scheme:                  mgr.GetScheme(),
			cephClusterNamespace:    cephNamespace,
			podImage:                podImage,
			maxPartSize:             &defaultMaxPartSize,
			snapRepo:                rbdRepo,
			imageLocker:             rbdRepo,
			rawImgExpansionUnitSize: 100 * 1 << 20,
			rawChecksumChunkSize:    testRawChecksumChunkSize,
			diffChecksumChunkSize:   testDiffChecksumChunkSize,
		}
		Expect(reconciler.SetupWithManager(mgr)).To(Succeed())

		mgrCtx, cancel := context.WithCancel(context.Background())
		stopFunc = cancel
		go func() {
			defer GinkgoRecover()
			Expect(mgr.Start(mgrCtx)).To(Succeed(), "failed to run controller")
		}()
	})

	AfterAll(func() {
		stopFunc()
	})

	seriesOf := func(fb *finv1.FinBackup) map[string]string {
		return map[string]string{
			"ceph_namespace": cephNamespace,
			"namespace":      fb.Namespace,
			"finbackup":      fb.Name,
		}
	}

	Context("of a FinBackup managed by this instance", func() {
		var fb *finv1.FinBackup

		waitCondition := func(condition string, status metav1.ConditionStatus) {
			GinkgoHelper()
			labels := seriesOf(fb)
			labels["condition"] = condition
			labels["status"] = string(status)
			Eventually(func(g Gomega) {
				value, err := gatherGauge("fin_backup_status_condition", labels)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(value).To(Equal(1.0))
			}, "5s", "0.1s").Should(Succeed())
		}

		BeforeEach(func(ctx SpecContext) {
			pvc, pv := NewPVCAndPV(normalSC, userNamespace, utils.GetUniqueName("pvc-"), utils.GetUniqueName("pv-"), rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())

			fb = NewFinBackup(workNamespace, utils.GetUniqueName("fb-"), pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, fb)).Should(Succeed())
			MakeFinBackupStoredToNode(ctx, fb)
			waitCondition(finv1.BackupConditionStoredToNode, metav1.ConditionTrue)
		})

		It("should report Verified=False when fsck fails", func(ctx SpecContext) {
			makeJobFailWithExitCode(ctx, verificationJobName(fb), 3)
			waitCondition(finv1.BackupConditionVerified, metav1.ConditionFalse)

			ForceDeleteFinBackupAndWaitForRemoved(ctx, fb)
		})

		It("should report ChecksumMismatched=True although reconciliation stops on it", func(ctx SpecContext) {
			makeJobFailWithExitCode(ctx, verificationJobName(fb), 2)
			waitCondition(finv1.BackupConditionChecksumMismatched, metav1.ConditionTrue)

			ForceDeleteFinBackupAndWaitForRemoved(ctx, fb)
		})

		It("should delete the series when a MetadataCorrupted FinBackup is removed by hand", func(ctx SpecContext) {
			makeJobFailWithExitCode(ctx, verificationJobName(fb), 4)
			waitCondition(finv1.BackupConditionMetadataCorrupted, metav1.ConditionTrue)

			ForceDeleteFinBackupAndWaitForRemoved(ctx, fb)

			Eventually(func(g Gomega) {
				_, err := gatherGauge("fin_backup_status_condition", seriesOf(fb))
				g.Expect(err).To(MatchError(errMetricNotFound))
			}, "5s", "0.1s").Should(Succeed())
		})
	})

	It("should delete the series of a FinBackup that is not managed by this instance", func(ctx SpecContext) {
		pvc, pv := NewPVCAndPV(otherSC, userNamespace, utils.GetUniqueName("pvc-"), utils.GetUniqueName("pv-"), rbdImageName)
		Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
		Expect(k8sClient.Create(ctx, pv)).Should(Succeed())
		fb := NewFinBackup(workNamespace, utils.GetUniqueName("fb-"), pvc.Name, pvc.Namespace, "test-node")

		// Stands in for a series reported while the FinBackup was still managed here, before
		// its PVC moved to another cluster.
		reported := fb.DeepCopy()
		reported.Status.Conditions = []metav1.Condition{
			{Type: finv1.BackupConditionVerified, Status: metav1.ConditionFalse},
		}
		finmetrics.SetBackupStatusCondition(reported, cephNamespace)
		_, err := gatherGauge("fin_backup_status_condition", seriesOf(fb))
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Create(ctx, fb)).Should(Succeed())
		Eventually(func(g Gomega) {
			_, err := gatherGauge("fin_backup_status_condition", seriesOf(fb))
			g.Expect(err).To(MatchError(errMetricNotFound))
		}, "5s", "0.1s").Should(Succeed())

		Expect(k8sClient.Delete(ctx, fb)).Should(Succeed())
	})
})

var _ = Describe("should limit backup job concurrency", Ordered, func() {
	startController := func(ctx SpecContext, maxBackupJobs uint64) {
		rbdRepo := fake.NewRBDRepository2(rbdPoolName, rbdImageName)
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme:  scheme.Scheme,
			Metrics: metricsserver.Options{BindAddress: "0"},
			Controller: configv1.Controller{
				SkipNameValidation: ptr.To(true),
			},
		})
		Expect(err).ToNot(HaveOccurred())

		reconciler := &FinBackupReconciler{
			Client:                  mgr.GetClient(),
			Scheme:                  mgr.GetScheme(),
			cephClusterNamespace:    cephNamespace,
			podImage:                podImage,
			maxPartSize:             &defaultMaxPartSize,
			snapRepo:                rbdRepo,
			imageLocker:             rbdRepo,
			rawImgExpansionUnitSize: 100 * 1 << 20,
			rawChecksumChunkSize:    testRawChecksumChunkSize,
			diffChecksumChunkSize:   testDiffChecksumChunkSize,
			maxBackupJobs:           maxBackupJobs,
		}
		Expect(reconciler.SetupWithManager(mgr)).ToNot(HaveOccurred())

		go func() {
			defer GinkgoRecover()
			err := mgr.Start(ctx)
			Expect(err).ToNot(HaveOccurred(), "failed to run controller")
		}()
	}

	getActiveBackupJobCount := func(g Gomega, ctx SpecContext) int {
		var jobList batchv1.JobList
		g.Expect(k8sClient.List(ctx, &jobList,
			client.InNamespace(cephNamespace),
			client.MatchingLabels{
				labelKeyAppName:      labelAppNameValue,
				labelKeyAppComponent: labelComponentBackupJob,
			},
		)).To(Succeed())
		count := 0
		for i := range jobList.Items {
			done, err := jobCompleted(&jobList.Items[i])
			g.Expect(err).ToNot(HaveOccurred(), "failed to get job completion status")
			if done {
				continue
			}
			count++
		}
		return count
	}

	completeOneActiveBackupJob := func(g Gomega, ctx SpecContext) {
		var jobList batchv1.JobList
		g.Expect(k8sClient.List(ctx, &jobList,
			client.InNamespace(cephNamespace),
			client.MatchingLabels{
				labelKeyAppName:      labelAppNameValue,
				labelKeyAppComponent: labelComponentBackupJob,
			},
		)).To(Succeed())

		found := false
		for i := range jobList.Items {
			done, err := jobCompleted(&jobList.Items[i])
			g.Expect(err).ToNot(HaveOccurred(), "failed to get job completion status")
			if done {
				continue
			}

			makeJobSucceeded(&jobList.Items[i])
			g.Expect(k8sClient.Status().Update(ctx, &jobList.Items[i])).To(Succeed())
			found = true
			break
		}
		g.Expect(found).To(BeTrue(), "no more active backup job to complete")
	}

	var fbs []*finv1.FinBackup
	var pvcs []*corev1.PersistentVolumeClaim

	BeforeEach(func(ctx SpecContext) {
		By("creating 3 independent PVC/FinBackup pairs")
		fbs = nil
		pvcs = nil
		for i := 0; i < 3; i++ {
			pvc, pv := NewPVCAndPV(normalSC, userNamespace,
				utils.GetUniqueName("pvc-"), utils.GetUniqueName("pv-"), rbdImageName)
			Expect(k8sClient.Create(ctx, pvc)).Should(Succeed())
			Expect(k8sClient.Create(ctx, pv)).Should(Succeed())
			pvcs = append(pvcs, pvc)

			fb := NewFinBackup(workNamespace, utils.GetUniqueName("fb-"), pvc.Name, pvc.Namespace, "test-node")
			Expect(k8sClient.Create(ctx, fb)).Should(Succeed())
			fbs = append(fbs, fb)
		}
	})

	AfterEach(func(ctx SpecContext) {
		// We are only interested in whether fin-controller creates the expected
		// number of backup jobs, so we can force-delete the FinBackups to skip
		// succeeding steps.
		By("force-deleting the FinBackups created in this test")
		for _, fb := range fbs {
			ForceDeleteFinBackupAndWaitForRemoved(ctx, fb)
		}

		By("deleting the PVCs and PVs created in this test")
		for _, pvc := range pvcs {
			DeletePVCAndPV(ctx, pvc.Namespace, pvc.Name)
		}
	})

	DescribeTable("should create at most maxBackupJobs backup jobs at a time", Ordered,
		func(ctx SpecContext, maxBackupJobs int) {
			startController(ctx, uint64(maxBackupJobs))

			maxConcurrentJobs := maxBackupJobs
			if maxBackupJobs == 0 {
				maxConcurrentJobs = len(fbs)
			}

			for remaining := len(fbs); remaining > 0; remaining-- {
				wantActive := min(maxConcurrentJobs, remaining)

				By(fmt.Sprintf("waiting for %d backup job(s) to be created", wantActive))
				Eventually(func(g Gomega, ctx SpecContext) {
					count := getActiveBackupJobCount(g, ctx)
					Expect(count).To(BeNumerically("<=", maxConcurrentJobs))
					g.Expect(count).To(Equal(wantActive))
				}, "30s", "1s").WithContext(ctx).Should(Succeed())

				By(fmt.Sprintf("verifying that at most %d active backup job(s) exist at a time", wantActive))
				Consistently(func(g Gomega, ctx SpecContext) {
					count := getActiveBackupJobCount(g, ctx)
					Expect(count).To(BeNumerically("<=", maxConcurrentJobs))
					g.Expect(count).To(Equal(wantActive))
				}, "5s", "1s").WithContext(ctx).Should(Succeed())

				By("completing one backup job")
				Eventually(completeOneActiveBackupJob, "5s", "1s").WithContext(ctx).Should(Succeed())
			}

			By("verifying that no backup job remains active after all backups are completed")
			Eventually(func(g Gomega, ctx SpecContext) {
				g.Expect(getActiveBackupJobCount(g, ctx)).To(Equal(0))
			}, "30s", "1s").WithContext(ctx).Should(Succeed())
		},
		Entry("maxBackupJobs=1", 1),
		Entry("maxBackupJobs=2", 2),
		Entry("maxBackupJobs=0 means no limit", 0),
	)
})

func Test_ensureNodeUIDRecorded(t *testing.T) {
	tests := []struct {
		name     string
		recorded types.UID
		want     types.UID
	}{
		{
			name:     "a node UID that is already recorded is left as it is",
			recorded: uidReplaced,
			want:     uidReplaced,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backup := NewFinBackup(workNamespace, "fb-uid", "pvc-uid", userNamespace, node0Name)
			backup.Status.NodeUID = tt.recorded
			c := ctrlfake.NewClientBuilder().WithScheme(testScheme(t)).
				WithObjects(backup).WithStatusSubresource(backup).Build()
			r := &FinBackupReconciler{Client: c}

			require.NoError(t, r.ensureNodeUIDRecorded(context.Background(), backup, "uid-live"))
			require.Equal(t, tt.want, backup.Status.NodeUID, "in memory")

			var got finv1.FinBackup
			require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(backup), &got))
			require.Equal(t, tt.want, got.Status.NodeUID, "persisted")
		})
	}
}

func Test_reconcileDeleteOnGoneNode(t *testing.T) {
	tests := []struct {
		name          string
		deletedAgo    time.Duration
		pvcDeleted    bool
		wantErr       bool
		wantFinalizer bool
	}{
		{
			name:          "within the retry period, so Ceph is given another chance",
			deletedAgo:    goneNodeSnapshotRetryPeriod / 2,
			wantErr:       true,
			wantFinalizer: true,
		},
		{
			name:          "past the retry period, so the FinBackup is finalized anyway",
			deletedAgo:    goneNodeSnapshotRetryPeriod * 2,
			wantErr:       false,
			wantFinalizer: false,
		},
		{
			// The image is unreachable once the PVC is gone, so it is not touched at all
			// and the retry period never comes into play.
			name:          "a PVC that is gone, which leaves the image unreachable",
			deletedAgo:    goneNodeSnapshotRetryPeriod / 2,
			pvcDeleted:    true,
			wantErr:       false,
			wantFinalizer: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deletedAt := metav1.NewTime(time.Now().Add(-tt.deletedAgo))
			backup := &finv1.FinBackup{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:         workNamespace,
					Name:              "fb-gone-node",
					Finalizers:        []string{FinBackupFinalizerName},
					DeletionTimestamp: &deletedAt,
					// Read instead of the PVC and PV, which are gone with the node.
					Annotations: map[string]string{
						annotationRBDPool:              rbdPoolName,
						AnnotationBackupTargetRBDImage: rbdImageName,
					},
				},
				Spec: finv1.FinBackupSpec{Node: "no-such-node"},
			}

			repo := fake.NewRBDRepository2(rbdPoolName, rbdImageName)
			repo.SetError(errors.New("ceph is unreachable"))
			r := &FinBackupReconciler{
				Client:               ctrlfake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(backup).Build(),
				snapRepo:             repo,
				cephClusterNamespace: cephNamespace,
			}

			_, err := r.reconcileDeleteOnGoneNode(context.Background(), backup, tt.pvcDeleted)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.wantFinalizer,
				controllerutil.ContainsFinalizer(backup, FinBackupFinalizerName))
		})
	}
}

func Test_Reconcile_goneNodeOwnership(t *testing.T) {
	transient := k8serrors.NewInternalError(errors.New("etcd leader changed"))

	tests := []struct {
		name        string
		storageSC   *storagev1.StorageClass
		getSCErr    error
		noPVC       bool
		wantErr     bool
		wantDeleted bool
	}{
		{
			name:        "a PVC on the Ceph cluster of this instance",
			storageSC:   NewRBDStorageClass("owned", cephClusterID, rbdPoolName),
			wantDeleted: true,
		},
		{
			name:      "a PVC on the Ceph cluster of another instance",
			storageSC: NewRBDStorageClass("owned", "other-ceph", rbdPoolName),
		},
		{
			// Ownership stays unknowable, so this is retried rather than acted on.
			name:    "a StorageClass that went away with the node",
			wantErr: true,
		},
		{
			name:      "a StorageClass that cannot be read right now",
			storageSC: NewRBDStorageClass("owned", cephClusterID, rbdPoolName),
			getSCErr:  transient,
			wantErr:   true,
		},
		{
			// The PVC is what ownership is read from, so it is retried rather than acted on.
			name:      "a backup target PVC that cannot be read",
			storageSC: NewRBDStorageClass("owned", cephClusterID, rbdPoolName),
			noPVC:     true,
			wantErr:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The PVC always names the same StorageClass; each case decides whether one
			// with that name exists and which Ceph cluster it points at.
			const scName = "sc-gone"
			pvc, pv := NewPVCAndPV(&storagev1.StorageClass{
				ObjectMeta: metav1.ObjectMeta{Name: scName},
			}, userNamespace, "pvc-gone", "pv-gone", rbdImageName)
			backup := NewFinBackup(workNamespace, "fb-gone", pvc.Name, pvc.Namespace, "no-such-node")
			// The gone-node path deletes jobs before looking at anything else, so it has to
			// stay behind the ownership check just as the FinBackup deletion does.
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
				Namespace: cephNamespace,
				Name:      backupJobName(backup),
			}}

			objs := []client.Object{pvc, pv, backup, job}
			if tt.noPVC {
				objs = []client.Object{backup, job}
			}
			if tt.storageSC != nil {
				tt.storageSC.Name = scName
				objs = append(objs, tt.storageSC)
			}
			builder := ctrlfake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...)
			if tt.getSCErr != nil {
				builder = builder.WithInterceptorFuncs(interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey,
						obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*storagev1.StorageClass); ok {
							return tt.getSCErr
						}
						return c.Get(ctx, key, obj, opts...)
					},
				})
			}
			c := builder.Build()
			r := &FinBackupReconciler{Client: c, apiReader: c, cephClusterNamespace: cephNamespace}

			// Reconcile rather than reconcileGoneNode: the ownership check runs before the
			// gone-node branch, so that is where the policy lives.
			_, err := r.Reconcile(context.Background(),
				ctrl.Request{NamespacedName: client.ObjectKeyFromObject(backup)})
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			err = r.Get(context.Background(), client.ObjectKeyFromObject(backup), &finv1.FinBackup{})
			require.Equal(t, tt.wantDeleted, k8serrors.IsNotFound(err), "FinBackup deleted?")

			err = r.Get(context.Background(), client.ObjectKeyFromObject(job), &batchv1.Job{})
			require.Equal(t, tt.wantDeleted, k8serrors.IsNotFound(err), "backup job deleted?")
		})
	}
}

func Test_createOrUpdateJobs_jobPodLabels(t *testing.T) {
	podLabels := map[string]string{testPodLabelKey: testPodLabelValue}
	maxPartSize := resource.MustParse("1Gi")
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: userNamespace, Name: "pvc-labels", UID: "pvc-labels-uid"},
	}

	tests := []struct {
		name    string
		jobName func(backup *finv1.FinBackup) string
		create  func(ctx context.Context, r *FinBackupReconciler, backup *finv1.FinBackup) error
	}{
		{
			name:    "backup Job",
			jobName: backupJobName,
			create: func(ctx context.Context, r *FinBackupReconciler, backup *finv1.FinBackup) error {
				return r.createOrUpdateBackupJob(ctx, backup, "", string(pvc.GetUID()), &maxPartSize)
			},
		},
		{
			name:    "verification Job",
			jobName: verificationJobName,
			create: func(ctx context.Context, r *FinBackupReconciler, backup *finv1.FinBackup) error {
				return r.createOrUpdateVerificationJob(ctx, backup, pvc)
			},
		},
		{
			name:    "deletion Job",
			jobName: deletionJobName,
			create: func(ctx context.Context, r *FinBackupReconciler, backup *finv1.FinBackup) error {
				return r.createOrUpdateDeletionJob(ctx, backup)
			},
		},
		{
			name:    "cleanup Job",
			jobName: cleanupJobName,
			create: func(ctx context.Context, r *FinBackupReconciler, backup *finv1.FinBackup) error {
				return r.createOrUpdateCleanupJob(ctx, backup)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name+" gets the labels if they are specified", func(t *testing.T) {
			ctx := context.Background()
			backup, c := newBackupForJobPodLabels(t)
			r := &FinBackupReconciler{
				Client: c, Scheme: testScheme(t), cephClusterNamespace: cephNamespace, jobPodLabels: podLabels,
			}

			require.NoError(t, tt.create(ctx, r, backup))

			var job batchv1.Job
			require.NoError(t, c.Get(ctx,
				types.NamespacedName{Namespace: cephNamespace, Name: tt.jobName(backup)}, &job))
			require.Equal(t, podLabels, job.Spec.Template.Labels)
		})

		t.Run(tt.name+" gets no labels if they are not specified", func(t *testing.T) {
			ctx := context.Background()
			backup, c := newBackupForJobPodLabels(t)
			r := &FinBackupReconciler{Client: c, Scheme: testScheme(t), cephClusterNamespace: cephNamespace}

			require.NoError(t, tt.create(ctx, r, backup))

			var job batchv1.Job
			require.NoError(t, c.Get(ctx,
				types.NamespacedName{Namespace: cephNamespace, Name: tt.jobName(backup)}, &job))
			require.NotContains(t, job.Spec.Template.Labels, testPodLabelKey)
		})
	}
}

// newBackupForJobPodLabels returns a FinBackup that has the fields the Job builders dereference
// and a fake client that has it.
func newBackupForJobPodLabels(t *testing.T) (*finv1.FinBackup, client.Client) {
	t.Helper()

	backup := NewFinBackup(workNamespace, "fb-labels", "pvc-labels", userNamespace, node0Name)
	backup.UID = "fb-labels-uid"
	backup.Status.SnapID = ptr.To(1)
	return backup, ctrlfake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(backup).Build()
}

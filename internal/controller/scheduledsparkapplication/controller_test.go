/*
Copyright 2024 The Kubeflow Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package scheduledsparkapplication

import (
	"context"
	stderrors "errors"
	"maps"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
)

var _ = Describe("ScheduledSparkApplication Controller", func() {
	Context("When reconciling a resource", func() {
		const resourceName = "test-resource"

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: "default", // TODO(user):Modify as needed
		}
		scheduledsparkapplication := &v1beta2.ScheduledSparkApplication{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind ScheduledSparkApplication")
			err := k8sClient.Get(ctx, typeNamespacedName, scheduledsparkapplication)
			if err != nil && errors.IsNotFound(err) {
				resource := &v1beta2.ScheduledSparkApplication{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: "default",
					},
					Spec: v1beta2.ScheduledSparkApplicationSpec{
						Schedule:          "@every 1m",
						ConcurrencyPolicy: v1beta2.ConcurrencyAllow,
						Template: v1beta2.SparkApplicationSpec{
							Type: v1beta2.SparkApplicationTypeScala,
							Mode: v1beta2.DeployModeCluster,
							RestartPolicy: v1beta2.RestartPolicy{
								Type: v1beta2.RestartPolicyNever,
							},
							MainApplicationFile: ptr.To("local:///dummy.jar"),
						},
					},
					// TODO(user): Specify other spec details if needed.
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			// TODO(user): Cleanup logic after each test, like removing the resource instance.
			resource := &v1beta2.ScheduledSparkApplication{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance ScheduledSparkApplication")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})

		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			reconciler := NewReconciler(k8sClient.Scheme(), k8sClient, nil, clock.RealClock{}, Options{Namespaces: []string{"default"}, TimestampPrecision: "nanos"})
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			// TODO(user): Add more specific assertions depending on your controller's reconciliation logic.
			// Example: If you expect a certain status condition after reconciliation, verify it here.
		})

		It("should transition to FailedValidation on invalid schedule and recover to Scheduled when corrected", func() {
			t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
			fakeClock := testingclock.NewFakeClock(t0)
			reconciler := NewReconciler(k8sClient.Scheme(), k8sClient, nil, fakeClock, Options{Namespaces: []string{"default"}, TimestampPrecision: "nanos"})

			By("Initially reconciling to Scheduled state with a valid schedule")
			app := &v1beta2.ScheduledSparkApplication{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, app)).To(Succeed())
			app.Spec.Schedule = "@every 1h"
			Expect(k8sClient.Update(ctx, app)).To(Succeed())

			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(1 * time.Hour))

			Expect(k8sClient.Get(ctx, typeNamespacedName, app)).To(Succeed())
			Expect(app.Status.ScheduleState).To(Equal(v1beta2.ScheduleStateScheduled))
			initialNextRun := app.Status.NextRun
			Expect(initialNextRun.Time).To(BeTemporally("==", t0.Add(1*time.Hour)))

			By("Updating the schedule to an invalid value")
			app.Spec.Schedule = "invalid-cron-schedule"
			Expect(k8sClient.Update(ctx, app)).To(Succeed())

			By("Reconciling with invalid schedule")
			result, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())

			By("Verifying the status reflects FailedValidation while preserving stale NextRun")
			Expect(k8sClient.Get(ctx, typeNamespacedName, app)).To(Succeed())
			Expect(app.Status.ScheduleState).To(Equal(v1beta2.ScheduleStateFailedValidation))
			Expect(app.Status.Reason).To(ContainSubstring("expected exactly 5 fields"))
			Expect(app.Status.NextRun.Time).To(BeTemporally("==", initialNextRun.Time))

			By("Correcting the schedule to a new valid schedule with a later next run")
			// @every 2h ensures the new next run (t0 + 2h) is after the stale next run (t0 + 1h),
			// directly verifying that recovery updates NextRun even when nextRunTime is not before oldNextRunTime.
			app.Spec.Schedule = "@every 2h"
			Expect(k8sClient.Update(ctx, app)).To(Succeed())

			By("Reconciling after correcting the schedule")
			result, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(2 * time.Hour))

			By("Verifying the status recovered to Scheduled with recalculated NextRun")
			Expect(k8sClient.Get(ctx, typeNamespacedName, app)).To(Succeed())
			Expect(app.Status.ScheduleState).To(Equal(v1beta2.ScheduleStateScheduled))
			Expect(app.Status.Reason).To(BeEmpty())
			Expect(app.Status.NextRun.Time).To(BeTemporally("==", t0.Add(2*time.Hour)))
			Expect(app.Status.NextRun.Time).NotTo(BeTemporally("==", initialNextRun.Time))
		})

		It("should not panic or create duplicate runs when a history limit is negative", func() {
			t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
			fakeClock := testingclock.NewFakeClock(t0)
			reconciler := NewReconciler(k8sClient.Scheme(), k8sClient, nil, fakeClock, Options{Namespaces: []string{"default"}, TimestampPrecision: "nanos"})
			req := reconcile.Request{NamespacedName: typeNamespacedName}
			DeferCleanup(func() {
				Expect(k8sClient.DeleteAllOf(ctx, &v1beta2.SparkApplication{}, client.InNamespace("default"))).To(Succeed())
			})

			app := &v1beta2.ScheduledSparkApplication{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, app)).To(Succeed())
			app.Spec.Schedule = "@every 1m"
			app.Spec.SuccessfulRunHistoryLimit = ptr.To[int32](-1)
			Expect(k8sClient.Update(ctx, app)).To(Succeed())
			_, err := reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			fakeClock.Step(2 * time.Minute)
			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())

			Expect(k8sClient.Get(ctx, typeNamespacedName, app)).To(Succeed())
			Expect(app.Status.LastRunName).NotTo(BeEmpty())
			Expect(app.Status.NextRun.Time).To(BeTemporally(">", fakeClock.Now()))
		})

		It("should transition to FailedValidation on invalid timezone and recover to Scheduled when corrected", func() {
			t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
			fakeClock := testingclock.NewFakeClock(t0)
			reconciler := NewReconciler(k8sClient.Scheme(), k8sClient, nil, fakeClock, Options{Namespaces: []string{"default"}, TimestampPrecision: "nanos"})

			By("Initially reconciling to Scheduled state with a valid timezone")
			app := &v1beta2.ScheduledSparkApplication{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, app)).To(Succeed())
			app.Spec.Schedule = "0 14 * * *"
			app.Spec.TimeZone = "UTC"
			Expect(k8sClient.Update(ctx, app)).To(Succeed())

			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(2 * time.Hour))

			Expect(k8sClient.Get(ctx, typeNamespacedName, app)).To(Succeed())
			Expect(app.Status.ScheduleState).To(Equal(v1beta2.ScheduleStateScheduled))
			initialNextRun := app.Status.NextRun
			Expect(initialNextRun.Time).To(BeTemporally("==", t0.Add(2*time.Hour)))

			By("Updating the timezone to an invalid value")
			app.Spec.TimeZone = "Invalid/Timezone"
			Expect(k8sClient.Update(ctx, app)).To(Succeed())

			By("Reconciling with invalid timezone")
			result, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())

			By("Verifying the status reflects FailedValidation while preserving stale NextRun")
			Expect(k8sClient.Get(ctx, typeNamespacedName, app)).To(Succeed())
			Expect(app.Status.ScheduleState).To(Equal(v1beta2.ScheduleStateFailedValidation))
			Expect(app.Status.Reason).To(ContainSubstring("unknown time zone"))
			Expect(app.Status.NextRun.Time).To(BeTemporally("==", initialNextRun.Time))

			By("Correcting the timezone to a timezone that produces a later next run")
			// 14:00 in America/New_York (EST, UTC-5) corresponds to 19:00 UTC (t0 + 7h).
			// This tests that recovery overwrites stale NextRun (t0 + 2h) with the recalculated next run (t0 + 7h).
			app.Spec.TimeZone = "America/New_York"
			Expect(k8sClient.Update(ctx, app)).To(Succeed())

			By("Reconciling after correcting the timezone")
			result, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(7 * time.Hour))

			By("Verifying the status recovered to Scheduled with recalculated NextRun")
			Expect(k8sClient.Get(ctx, typeNamespacedName, app)).To(Succeed())
			Expect(app.Status.ScheduleState).To(Equal(v1beta2.ScheduleStateScheduled))
			Expect(app.Status.Reason).To(BeEmpty())
			Expect(app.Status.NextRun.Time).To(BeTemporally("==", t0.Add(7*time.Hour)))
			Expect(app.Status.NextRun.Time).NotTo(BeTemporally("==", initialNextRun.Time))
		})

		It("should not update the status when nothing has changed", func() {
			base, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
			Expect(err).NotTo(HaveOccurred())
			statusUpdates := 0
			countingClient := interceptor.NewClient(base, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					statusUpdates++
					return c.SubResource(subResourceName).Update(ctx, obj, opts...)
				},
			})
			fakeClock := testingclock.NewFakeClock(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC))
			reconciler := NewReconciler(k8sClient.Scheme(), countingClient, nil, fakeClock, Options{Namespaces: []string{"default"}, TimestampPrecision: "nanos"})

			app := &v1beta2.ScheduledSparkApplication{}
			Expect(k8sClient.Get(ctx, typeNamespacedName, app)).To(Succeed())
			app.Spec.TimeZone = "Invalid/Timezone"
			Expect(k8sClient.Update(ctx, app)).To(Succeed())

			By("Recording FailedValidation on the first reconcile")
			_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(statusUpdates).To(Equal(1))

			By("Reconciling again with the same invalid timezone")
			_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
			Expect(err).NotTo(HaveOccurred())
			Expect(statusUpdates).To(Equal(1))
		})
	})
})

var _ = Describe("createSparkApplication", func() {
	var reconciler *Reconciler

	BeforeEach(func() {
		fakeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).Build()
		reconciler = NewReconciler(
			fakeClient.Scheme(),
			fakeClient,
			nil,
			clock.RealClock{},
			Options{Namespaces: []string{"default"}, TimestampPrecision: "nanos"},
		)
	})

	newScheduledApp := func(name string, labels map[string]string) *v1beta2.ScheduledSparkApplication {
		return &v1beta2.ScheduledSparkApplication{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", Labels: labels},
		}
	}

	DescribeTable("should copy the schedule labels and set the run association",
		func(scheduleLabels map[string]string, expectedRunLabels map[string]string) {
			scheduledApp := newScheduledApp("test-scheduled-app", scheduleLabels)
			labelsBefore := maps.Clone(scheduleLabels)

			run, err := reconciler.createSparkApplication(scheduledApp, time.Now())
			Expect(err).NotTo(HaveOccurred())
			Expect(run.Labels).To(Equal(expectedRunLabels))
			Expect(scheduledApp.Labels).To(Equal(labelsBefore), "the schedule's own labels must not be modified")
		},
		Entry("schedule without labels", nil, map[string]string{
			common.LabelScheduledSparkAppName: "test-scheduled-app",
		}),
		Entry("schedule with ordinary labels", map[string]string{
			"example.com/team": "analytics",
		}, map[string]string{
			"example.com/team":                "analytics",
			common.LabelScheduledSparkAppName: "test-scheduled-app",
		}),
		Entry("schedule with a conflicting association label", map[string]string{
			"example.com/team":                "analytics",
			common.LabelScheduledSparkAppName: "other-scheduled-app",
		}, map[string]string{
			"example.com/team":                "analytics",
			common.LabelScheduledSparkAppName: "test-scheduled-app",
		}),
	)

	It("should list the run only under its own schedule", func() {
		scheduledApp := newScheduledApp("test-scheduled-app", map[string]string{
			common.LabelScheduledSparkAppName: "other-scheduled-app",
		})
		otherScheduledApp := newScheduledApp("other-scheduled-app", nil)

		run, err := reconciler.createSparkApplication(scheduledApp, time.Now())
		Expect(err).NotTo(HaveOccurred())

		runs, err := reconciler.listSparkApplications(scheduledApp)
		Expect(err).NotTo(HaveOccurred())
		Expect(runs).To(HaveLen(1))
		Expect(runs[0].Name).To(Equal(run.Name))

		otherRuns, err := reconciler.listSparkApplications(otherScheduledApp)
		Expect(err).NotTo(HaveOccurred())
		Expect(otherRuns).To(BeEmpty())
	})
})

var _ = Describe("formatTimestamp", func() {
	var testTime time.Time

	BeforeEach(func() {
		// Use a fixed timestamp for consistent test results
		testTime = time.Unix(1234567890, 123456789)
	})

	DescribeTable("should format timestamp with correct precision",
		func(precision string, expectedLen int, checkFunc func(result string)) {
			result := formatTimestamp(testTime, precision)
			Expect(len(result)).To(BeNumerically("<=", expectedLen))
			checkFunc(result)
		},
		Entry("nanos precision", "nanos", 20, func(result string) {
			Expect(result).To(Equal("1234567890123456789"))
		}),
		Entry("micros precision", "micros", 17, func(result string) {
			Expect(result).To(Equal("1234567890123456"))
		}),
		Entry("millis precision", "millis", 14, func(result string) {
			Expect(result).To(Equal("1234567890123"))
		}),
		Entry("seconds precision", "seconds", 11, func(result string) {
			Expect(result).To(Equal("1234567890"))
		}),
		Entry("minutes precision", "minutes", 9, func(result string) {
			Expect(result).To(Equal("20576131"))
		}),
	)

	It("should use nanos as default for unknown precision", func() {
		result := formatTimestamp(testTime, "invalid")
		Expect(result).To(Equal("1234567890123456789"))
	})

	It("should use nanos for empty precision", func() {
		result := formatTimestamp(testTime, "")
		Expect(result).To(Equal("1234567890123456789"))
	})
})

var _ = Describe("ScheduledSparkApplication stored in client mode before the upgrade", func() {
	It("should move to FailedValidation instead of creating a run", func() {
		ctx := context.Background()
		key := types.NamespacedName{Name: "test-client-mode", Namespace: "default"}
		scheduledApp := &v1beta2.ScheduledSparkApplication{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
			Spec: v1beta2.ScheduledSparkApplicationSpec{
				Schedule:          "@every 1m",
				ConcurrencyPolicy: v1beta2.ConcurrencyAllow,
				Template: v1beta2.SparkApplicationSpec{
					Type:                v1beta2.SparkApplicationTypeScala,
					Mode:                v1beta2.DeployModeClient,
					MainApplicationFile: ptr.To("local:///dummy.jar"),
				},
			},
			Status: v1beta2.ScheduledSparkApplicationStatus{
				ScheduleState: v1beta2.ScheduleStateScheduled,
				NextRun:       metav1.NewTime(time.Now().Add(-time.Minute)),
			},
		}

		// The fake client skips CRD validation, so it can hold an object stored before client mode was removed.
		fakeClient := fake.NewClientBuilder().
			WithScheme(k8sClient.Scheme()).
			WithObjects(scheduledApp).
			WithStatusSubresource(&v1beta2.ScheduledSparkApplication{}).
			Build()
		reconciler := NewReconciler(fakeClient.Scheme(), fakeClient, nil, clock.RealClock{}, Options{Namespaces: []string{"default"}, TimestampPrecision: "nanos"})

		result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(reconcile.Result{}))

		Expect(fakeClient.Get(ctx, key, scheduledApp)).To(Succeed())
		Expect(scheduledApp.Status.ScheduleState).To(Equal(v1beta2.ScheduleStateFailedValidation))
		Expect(scheduledApp.Status.Reason).To(ContainSubstring("no longer supported"))

		apps := &v1beta2.SparkApplicationList{}
		Expect(fakeClient.List(ctx, apps, client.InNamespace(key.Namespace))).To(Succeed())
		Expect(apps.Items).To(BeEmpty())
	})
})

var _ = Describe("ScheduledSparkApplication history cleanup", func() {
	DescribeTable("keeps pruning when a run is removed between listing and deletion", func(ctx SpecContext, removed string) {
		schedule := &v1beta2.ScheduledSparkApplication{
			ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: "default", UID: "current"},
			Spec: v1beta2.ScheduledSparkApplicationSpec{
				SuccessfulRunHistoryLimit: ptr.To[int32](0),
				FailedRunHistoryLimit:     ptr.To[int32](0),
			},
			Status: v1beta2.ScheduledSparkApplicationStatus{
				PastSuccessfulRunNames: []string{"completed"},
				PastFailedRunNames:     []string{"failed"},
			},
		}
		completed := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "completed",
				Namespace: schedule.Namespace,
				Labels:    map[string]string{common.LabelScheduledSparkAppName: schedule.Name},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: v1beta2.SchemeGroupVersion.String(),
					Kind:       "ScheduledSparkApplication",
					Name:       schedule.Name,
					UID:        schedule.UID,
				}},
			},
			Status: v1beta2.SparkApplicationStatus{
				AppState: v1beta2.ApplicationState{State: v1beta2.ApplicationStateCompleted},
			},
		}
		failed := completed.DeepCopy()
		failed.Name = "failed"
		failed.Status.AppState.State = v1beta2.ApplicationStateFailed
		removedRun := completed
		if removed == failed.Name {
			removedRun = failed
		}
		kubeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(completed, failed).
			WithInterceptorFuncs(interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if err := c.List(ctx, list, opts...); err != nil {
						return err
					}
					// The controller gets the old list, but its subsequent Delete sees NotFound.
					return c.Delete(ctx, removedRun)
				},
			}).Build()
		r := &Reconciler{client: kubeClient}

		Expect(r.checkAndUpdatePastRuns(ctx, schedule)).To(Succeed())
		for _, run := range []*v1beta2.SparkApplication{completed, failed} {
			err := kubeClient.Get(ctx, client.ObjectKeyFromObject(run), &v1beta2.SparkApplication{})
			Expect(errors.IsNotFound(err)).To(BeTrue())
		}
		Expect(schedule.Status.PastSuccessfulRunNames).To(BeEmpty())
		Expect(schedule.Status.PastFailedRunNames).To(BeEmpty())
	},
		Entry("completed run", "completed"),
		Entry("failed run", "failed"),
	)

	It("returns other errors from deleting a past run", func(ctx SpecContext) {
		schedule := &v1beta2.ScheduledSparkApplication{
			ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: "default", UID: "current"},
			Spec:       v1beta2.ScheduledSparkApplicationSpec{SuccessfulRunHistoryLimit: ptr.To[int32](0)},
		}
		run := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name: "completed", Namespace: schedule.Namespace,
				Labels: map[string]string{common.LabelScheduledSparkAppName: schedule.Name},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: v1beta2.SchemeGroupVersion.String(),
					Kind:       "ScheduledSparkApplication",
					Name:       schedule.Name,
					UID:        schedule.UID,
				}},
			},
			Status: v1beta2.SparkApplicationStatus{
				AppState: v1beta2.ApplicationState{State: v1beta2.ApplicationStateCompleted},
			},
		}
		deleteErr := errors.NewInternalError(stderrors.New("past run deletion failed"))
		kubeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(run).
			WithInterceptorFuncs(interceptor.Funcs{
				Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error { return deleteErr },
			}).Build()
		r := &Reconciler{client: kubeClient}
		Expect(r.checkAndUpdatePastRuns(ctx, schedule)).To(MatchError(deleteErr))
	})

	DescribeTable("ignores completed and failed runs not owned by the current schedule", func(ctx SpecContext, ownerUID types.UID) {
		schedule := &v1beta2.ScheduledSparkApplication{
			ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: "default", UID: "current"},
			Spec: v1beta2.ScheduledSparkApplicationSpec{
				SuccessfulRunHistoryLimit: ptr.To[int32](0),
				FailedRunHistoryLimit:     ptr.To[int32](0),
			},
		}
		newRun := func(name string, state v1beta2.ApplicationStateType, uid types.UID) *v1beta2.SparkApplication {
			run := &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: schedule.Namespace,
					Labels:    map[string]string{common.LabelScheduledSparkAppName: schedule.Name},
				},
				Status: v1beta2.SparkApplicationStatus{
					AppState: v1beta2.ApplicationState{State: state},
				},
			}
			if uid != "" {
				run.OwnerReferences = []metav1.OwnerReference{{
					APIVersion: v1beta2.SchemeGroupVersion.String(),
					Kind:       "ScheduledSparkApplication",
					Name:       schedule.Name,
					UID:        uid,
				}}
			}
			return run
		}
		ownedCompleted := newRun("owned-completed", v1beta2.ApplicationStateCompleted, schedule.UID)
		ownedFailed := newRun("owned-failed", v1beta2.ApplicationStateFailed, schedule.UID)
		foreignCompleted := newRun("foreign-completed", v1beta2.ApplicationStateCompleted, ownerUID)
		foreignFailed := newRun("foreign-failed", v1beta2.ApplicationStateFailed, ownerUID)

		kubeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).
			WithObjects(ownedCompleted, ownedFailed, foreignCompleted, foreignFailed).Build()
		r := &Reconciler{client: kubeClient}

		Expect(r.checkAndUpdatePastRuns(ctx, schedule)).To(Succeed())
		for _, run := range []*v1beta2.SparkApplication{ownedCompleted, ownedFailed} {
			err := kubeClient.Get(ctx, client.ObjectKeyFromObject(run), &v1beta2.SparkApplication{})
			Expect(errors.IsNotFound(err)).To(BeTrue())
		}
		for _, run := range []*v1beta2.SparkApplication{foreignCompleted, foreignFailed} {
			Expect(kubeClient.Get(ctx, client.ObjectKeyFromObject(run), &v1beta2.SparkApplication{})).To(Succeed())
		}
		Expect(schedule.Status.PastSuccessfulRunNames).To(BeEmpty())
		Expect(schedule.Status.PastFailedRunNames).To(BeEmpty())
	},
		Entry("without an owner", types.UID("")),
		Entry("owned by a previous schedule with the same name", types.UID("previous")),
	)

	It("does not count runs from a previous schedule toward history limits", func(ctx SpecContext) {
		now := time.Now()
		schedule := &v1beta2.ScheduledSparkApplication{
			ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: "default", UID: "current"},
			Spec: v1beta2.ScheduledSparkApplicationSpec{
				SuccessfulRunHistoryLimit: ptr.To[int32](1),
				FailedRunHistoryLimit:     ptr.To[int32](1),
			},
		}
		newRun := func(name string, state v1beta2.ApplicationStateType, uid types.UID, created time.Time) *v1beta2.SparkApplication {
			return &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:              name,
					Namespace:         schedule.Namespace,
					CreationTimestamp: metav1.NewTime(created),
					Labels:            map[string]string{common.LabelScheduledSparkAppName: schedule.Name},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: v1beta2.SchemeGroupVersion.String(),
						Kind:       "ScheduledSparkApplication",
						Name:       schedule.Name,
						UID:        uid,
					}},
				},
				Status: v1beta2.SparkApplicationStatus{
					AppState: v1beta2.ApplicationState{State: state},
				},
			}
		}
		ownedCompleted := newRun("owned-completed", v1beta2.ApplicationStateCompleted, schedule.UID, now.Add(-time.Minute))
		foreignCompleted := newRun("foreign-completed", v1beta2.ApplicationStateCompleted, "previous", now)
		ownedFailed := newRun("owned-failed", v1beta2.ApplicationStateFailed, schedule.UID, now.Add(-time.Minute))
		foreignFailed := newRun("foreign-failed", v1beta2.ApplicationStateFailed, "previous", now)

		kubeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).
			WithObjects(ownedCompleted, foreignCompleted, ownedFailed, foreignFailed).Build()
		r := &Reconciler{client: kubeClient}

		Expect(r.checkAndUpdatePastRuns(ctx, schedule)).To(Succeed())
		for _, run := range []*v1beta2.SparkApplication{ownedCompleted, foreignCompleted, ownedFailed, foreignFailed} {
			Expect(kubeClient.Get(ctx, client.ObjectKeyFromObject(run), &v1beta2.SparkApplication{})).To(Succeed())
		}
		Expect(schedule.Status.PastSuccessfulRunNames).To(Equal([]string{"owned-completed"}))
		Expect(schedule.Status.PastFailedRunNames).To(Equal([]string{"owned-failed"}))
	})
})

var _ = Describe("ScheduledSparkApplication concurrency policy", func() {
	var (
		schedule     *v1beta2.ScheduledSparkApplication
		older, newer *v1beta2.SparkApplication
	)

	BeforeEach(func() {
		schedule = &v1beta2.ScheduledSparkApplication{
			ObjectMeta: metav1.ObjectMeta{Name: "schedule", Namespace: "default", UID: "current"},
		}
		now := time.Now()
		older = &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "run-1",
				Namespace:         schedule.Namespace,
				CreationTimestamp: metav1.NewTime(now.Add(-time.Minute)),
				Labels:            map[string]string{common.LabelScheduledSparkAppName: schedule.Name},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: v1beta2.SchemeGroupVersion.String(),
					Kind:       "ScheduledSparkApplication",
					Name:       schedule.Name,
					UID:        schedule.UID,
				}},
			},
			Status: v1beta2.SparkApplicationStatus{
				AppState: v1beta2.ApplicationState{State: v1beta2.ApplicationStateRunning},
			},
		}
		newer = older.DeepCopy()
		newer.Name = "run-2"
		newer.CreationTimestamp = metav1.NewTime(now)
	})

	Context("Forbid", func() {
		BeforeEach(func() {
			schedule.Spec.ConcurrencyPolicy = v1beta2.ConcurrencyForbid
			newer.Status.AppState.State = v1beta2.ApplicationStateCompleted
		})

		It("waits for an older active run even when the most recent run has completed", func(ctx SpecContext) {
			kubeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(older, newer).Build()
			r := &Reconciler{client: kubeClient}

			allowed, err := r.shouldStartNextRun(schedule)
			Expect(err).NotTo(HaveOccurred())
			Expect(allowed).To(BeFalse())

			Expect(kubeClient.Delete(ctx, older)).To(Succeed())
			allowed, err = r.shouldStartNextRun(schedule)
			Expect(err).NotTo(HaveOccurred())
			Expect(allowed).To(BeTrue())
		})

		DescribeTable("ignores an older active application with the same schedule label", func(ownerUID types.UID) {
			if ownerUID == "" {
				older.OwnerReferences = nil
			} else {
				older.OwnerReferences[0].UID = ownerUID
			}
			kubeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(older, newer).Build()
			r := &Reconciler{client: kubeClient}

			allowed, err := r.shouldStartNextRun(schedule)
			Expect(err).NotTo(HaveOccurred())
			Expect(allowed).To(BeTrue())
		},
			Entry("without an owner", types.UID("")),
			Entry("owned by a previous schedule with the same name", types.UID("previous")),
		)
	})

	Context("Replace", func() {
		It("kills the most recent unfinished run", func(ctx SpecContext) {
			schedule.Spec.ConcurrencyPolicy = v1beta2.ConcurrencyReplace
			kubeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(older, newer).Build()
			r := &Reconciler{client: kubeClient}

			allowed, err := r.shouldStartNextRun(schedule)
			Expect(err).NotTo(HaveOccurred())
			Expect(allowed).To(BeTrue())

			err = kubeClient.Get(ctx, client.ObjectKeyFromObject(newer), &v1beta2.SparkApplication{})
			Expect(errors.IsNotFound(err)).To(BeTrue())
			Expect(kubeClient.Get(ctx, client.ObjectKeyFromObject(older), &v1beta2.SparkApplication{})).To(Succeed())
		})

		DescribeTable("ignores a newer unfinished application with the same schedule label", func(ctx SpecContext, ownerUID types.UID) {
			schedule.Spec.ConcurrencyPolicy = v1beta2.ConcurrencyReplace
			if ownerUID == "" {
				newer.OwnerReferences = nil
			} else {
				newer.OwnerReferences[0].UID = ownerUID
			}
			kubeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(older, newer).Build()
			r := &Reconciler{client: kubeClient}

			allowed, err := r.shouldStartNextRun(schedule)
			Expect(err).NotTo(HaveOccurred())
			Expect(allowed).To(BeTrue())

			Expect(kubeClient.Get(ctx, client.ObjectKeyFromObject(newer), &v1beta2.SparkApplication{})).To(Succeed())
			err = kubeClient.Get(ctx, client.ObjectKeyFromObject(older), &v1beta2.SparkApplication{})
			Expect(errors.IsNotFound(err)).To(BeTrue())
		},
			Entry("without an owner", types.UID("")),
			Entry("owned by a previous schedule with the same name", types.UID("previous")),
		)

		It("does not match an empty owner UID when the schedule UID is empty", func(ctx SpecContext) {
			schedule.Spec.ConcurrencyPolicy = v1beta2.ConcurrencyReplace
			schedule.UID = ""
			newer.OwnerReferences[0].UID = ""
			kubeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(newer).Build()
			r := &Reconciler{client: kubeClient}

			allowed, err := r.shouldStartNextRun(schedule)
			Expect(err).NotTo(HaveOccurred())
			Expect(allowed).To(BeTrue())

			Expect(kubeClient.Get(ctx, client.ObjectKeyFromObject(newer), &v1beta2.SparkApplication{})).To(Succeed())
		})
	})
})

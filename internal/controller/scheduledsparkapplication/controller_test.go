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
	"k8s.io/client-go/tools/events"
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
			ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: "default"},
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

	DescribeTable("counts the run just recorded", func(ctx SpecContext, state v1beta2.ApplicationStateType) {
		schedule := &v1beta2.ScheduledSparkApplication{
			ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: "default"},
			Status:     v1beta2.ScheduledSparkApplicationStatus{LastRunName: "newer"},
		}
		older := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name: "older", Namespace: schedule.Namespace,
				Labels:            map[string]string{common.LabelScheduledSparkAppName: schedule.Name},
				CreationTimestamp: metav1.NewTime(time.Date(2026, 1, 1, 11, 0, 0, 0, time.UTC)),
			},
			Status: v1beta2.SparkApplicationStatus{AppState: v1beta2.ApplicationState{State: state}},
		}
		newer := older.DeepCopy()
		newer.Name = "newer"
		newer.CreationTimestamp = metav1.NewTime(older.CreationTimestamp.Add(time.Hour))
		r := &Reconciler{client: fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(older, newer).Build()}

		Expect(r.checkAndUpdatePastRuns(ctx, schedule)).To(Succeed())
		Expect(append(schedule.Status.PastSuccessfulRunNames, schedule.Status.PastFailedRunNames...)).To(Equal([]string{"newer"}))
		Expect(errors.IsNotFound(r.client.Get(ctx, client.ObjectKeyFromObject(older), older))).To(BeTrue())
		Expect(r.client.Get(ctx, client.ObjectKeyFromObject(newer), newer)).To(Succeed())
	},
		Entry("completed run", v1beta2.ApplicationStateCompleted),
		Entry("failed run", v1beta2.ApplicationStateFailed),
	)

	It("returns other errors from deleting a past run", func(ctx SpecContext) {
		schedule := &v1beta2.ScheduledSparkApplication{
			ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: "default"},
			Spec:       v1beta2.ScheduledSparkApplicationSpec{SuccessfulRunHistoryLimit: ptr.To[int32](0)},
		}
		run := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name: "completed", Namespace: schedule.Namespace,
				Labels: map[string]string{common.LabelScheduledSparkAppName: schedule.Name},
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
})

var _ = Describe("ScheduledSparkApplication run that was started before its status was saved", func() {
	var (
		t0        = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
		key       = types.NamespacedName{Namespace: "default", Name: "job"}
		statusErr = errors.NewInternalError(stderrors.New("status update failed"))
		deleteErr = errors.NewInternalError(stderrors.New("past run deletion failed"))
	)

	// setup returns a schedule whose run was due 5 seconds ago, and the runs in the cluster.
	setup := func(policy v1beta2.ConcurrencyPolicy, funcs interceptor.Funcs, objs ...client.Object) (*Reconciler, *testingclock.FakeClock, func() []v1beta2.SparkApplication) {
		schedule := &v1beta2.ScheduledSparkApplication{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: "job-uid"},
			Spec: v1beta2.ScheduledSparkApplicationSpec{
				Schedule:                  "0 * * * *",
				TimeZone:                  "UTC",
				ConcurrencyPolicy:         policy,
				SuccessfulRunHistoryLimit: ptr.To[int32](0),
			},
			Status: v1beta2.ScheduledSparkApplicationStatus{
				ScheduleState: v1beta2.ScheduleStateScheduled,
				NextRun:       metav1.NewTime(t0),
			},
		}
		fakeClock := testingclock.NewFakeClock(t0.Add(5 * time.Second))
		// The API server sets the creation time, the fake client does not.
		funcs.Create = func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			obj.SetCreationTimestamp(metav1.NewTime(fakeClock.Now()))
			return c.Create(ctx, obj, opts...)
		}
		kubeClient := fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).
			WithObjects(append(objs, schedule)...).WithStatusSubresource(schedule).
			WithInterceptorFuncs(funcs).Build()
		r := NewReconciler(kubeClient.Scheme(), kubeClient, events.NewFakeRecorder(10), fakeClock, Options{TimestampPrecision: "nanos"})
		return r, fakeClock, func() []v1beta2.SparkApplication {
			runs := &v1beta2.SparkApplicationList{}
			Expect(kubeClient.List(context.Background(), runs, client.HasLabels{common.LabelScheduledSparkAppName})).To(Succeed())
			return runs.Items
		}
	}

	DescribeTable("should not start the run again", func(ctx SpecContext, policy v1beta2.ConcurrencyPolicy, state v1beta2.ApplicationStateType) {
		failures := 2
		r, fakeClock, runs := setup(policy, interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if failures > 0 {
					failures--
					return statusErr
				}
				return c.SubResource(sub).Update(ctx, obj, opts...)
			},
		})

		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).To(MatchError(ContainSubstring("status update failed")))
		Expect(runs()).To(HaveLen(1))
		started := runs()[0]
		started.Status.AppState.State = state
		Expect(r.client.Update(ctx, &started)).To(Succeed())

		fakeClock.Step(time.Second)
		_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).To(MatchError(ContainSubstring("status update failed")))
		fakeClock.Step(time.Second)
		result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(result.RequeueAfter).To(Equal(time.Hour - 7*time.Second))

		Expect(runs()).To(HaveLen(1))
		Expect(runs()[0].Name).To(Equal(started.Name))
		Expect(runs()[0].ResourceVersion).To(Equal(started.ResourceVersion), "the run must not be deleted and created again")

		schedule := &v1beta2.ScheduledSparkApplication{}
		Expect(r.client.Get(ctx, key, schedule)).To(Succeed())
		Expect(schedule.Status.LastRunName).To(Equal(started.Name))
		Expect(schedule.Status.LastRun.Time).To(BeTemporally("==", t0.Add(5*time.Second)), "the time when the run was started")
		Expect(schedule.Status.NextRun.Time).To(BeTemporally("==", t0.Add(time.Hour)))
	},
		Entry("with concurrency policy Allow", v1beta2.ConcurrencyAllow, v1beta2.ApplicationStateRunning),
		Entry("with concurrency policy Forbid", v1beta2.ConcurrencyForbid, v1beta2.ApplicationStateRunning),
		Entry("with concurrency policy Replace", v1beta2.ConcurrencyReplace, v1beta2.ApplicationStateRunning),
		// The history limit is 0, so the cleanup deletes completed runs.
		Entry("with concurrency policy Allow, completed", v1beta2.ConcurrencyAllow, v1beta2.ApplicationStateCompleted),
		Entry("with concurrency policy Forbid, completed", v1beta2.ConcurrencyForbid, v1beta2.ApplicationStateCompleted),
		Entry("with concurrency policy Replace, completed", v1beta2.ConcurrencyReplace, v1beta2.ApplicationStateCompleted),
	)

	It("should save the status when a past run cannot be deleted", func(ctx SpecContext) {
		completed := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name: "job-1", Namespace: key.Namespace,
				Labels: map[string]string{common.LabelScheduledSparkAppName: key.Name},
			},
			Status: v1beta2.SparkApplicationStatus{AppState: v1beta2.ApplicationState{State: v1beta2.ApplicationStateCompleted}},
		}
		r, fakeClock, runs := setup(v1beta2.ConcurrencyAllow, interceptor.Funcs{
			Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error { return deleteErr },
		}, completed)

		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).To(MatchError(deleteErr))
		for range 3 {
			fakeClock.Step(time.Second)
			_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(runs()).To(HaveLen(2), "the completed run and one new run")
	})

	It("should return both errors when the deletion and the status update fail", func(ctx SpecContext) {
		completed := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name: "job-1", Namespace: key.Namespace,
				Labels: map[string]string{common.LabelScheduledSparkAppName: key.Name},
			},
			Status: v1beta2.SparkApplicationStatus{AppState: v1beta2.ApplicationState{State: v1beta2.ApplicationStateCompleted}},
		}
		r, _, _ := setup(v1beta2.ConcurrencyAllow, interceptor.Funcs{
			Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error { return deleteErr },
			SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
				return statusErr
			},
		}, completed)

		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).To(MatchError(ContainSubstring("past run deletion failed")))
		Expect(err).To(MatchError(ContainSubstring("status update failed")))
	})

	It("should start a run for every time in the schedule", func(ctx SpecContext) {
		r, fakeClock, runs := setup(v1beta2.ConcurrencyAllow, interceptor.Funcs{})
		for i := range 3 {
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(runs()).To(HaveLen(i + 1))
			fakeClock.Step(time.Hour)
		}
	})

	DescribeTable("should skip one run when its name is taken by a SparkApplication that it did not start", func(ctx SpecContext, policy v1beta2.ConcurrencyPolicy) {
		taken := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name: "job-" + formatTimestamp(t0, "nanos"), Namespace: key.Namespace,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: v1beta2.SchemeGroupVersion.String(), Kind: "ScheduledSparkApplication", Name: key.Name, UID: "deleted-schedule-uid",
				}},
			},
		}
		active := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name: "job-1", Namespace: key.Namespace,
				Labels: map[string]string{common.LabelScheduledSparkAppName: key.Name},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: v1beta2.SchemeGroupVersion.String(), Kind: "ScheduledSparkApplication", Name: key.Name, UID: "job-uid",
				}},
			},
			Status: v1beta2.SparkApplicationStatus{AppState: v1beta2.ApplicationState{State: v1beta2.ApplicationStateRunning}},
		}
		r, fakeClock, runs := setup(policy, interceptor.Funcs{}, taken, active)

		result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(result.RequeueAfter).To(Equal(time.Hour - 5*time.Second))
		Expect(runs()).To(HaveLen(1), "the active run is not replaced by a run that cannot start")
		Expect(r.recorder.(*events.FakeRecorder).Events).To(Receive(ContainSubstring(taken.Name)))

		schedule := &v1beta2.ScheduledSparkApplication{}
		Expect(r.client.Get(ctx, key, schedule)).To(Succeed())
		Expect(schedule.Status.LastRunName).To(BeEmpty())
		Expect(schedule.Status.NextRun.Time).To(BeTemporally("==", t0.Add(time.Hour)))

		active.Status.AppState.State = v1beta2.ApplicationStateFailed
		Expect(r.client.Update(ctx, active)).To(Succeed())
		fakeClock.Step(time.Hour)
		_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(r.client.Get(ctx, key, schedule)).To(Succeed())
		Expect(schedule.Status.LastRunName).To(Equal("job-" + formatTimestamp(t0.Add(time.Hour), "nanos")))
	},
		Entry("with concurrency policy Allow", v1beta2.ConcurrencyAllow),
		Entry("with concurrency policy Forbid", v1beta2.ConcurrencyForbid),
		Entry("with concurrency policy Replace", v1beta2.ConcurrencyReplace),
	)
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
	})
})

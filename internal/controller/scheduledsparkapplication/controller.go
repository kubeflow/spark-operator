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
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	_ "time/tzdata"

	"github.com/robfig/cron/v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
	"github.com/kubeflow/spark-operator/v2/pkg/util"
)

var (
	logger = log.Log.WithName("")
)

type Options struct {
	Namespaces         []string
	NamespaceSelector  string
	TimestampPrecision string
}

// formatTimestamp formats the given time according to the specified precision.
// Supported precisions: nanos (default), micros, millis, seconds, minutes.
func formatTimestamp(t time.Time, precision string) string {
	switch precision {
	case "minutes":
		return fmt.Sprintf("%d", t.Unix()/60)
	case "seconds":
		return fmt.Sprintf("%d", t.Unix())
	case "millis":
		return fmt.Sprintf("%d", t.UnixMilli())
	case "micros":
		return fmt.Sprintf("%d", t.UnixMicro())
	case "nanos":
		fallthrough
	default:
		return fmt.Sprintf("%d", t.UnixNano())
	}
}

// Reconciler reconciles a ScheduledSparkApplication object
type Reconciler struct {
	scheme   *runtime.Scheme
	client   client.Client
	recorder events.EventRecorder
	clock    clock.Clock
	options  Options
}

var _ reconcile.Reconciler = &Reconciler{}

func NewReconciler(
	scheme *runtime.Scheme,
	client client.Client,
	recorder events.EventRecorder,
	clock clock.Clock,
	options Options,
) *Reconciler {
	return &Reconciler{
		scheme:   scheme,
		client:   client,
		recorder: recorder,
		clock:    clock,
		options:  options,
	}
}

// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=sparkapplications,verbs=create;get;list;delete
// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=scheduledsparkapplications,verbs=get;list;watch
// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=scheduledsparkapplications/status,verbs=update
// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=scheduledsparkapplications/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the ScheduledSparkApplication object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.18.2/pkg/reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	key := req.NamespacedName
	oldScheduledApp, err := r.getScheduledSparkApplication(ctx, key)
	if err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	scheduledApp := oldScheduledApp.DeepCopy()
	logger.Info("Reconciling ScheduledSparkApplication", "name", scheduledApp.Name, "namespace", scheduledApp.Namespace, "state", scheduledApp.Status.ScheduleState)

	if scheduledApp.Spec.Suspend != nil && *scheduledApp.Spec.Suspend {
		return ctrl.Result{}, nil
	}

	timezone := scheduledApp.Spec.TimeZone
	if timezone == "" {
		timezone = "Local"
	} else {
		// Explicitly validate the timezone for a better user experience, but only if it's explicitly specified
		_, err = time.LoadLocation(timezone)
		if err != nil {
			logger.Error(err, "Failed to load timezone location", "name", scheduledApp.Name, "namespace", scheduledApp.Namespace, "timezone", timezone)
			scheduledApp.Status.ScheduleState = v1beta2.ScheduleStateFailedValidation
			scheduledApp.Status.Reason = fmt.Sprintf("Invalid timezone: %v", err)
			if updateErr := r.updateScheduledSparkApplicationStatus(ctx, oldScheduledApp, scheduledApp); updateErr != nil {
				return ctrl.Result{}, updateErr
			}
			return ctrl.Result{}, nil
		}
	}

	// Ensure backwards compatibility if the schedule is relying on internal functionality of robfig/cron
	cronSchedule := scheduledApp.Spec.Schedule
	if !strings.HasPrefix(cronSchedule, "CRON_TZ=") && !strings.HasPrefix(cronSchedule, "TZ=") {
		cronSchedule = fmt.Sprintf("CRON_TZ=%s %s", timezone, cronSchedule)
	}

	schedule, parseErr := cron.ParseStandard(cronSchedule)
	if parseErr != nil {
		logger.Error(parseErr, "Failed to parse schedule of ScheduledSparkApplication", "name", scheduledApp.Name, "namespace", scheduledApp.Namespace, "schedule", scheduledApp.Spec.Schedule)
		scheduledApp.Status.ScheduleState = v1beta2.ScheduleStateFailedValidation
		scheduledApp.Status.Reason = parseErr.Error()
		if updateErr := r.updateScheduledSparkApplicationStatus(ctx, oldScheduledApp, scheduledApp); updateErr != nil {
			return ctrl.Result{}, updateErr
		}
		return ctrl.Result{}, nil
	}

	// A ScheduledSparkApplication stored before client mode was removed can still have it in its template.
	// Creating a run from it would be rejected by the API server on every attempt, so stop here instead.
	if mode := scheduledApp.Spec.Template.Mode; mode == v1beta2.DeployModeClient || mode == v1beta2.DeployModeInClusterClient {
		logger.Info("ScheduledSparkApplication uses a deploy mode that is no longer supported", "name", scheduledApp.Name, "namespace", scheduledApp.Namespace, "mode", mode)
		scheduledApp.Status.ScheduleState = v1beta2.ScheduleStateFailedValidation
		scheduledApp.Status.Reason = fmt.Sprintf("%q mode is no longer supported; use cluster mode or SparkConnect instead", mode)
		if updateErr := r.updateScheduledSparkApplicationStatus(ctx, oldScheduledApp, scheduledApp); updateErr != nil {
			return ctrl.Result{}, updateErr
		}
		return ctrl.Result{}, nil
	}

	switch scheduledApp.Status.ScheduleState {
	case v1beta2.ScheduleStateNew, v1beta2.ScheduleStateFailedValidation:
		now := r.clock.Now()
		oldNextRunTime := scheduledApp.Status.NextRun.Time
		nextRunTime := schedule.Next(now)
		if oldNextRunTime.IsZero() || nextRunTime.Before(oldNextRunTime) || scheduledApp.Status.ScheduleState == v1beta2.ScheduleStateFailedValidation {
			scheduledApp.Status.NextRun = metav1.NewTime(nextRunTime)
		}
		scheduledApp.Status.ScheduleState = v1beta2.ScheduleStateScheduled
		scheduledApp.Status.Reason = ""
		if err := r.updateScheduledSparkApplicationStatus(ctx, oldScheduledApp, scheduledApp); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: nextRunTime.Sub(now)}, nil
	case v1beta2.ScheduleStateScheduled:
		now := r.clock.Now()
		nextRunTime := scheduledApp.Status.NextRun
		if nextRunTime.IsZero() {
			scheduledApp.Status.NextRun = metav1.NewTime(schedule.Next(now))
			if err := r.updateScheduledSparkApplicationStatus(ctx, oldScheduledApp, scheduledApp); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: schedule.Next(now).Sub(now)}, nil
		}

		if nextRunTime.After(now) {
			return ctrl.Result{RequeueAfter: nextRunTime.Sub(now)}, nil
		}

		// The run can exist already, if the status was not saved after it was started.
		app, err := r.getRun(ctx, scheduledApp, nextRunTime.Time)
		if err != nil {
			return ctrl.Result{}, err
		}
		if app != nil && !isStartedBy(app, scheduledApp) {
			// The name of this run is taken by something else. Skip the run, because waiting for the name would block all later runs.
			scheduledApp.Status.NextRun = metav1.NewTime(schedule.Next(now))
			if err := r.updateScheduledSparkApplicationStatus(ctx, oldScheduledApp, scheduledApp); err != nil {
				return ctrl.Result{}, err
			}
			logger.Info("Skipped a run of ScheduledSparkApplication because its name is taken", "name", scheduledApp.Name, "namespace", scheduledApp.Namespace, "run", app.Name)
			r.recorder.Eventf(scheduledApp, app, corev1.EventTypeWarning, common.EventScheduledSparkApplicationRunSkipped, "Reconcile",
				"Skipped the run scheduled for %s: SparkApplication %s exists already and was not started by this schedule",
				nextRunTime.UTC().Format(time.RFC3339), app.Name)
			return ctrl.Result{RequeueAfter: schedule.Next(now).Sub(now)}, nil
		}
		lastRunTime := metav1.NewTime(now)
		if app != nil {
			lastRunTime = app.CreationTimestamp
		} else {
			ok, err := r.shouldStartNextRun(scheduledApp)
			if err != nil {
				return ctrl.Result{}, err
			}
			if !ok {
				return ctrl.Result{RequeueAfter: schedule.Next(now).Sub(now)}, nil
			}

			logger.Info("Next run of ScheduledSparkApplication is due", "name", scheduledApp.Name, "namespace", scheduledApp.Namespace)
			app, err = r.startNextRun(scheduledApp, nextRunTime.Time)
			if err != nil {
				logger.Error(err, "Failed to start next run for ScheduledSparkApplication", "name", scheduledApp.Name, "namespace", scheduledApp.Namespace)
				return ctrl.Result{RequeueAfter: schedule.Next(now).Sub(now)}, err
			}
		}

		scheduledApp.Status.LastRun = lastRunTime
		scheduledApp.Status.LastRunName = app.Name
		scheduledApp.Status.NextRun = metav1.NewTime(schedule.Next(now))
		// The run has started, so save the status also when the past runs could not be cleaned up.
		pastRunsErr := r.checkAndUpdatePastRuns(ctx, scheduledApp)
		statusErr := r.updateScheduledSparkApplicationStatus(ctx, oldScheduledApp, scheduledApp)
		if err := utilerrors.NewAggregate([]error{pastRunsErr, statusErr}); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: schedule.Next(now).Sub(now)}, nil
	}

	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, options controller.Options) error {
	kind := "ScheduledSparkApplication"
	name := strings.ToLower(kind)

	// Use a custom log constructor.
	options.LogConstructor = util.NewLogConstructor(mgr.GetLogger(), kind)

	// Create event filter with error handling
	eventFilter, err := NewEventFilter(
		mgr.GetClient(),
		r.options.Namespaces,
		r.options.NamespaceSelector,
	)
	if err != nil {
		return fmt.Errorf("failed to create scheduled spark application event filter: %v", err)
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named(name).
		Watches(
			&v1beta2.ScheduledSparkApplication{},
			NewEventHandler(),
			builder.WithPredicates(eventFilter)).
		WithOptions(options).
		Complete(r)
}

func (r *Reconciler) getScheduledSparkApplication(ctx context.Context, key types.NamespacedName) (*v1beta2.ScheduledSparkApplication, error) {
	app := &v1beta2.ScheduledSparkApplication{}
	if err := r.client.Get(ctx, key, app); err != nil {
		return nil, err
	}
	return app, nil
}

// runName returns the name of the run that is scheduled for the given time. Starting
// the same scheduled run a second time gives the same name, so the API server refuses it.
func (r *Reconciler) runName(scheduledApp *v1beta2.ScheduledSparkApplication, scheduledTime time.Time) string {
	return fmt.Sprintf("%s-%s", scheduledApp.Name, formatTimestamp(scheduledTime, r.options.TimestampPrecision))
}

// getRun returns the SparkApplication that has the name of the run scheduled for the given time, or nil.
func (r *Reconciler) getRun(ctx context.Context, scheduledApp *v1beta2.ScheduledSparkApplication, scheduledTime time.Time) (*v1beta2.SparkApplication, error) {
	app := &v1beta2.SparkApplication{}
	key := types.NamespacedName{Namespace: scheduledApp.Namespace, Name: r.runName(scheduledApp, scheduledTime)}
	if err := r.client.Get(ctx, key, app); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return app, nil
}

// isStartedBy returns true if the given SparkApplication is a run of the given ScheduledSparkApplication.
// Scheduled runs have an owner reference without the controller flag.
func isStartedBy(app *v1beta2.SparkApplication, scheduledApp *v1beta2.ScheduledSparkApplication) bool {
	return slices.ContainsFunc(app.OwnerReferences, func(owner metav1.OwnerReference) bool {
		return owner.UID == scheduledApp.UID
	})
}

func (r *Reconciler) createSparkApplication(
	scheduledApp *v1beta2.ScheduledSparkApplication,
	t time.Time,
) (*v1beta2.SparkApplication, error) {
	labels := make(map[string]string, len(scheduledApp.Labels)+1)
	for key, value := range scheduledApp.Labels {
		labels[key] = value
	}
	labels[common.LabelScheduledSparkAppName] = scheduledApp.Name
	app := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      r.runName(scheduledApp, t),
			Namespace: scheduledApp.Namespace,
			Labels:    labels,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         v1beta2.SchemeGroupVersion.String(),
				Kind:               reflect.TypeOf(v1beta2.ScheduledSparkApplication{}).Name(),
				Name:               scheduledApp.Name,
				UID:                scheduledApp.UID,
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: scheduledApp.Spec.Template,
	}
	if err := r.client.Create(context.TODO(), app); err != nil {
		return nil, err
	}
	return app, nil
}

// shouldStartNextRun checks if the next run should be started.
func (r *Reconciler) shouldStartNextRun(scheduledApp *v1beta2.ScheduledSparkApplication) (bool, error) {
	apps, err := r.listSparkApplications(scheduledApp)
	if err != nil {
		return false, err
	}
	if len(apps) == 0 {
		return true, nil
	}

	switch scheduledApp.Spec.ConcurrencyPolicy {
	case v1beta2.ConcurrencyAllow:
		return true, nil
	case v1beta2.ConcurrencyForbid:
		for _, app := range apps {
			if !r.hasLastRunFinished(app) && isStartedBy(app, scheduledApp) {
				return false, nil
			}
		}
		return true, nil
	case v1beta2.ConcurrencyReplace:
		sortSparkApplicationsInPlace(apps)
		if err := r.killLastRunIfNotFinished(apps[0]); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (r *Reconciler) startNextRun(scheduledApp *v1beta2.ScheduledSparkApplication, scheduledTime time.Time) (*v1beta2.SparkApplication, error) {
	app, err := r.createSparkApplication(scheduledApp, scheduledTime)
	if err != nil {
		return nil, err
	}
	return app, nil
}

func (r *Reconciler) hasLastRunFinished(app *v1beta2.SparkApplication) bool {
	return app.Status.AppState.State == v1beta2.ApplicationStateCompleted ||
		app.Status.AppState.State == v1beta2.ApplicationStateFailed
}

func (r *Reconciler) killLastRunIfNotFinished(app *v1beta2.SparkApplication) error {
	finished := r.hasLastRunFinished(app)
	if finished {
		return nil
	}

	// Delete the SparkApplication object of the last run.
	if err := r.client.Delete(context.TODO(), app, client.GracePeriodSeconds(0)); err != nil {
		return err
	}

	return nil
}

func (r *Reconciler) checkAndUpdatePastRuns(ctx context.Context, scheduledApp *v1beta2.ScheduledSparkApplication) error {
	apps, err := r.listSparkApplications(scheduledApp)
	if err != nil {
		return err
	}

	var completedApps []*v1beta2.SparkApplication
	var failedApps []*v1beta2.SparkApplication
	for _, app := range apps {
		switch app.Status.AppState.State {
		case v1beta2.ApplicationStateCompleted:
			completedApps = append(completedApps, app)
		case v1beta2.ApplicationStateFailed:
			failedApps = append(failedApps, app)
		}
	}

	deleteRuns := func(apps []*v1beta2.SparkApplication) error {
		for _, app := range apps {
			// The run just recorded can be completed already. Keep it until its status is saved, or it would be started again.
			if app.Name == scheduledApp.Status.LastRunName {
				continue
			}
			if err := client.IgnoreNotFound(r.client.Delete(ctx, app, client.GracePeriodSeconds(0))); err != nil {
				return err
			}
		}
		return nil
	}

	historyLimit := 1
	if scheduledApp.Spec.SuccessfulRunHistoryLimit != nil {
		historyLimit = int(*scheduledApp.Spec.SuccessfulRunHistoryLimit)
	}

	toKeep, toDelete := bookkeepPastRuns(completedApps, historyLimit)
	scheduledApp.Status.PastSuccessfulRunNames = []string{}
	for _, app := range toKeep {
		scheduledApp.Status.PastSuccessfulRunNames = append(scheduledApp.Status.PastSuccessfulRunNames, app.Name)
	}
	if err := deleteRuns(toDelete); err != nil {
		return err
	}

	historyLimit = 1
	if scheduledApp.Spec.FailedRunHistoryLimit != nil {
		historyLimit = int(*scheduledApp.Spec.FailedRunHistoryLimit)
	}
	toKeep, toDelete = bookkeepPastRuns(failedApps, historyLimit)
	scheduledApp.Status.PastFailedRunNames = []string{}
	for _, app := range toKeep {
		scheduledApp.Status.PastFailedRunNames = append(scheduledApp.Status.PastFailedRunNames, app.Name)
	}
	if err := deleteRuns(toDelete); err != nil {
		return err
	}

	return nil
}

func (r *Reconciler) updateScheduledSparkApplicationStatus(ctx context.Context, old, scheduledApp *v1beta2.ScheduledSparkApplication) error {
	if equality.Semantic.DeepEqual(old.Status, scheduledApp.Status) {
		return nil
	}
	// logger.Info("Updating SchedulingSparkApplication", "name", scheduledApp.Name, "namespace", scheduledApp.Namespace, "status", scheduledApp.Status)
	if err := r.client.Status().Update(ctx, scheduledApp); err != nil {
		return fmt.Errorf("failed to update ScheduledSparkApplication status: %v", err)
	}

	return nil
}

// listSparkApplications lists SparkApplications with the schedule's name label in its namespace.
func (r *Reconciler) listSparkApplications(app *v1beta2.ScheduledSparkApplication) ([]*v1beta2.SparkApplication, error) {
	set := labels.Set{common.LabelScheduledSparkAppName: app.Name}
	appList := &v1beta2.SparkApplicationList{}
	if err := r.client.List(context.TODO(), appList, client.InNamespace(app.Namespace), client.MatchingLabels(set)); err != nil {
		return nil, fmt.Errorf("failed to list SparkApplications: %v", err)
	}
	apps := []*v1beta2.SparkApplication{}
	for _, item := range appList.Items {
		apps = append(apps, &item)
	}
	return apps, nil
}

// sortSparkApplicationsInPlace sorts the given slice of SparkApplication in place by the decreasing order of creation timestamp.
func sortSparkApplicationsInPlace(apps []*v1beta2.SparkApplication) {
	sort.Slice(apps, func(i, j int) bool {
		return apps[i].CreationTimestamp.After(apps[j].CreationTimestamp.Time)
	})
}

// bookkeepPastRuns bookkeeps the past runs of the given SparkApplication slice.
func bookkeepPastRuns(apps []*v1beta2.SparkApplication, limit int) ([]*v1beta2.SparkApplication, []*v1beta2.SparkApplication) {
	// A negative limit would make apps[:limit] panic; treat it as 0.
	limit = max(limit, 0)
	if len(apps) <= limit {
		return apps, nil
	}
	sortSparkApplicationsInPlace(apps)
	toKeep := apps[:limit]
	toDelete := apps[limit:]
	return toKeep, toDelete
}

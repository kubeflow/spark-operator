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

package sparkapplication

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	extensionsv1beta1 "k8s.io/api/extensions/v1beta1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/internal/metrics"
	"github.com/kubeflow/spark-operator/v2/internal/scheduler"
	"github.com/kubeflow/spark-operator/v2/internal/scheduler/kubescheduler"
	"github.com/kubeflow/spark-operator/v2/internal/scheduler/volcano"
	"github.com/kubeflow/spark-operator/v2/internal/scheduler/yunikorn"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
	"github.com/kubeflow/spark-operator/v2/pkg/features"
	"github.com/kubeflow/spark-operator/v2/pkg/util"
)

// Options defines the options of the controller.
type Options struct {
	Namespaces            []string
	NamespaceSelector     string
	EnableUIService       bool
	IngressClassName      string
	IngressURLFormat      string
	IngressTLS            []networkingv1.IngressTLS
	IngressAnnotations    map[string]string
	DefaultBatchScheduler string

	DriverPodCreationGracePeriod time.Duration

	KubeSchedulerNames []string

	SparkApplicationMetrics *metrics.SparkApplicationMetrics
	SparkExecutorMetrics    *metrics.SparkExecutorMetrics

	MaxTrackedExecutorPerApp int

	// EnableDriverPDB gates creation of a PodDisruptionBudget for the driver pod.
	// When false, the reconciler will not create or delete a PDB regardless of
	// the SparkApplication spec. Defaults to false.
	EnableDriverPDB bool

	// DefaultTimeToLiveSeconds is the normalized operator-wide default TTL (in seconds)
	// applied to terminated SparkApplications that do not set spec.timeToLiveSeconds when
	// the value is > 0. It is a cleanup-only fallback and never modifies the spec.
	DefaultTimeToLiveSeconds int64

	// DefaultServiceAccount is the name of the service account used by the driver pod
	// when the SparkApplication does not specify one. An empty value disables the fallback.
	DefaultServiceAccount string
}

// Reconciler reconciles a SparkApplication object.
type Reconciler struct {
	manager   ctrl.Manager
	scheme    *runtime.Scheme
	client    client.Client
	recorder  events.EventRecorder
	registry  *scheduler.Registry
	submitter SparkApplicationSubmitter
	options   Options
}

// Reconciler implements reconcile.Reconciler.
var _ reconcile.Reconciler = &Reconciler{}

// NewReconciler creates a new Reconciler instance.
func NewReconciler(
	manager ctrl.Manager,
	scheme *runtime.Scheme,
	client client.Client,
	recorder events.EventRecorder,
	registry *scheduler.Registry,
	submitter SparkApplicationSubmitter,
	options Options,
) *Reconciler {
	return &Reconciler{
		manager:   manager,
		scheme:    scheme,
		client:    client,
		recorder:  recorder,
		registry:  registry,
		submitter: submitter,
		options:   options,
	}
}

// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=services,verbs=get;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;update;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;update;patch
// +kubebuilder:rbac:groups=extensions,resources=ingresses,verbs=get;create;update;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingresses,verbs=get;create;update;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=create;patch
// +kubebuilder:rbac:groups=apiextensions.k8s.io,resources=customresourcedefinitions,verbs=get
// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=sparkapplications,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=sparkapplications/status,verbs=update
// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=sparkapplications/finalizers,verbs=update
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;delete

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the SparkApplication object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.18.2/pkg/reconcile

// Reconcile handles Create, Update and Delete events of the custom resource.
// State Machine for SparkApplication:
// NOTE:
//   - Suspending can be transitioned from any state except for Terminated(Failed or Completed) and Suspended
//     by setting Spec.Suspend=True (depicted in ** in below diagram)
//
// +--------------------------------------------------------------------------------------------------------------------+
// |        +---------------------------------------------------------------------------------------------+             |
// |        |       +----------+                                                                          |             |
// |        |       |          |                                                                          |             |
// |        |       |          |                                                                          |             |
// |        |       |Submission|                                                                          |             |
// |        |  +---->  Failed  +----+------------------------------------------------------------------+  |             |
// |        |  |    |          |    |                                                                  |  |             |
// |        |  |    |          |    |                                                                  |  |             |
// |        |  |    +----^-----+    |  +-----------------------------------------+                     |  |             |
// |        |  |         |          |  |                                         |                     |  |             |
// |        |  |         |          |  |                                         |                     |  |             |
// |      +-+--+----+    |    +-----v--+-+          +----------+           +-----v-----+          +----v--v--+          |
// |      |         |    |    |          |          |          |           |           |          |          |          |
// |      |         |    |    |          |          |          |           |           |          |          |          |
// |      |   New   +---------> Submitted+----------> Running  +----------->  Failing  +---------->  Failed  |          |
// |      |         |    |    |          |          |          |           |           |          |          |          |
// |      |         |    |    |          |          |          |           |           |          |          |          |
// |      |         |    |    |          |          |          |           |           |          |          |          |
// |      +---------+    |    +----^--^--+          +-----+----+           +-----+-----+          +----------+          |
// |                     |         |  |                   |                      |                                      |
// |                     |         |  +------+            |                      |                                      |
// |    +------------+   |         |         |   +-------------------------------+                                      |
// |    |            |   |   +-----+-----+   |   |        |                +-----------+          +----------+          |
// |    |            |   |   |  Pending  |   |   |        |                |           |          |          |          |
// |    |            |   +---+   Rerun   <-------+        +---------------->Succeeding +---------->Completed |          |
// |    |Invalidating|       |           <-------+                         |           |          |          |          |
// |    |            +------->           |   |   |                         |           |          |          |          |
// |    |            |       |           |   |   |                         |           |          |          |          |
// |    |            |       +-----------+   |   |                         +-----+-----+          +----------+          |
// |    +------------+                       |   |                               |                                      |
// |                                         |   |                               |                                      |
// |                                         |   +-------------------------------+                                      |
// |                                         |                                                                          |
// |                                   +-----+----+      +-----------+      +------------+         +----+               |
// |                                   |          |      |           |      |            |         |    |               |
// |                                   |          |      |           |      |            |         |    |               |
// |                                   | Resuming <----- + Suspended <------+ Suspending <---------+ ** |               |
// |                                   |          |      |           |      |            |         |    |               |
// |                                   |          |      |           |      |            |         |    |               |
// |                                   +----------+      +-----------+      +------------+         +----+               |
// |                                                                                                                    |
// +--------------------------------------------------------------------------------------------------------------------+
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	app, err := r.getSparkApplication(ctx, key)
	if err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{Requeue: true}, err
	}

	logger.Info("Reconciling SparkApplication", "state", app.Status.AppState.State)
	defer logger.Info("Finished reconciling SparkApplication")

	if app.Spec.ManagedBy != nil && *app.Spec.ManagedBy != common.SparkOperatorManagerName {
		logger.Info(
			"Skipping reconciliation: managed by external controller",
			"managedBy", *app.Spec.ManagedBy,
		)
		return ctrl.Result{}, nil
	}

	// Check if the spark application is being deleted
	if !app.DeletionTimestamp.IsZero() {
		return r.handleSparkApplicationDeletion(ctx, req)
	}

	if ptr.Deref(app.Spec.Suspend, false) {
		if !util.IsTerminated(app) &&
			app.Status.AppState.State != v1beta2.ApplicationStateSuspended &&
			app.Status.AppState.State != v1beta2.ApplicationStateSuspending {
			return r.transitionToSuspending(ctx, req)
		}
	}

	switch app.Status.AppState.State {
	case v1beta2.ApplicationStateNew:
		return r.reconcileNewSparkApplication(ctx, req)
	case v1beta2.ApplicationStateSubmitted:
		return r.reconcileSubmittedSparkApplication(ctx, req)
	case v1beta2.ApplicationStateFailedSubmission:
		return r.reconcileFailedSubmissionSparkApplication(ctx, req)
	case v1beta2.ApplicationStateRunning:
		return r.reconcileRunningSparkApplication(ctx, req)
	case v1beta2.ApplicationStatePendingRerun:
		return r.reconcilePendingRerunSparkApplication(ctx, req)
	case v1beta2.ApplicationStateInvalidating:
		return r.reconcileInvalidatingSparkApplication(ctx, req)
	case v1beta2.ApplicationStateSucceeding:
		return r.reconcileSucceedingSparkApplication(ctx, req)
	case v1beta2.ApplicationStateFailing:
		return r.reconcileFailingSparkApplication(ctx, req)
	case v1beta2.ApplicationStateCompleted:
		return r.reconcileCompletedSparkApplication(ctx, req)
	case v1beta2.ApplicationStateFailed:
		return r.reconcileFailedSparkApplication(ctx, req)
	case v1beta2.ApplicationStateUnknown:
		return r.reconcileUnknownSparkApplication(ctx, req)
	case v1beta2.ApplicationStateSuspended:
		return r.reconcileSuspendedSparkApplication(ctx, req)
	case v1beta2.ApplicationStateSuspending:
		return r.reconcileSuspendingSparkApplication(ctx, req)
	case v1beta2.ApplicationStateResuming:
		return r.reconcileResumingSparkApplication(ctx, req)
	}
	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, options controller.Options) error {
	kind := "SparkApplication"
	name := strings.ToLower(kind)

	// Use a custom log constructor.
	options.LogConstructor = util.NewLogConstructor(mgr.GetLogger(), kind)

	// Create event filters with error handling
	podEventFilter, err := newSparkPodEventFilter(
		mgr.GetClient(),
		r.options.Namespaces,
		r.options.NamespaceSelector,
	)
	if err != nil {
		return fmt.Errorf("failed to create spark pod event filter: %v", err)
	}
	podEventHandler := NewSparkPodEventHandler(mgr.GetClient(), r.options.SparkExecutorMetrics)

	appEventFilter, err := NewSparkApplicationEventFilter(
		mgr.GetClient(),
		mgr.GetEventRecorder("spark-application-event-handler"),
		r.options.Namespaces,
		r.options.NamespaceSelector,
		r.options.DefaultTimeToLiveSeconds,
	)
	if err != nil {
		return fmt.Errorf("failed to create spark application event filter: %v", err)
	}

	ctrlBuilder := ctrl.NewControllerManagedBy(mgr).
		Named(name).
		Watches(
			&corev1.Pod{},
			podEventHandler,
			builder.WithPredicates(podEventFilter),
		).
		Watches(
			&v1beta2.SparkApplication{},
			NewSparkApplicationEventHandler(r.options.SparkApplicationMetrics),
			builder.WithPredicates(appEventFilter),
		)

	// Watch owned driver PDBs so an edit/delete re-enqueues the owning
	// SparkApplication. Only wired when the feature is on.
	if r.options.EnableDriverPDB {
		ctrlBuilder = ctrlBuilder.Watches(
			&policyv1.PodDisruptionBudget{},
			handler.EnqueueRequestForOwner(
				mgr.GetScheme(),
				mgr.GetRESTMapper(),
				&v1beta2.SparkApplication{},
				handler.OnlyControllerOwner(),
			),
		)
	}

	return ctrlBuilder.
		WithOptions(options).
		Complete(r)
}

func (r *Reconciler) handleSparkApplicationDeletion(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	app, err := r.getSparkApplication(ctx, key)
	if err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{Requeue: true}, err
	}

	if err := r.deleteSparkResources(ctx, app); err != nil {
		logger.Error(err, "Failed to delete resources associated with SparkApplication")
		return ctrl.Result{Requeue: true}, err
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) reconcileNewSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStateNew {
				return nil
			}
			app := old.DeepCopy()

			r.submitSparkApplication(ctx, app)
			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}
			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return ctrl.Result{Requeue: true}, retryErr
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) reconcileSubmittedSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStateSubmitted {
				return nil
			}
			app := old.DeepCopy()

			if err := r.updateSparkApplicationState(ctx, app); err != nil {
				return err
			}

			// Converge the driver PDB to spec on every Submitted-state pass.
			// Bubbles up so controller-runtime backoff retries transient
			// API failures.
			if err := r.ensureDriverPDB(ctx, app); err != nil {
				return fmt.Errorf("failed to ensure driver PDB: %v", err)
			}

			// Create web UI service for spark applications if enabled.
			if r.options.EnableUIService {
				service, err := r.createWebUIService(ctx, app)
				if err != nil {
					return fmt.Errorf("failed to create web UI service: %v", err)
				}
				app.Status.DriverInfo.WebUIServiceName = service.serviceName
				app.Status.DriverInfo.WebUIPort = service.servicePort
				app.Status.DriverInfo.WebUIAddress = fmt.Sprintf("%s:%d", service.serviceIP, app.Status.DriverInfo.WebUIPort)

				// Create UI Ingress if ingress-format is set.
				if r.options.IngressURLFormat != "" {
					// We are going to want to use an ingress url.
					ingressURL, err := getDriverIngressURL(r.options.IngressURLFormat, app)
					if err != nil {
						return fmt.Errorf("failed to get ingress url: %v", err)
					}
					ingress, err := r.createWebUIIngress(ctx, app, *service, ingressURL, r.options.IngressClassName, r.options.IngressTLS, r.options.IngressAnnotations)
					if err != nil {
						return fmt.Errorf("failed to create web UI ingress: %v", err)
					}
					app.Status.DriverInfo.WebUIIngressAddress = ingress.ingressURL.String()
					app.Status.DriverInfo.WebUIIngressName = ingress.ingressName
				}
			}

			for _, driverIngressConfiguration := range app.Spec.DriverIngressOptions {
				service, err := r.createDriverIngressServiceFromConfiguration(ctx, app, &driverIngressConfiguration)
				if err != nil {
					return fmt.Errorf("failed to create driver ingress service for SparkApplication: %v", err)
				}
				// Create ingress if ingress-format is set.
				if driverIngressConfiguration.IngressURLFormat != "" {
					// We are going to want to use an ingress url.
					ingressURL, err := getDriverIngressURL(driverIngressConfiguration.IngressURLFormat, app)
					if err != nil {
						return fmt.Errorf("failed to get driver ingress url: %v", err)
					}
					_, err = r.createDriverIngress(ctx, app, &driverIngressConfiguration, *service, ingressURL, r.options.IngressClassName, r.options.IngressTLS, r.options.IngressAnnotations)
					if err != nil {
						return fmt.Errorf("failed to create driver ingress: %v", err)
					}
				}
			}

			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}

			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return ctrl.Result{}, retryErr
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) reconcileFailedSubmissionSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName

	var result ctrl.Result

	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStateFailedSubmission {
				return nil
			}
			app := old.DeepCopy()

			if util.ShouldRetry(app) {
				timeUntilNextRetryDue, err := util.TimeUntilNextRetryDue(app)
				if err != nil {
					return err
				}
				if timeUntilNextRetryDue <= 0 {
					if r.validateSparkResourceDeletion(ctx, app) {
						r.submitSparkApplication(ctx, app)
					} else {
						if err := r.deleteSparkResources(ctx, app); err != nil {
							logger.Error(err, "failed to delete resources associated with SparkApplication")
						}
						return fmt.Errorf("resources associated with SparkApplication name: %s namespace: %s, needed to be deleted", app.Name, app.Namespace)
					}
				} else {
					// If we're waiting before retrying then reconcile will not modify anything, so we need to requeue.
					result.RequeueAfter = timeUntilNextRetryDue
				}
			} else {
				app.Status.AppState.State = v1beta2.ApplicationStateFailed
				app.Status.TerminationTime = metav1.Now()
				r.recordSparkApplicationEvent(app)
			}

			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}
			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return result, retryErr
	}
	return result, nil
}

func (r *Reconciler) reconcileRunningSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStateRunning {
				return nil
			}
			app := old.DeepCopy()

			if err := r.updateSparkApplicationState(ctx, app); err != nil {
				return err
			}

			// Converge the driver PDB to spec on every Running-state pass.
			// Recovers PDBs missed because the operator was restarted with
			// the gate flipped on after the app was already submitted, and
			// picks up live spec flips on running apps.
			if err := r.ensureDriverPDB(ctx, app); err != nil {
				return fmt.Errorf("failed to ensure driver PDB: %v", err)
			}

			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}

			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return ctrl.Result{}, retryErr
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) reconcilePendingRerunSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStatePendingRerun {
				return nil
			}
			app := old.DeepCopy()

			// The executors of the previous run are being deleted; their counts follow them.
			if err := r.refreshExecutorCounts(ctx, app); err != nil {
				return err
			}

			logger.Info("Pending rerun SparkApplication", "state", app.Status.AppState.State)
			if r.validateSparkResourceDeletion(ctx, app) {
				logger.Info("Successfully deleted resources associated with SparkApplication", "state", app.Status.AppState.State)
				r.recordSparkApplicationEvent(app)
				r.submitSparkApplication(ctx, app)
			} else {
				logger.Info("Resources associated with SparkApplication still exist")
			}
			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}
			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return ctrl.Result{}, retryErr
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) reconcileInvalidatingSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStateInvalidating {
				return nil
			}
			app := old.DeepCopy()

			// Invalidate the current run and enqueue the SparkApplication for re-execution.
			if err := r.deleteSparkResources(ctx, app); err != nil {
				logger.Error(err, "Failed to delete resources associated with SparkApplication")
			} else {
				r.resetSparkApplicationStatus(app)
				app.Status.AppState.State = v1beta2.ApplicationStatePendingRerun
			}
			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}
			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return ctrl.Result{}, retryErr
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) reconcileSucceedingSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStateSucceeding {
				return nil
			}
			app := old.DeepCopy()

			if util.ShouldRetry(app) {
				if err := r.deleteSparkResources(ctx, app); err != nil {
					logger.Error(err, "failed to delete spark resources")
					return err
				}
				r.resetSparkApplicationStatus(app)
				app.Status.AppState.State = v1beta2.ApplicationStatePendingRerun
			} else {
				app.Status.AppState.State = v1beta2.ApplicationStateCompleted
			}
			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}
			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return ctrl.Result{}, retryErr
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) reconcileFailingSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName

	var result ctrl.Result

	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStateFailing {
				return nil
			}
			app := old.DeepCopy()

			if util.ShouldRetry(app) {
				timeUntilNextRetryDue, err := util.TimeUntilNextRetryDue(app)
				if err != nil {
					return err
				}
				if timeUntilNextRetryDue <= 0 {
					if err := r.deleteSparkResources(ctx, app); err != nil {
						logger.Error(err, "failed to delete spark resources")
						return err
					}
					r.resetSparkApplicationStatus(app)
					app.Status.AppState.State = v1beta2.ApplicationStatePendingRerun
				} else {
					// If we're waiting before retrying then reconcile will not modify anything, so we need to requeue.
					result.RequeueAfter = timeUntilNextRetryDue
				}
			} else {
				app.Status.AppState.State = v1beta2.ApplicationStateFailed
			}
			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}
			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return result, retryErr
	}
	return result, nil
}

func (r *Reconciler) reconcileCompletedSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return r.reconcileTerminatedSparkApplication(ctx, req)
}

func (r *Reconciler) reconcileFailedSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return r.reconcileTerminatedSparkApplication(ctx, req)
}

func (r *Reconciler) reconcileTerminatedSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	old, err := r.getSparkApplication(ctx, key)
	if err != nil {
		return ctrl.Result{Requeue: true}, err
	}

	app := old.DeepCopy()
	if !util.IsTerminated(app) {
		return ctrl.Result{}, nil
	}

	effectiveTTLSeconds, usedDefault := util.EffectiveTimeToLiveSeconds(app, r.options.DefaultTimeToLiveSeconds)

	if util.IsExpired(app, effectiveTTLSeconds) {
		if usedDefault {
			logger.Info("Deleting expired SparkApplication using operator default TTL",
				"ttlSeconds", *effectiveTTLSeconds, "state", app.Status.AppState.State)
		} else {
			logger.Info("Deleting expired SparkApplication", "state", app.Status.AppState.State)
		}
		if err := r.client.Delete(ctx, app); err != nil {
			return ctrl.Result{Requeue: true}, err
		}
		return ctrl.Result{}, nil
	}

	if err := r.updateExecutorStateAndCounts(ctx, app); err != nil {
		return ctrl.Result{Requeue: true}, err
	}

	if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
		// The informer cache can lag behind the previous status update; requeue until it catches up.
		if errors.IsConflict(err) {
			logger.V(1).Info("Conflict updating SparkApplication status, requeueing", "state", app.Status.AppState.State)
			return ctrl.Result{Requeue: true}, nil
		}
		return ctrl.Result{Requeue: true}, err
	}

	if err := r.cleanUpOnTermination(ctx, old, app); err != nil {
		logger.Error(err, "Failed to clean up resources for SparkApplication", "state", old.Status.AppState.State)
		return ctrl.Result{Requeue: true}, err
	}

	// If termination time or effective TTL is not set, will not requeue this application.
	if app.Status.TerminationTime.IsZero() || effectiveTTLSeconds == nil || *effectiveTTLSeconds <= 0 {
		return ctrl.Result{}, nil
	}

	// Otherwise, requeue the application for subsequent deletion.
	now := time.Now()
	ttl := time.Duration(*effectiveTTLSeconds) * time.Second
	survival := now.Sub(app.Status.TerminationTime.Time)

	// If survival time is greater than TTL, requeue the application immediately.
	if survival >= ttl {
		return ctrl.Result{Requeue: true}, nil
	}
	// Otherwise, requeue the application after (TTL - survival) seconds.
	return ctrl.Result{RequeueAfter: ttl - survival}, nil
}

func (r *Reconciler) reconcileUnknownSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStateUnknown {
				return nil
			}
			app := old.DeepCopy()

			if err := r.updateSparkApplicationState(ctx, app); err != nil {
				return err
			}
			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}
			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return ctrl.Result{}, retryErr
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) reconcileSuspendingSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStateSuspending {
				return nil
			}
			app := old.DeepCopy()

			r.recordSparkApplicationEvent(app)

			if err := r.deleteSparkResources(ctx, app); err != nil {
				logger.Error(err, "failed to delete spark resources")
				return err
			}

			app.Status.AppState = v1beta2.ApplicationState{
				State: v1beta2.ApplicationStateSuspended,
			}
			r.resetSparkApplicationStatus(app)

			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}
			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return ctrl.Result{}, retryErr
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) reconcileSuspendedSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStateSuspended {
				return nil
			}
			app := old.DeepCopy()

			// The executors are being deleted; their counts follow them.
			if err := r.refreshExecutorCounts(ctx, app); err != nil {
				return err
			}

			if r.validateSparkResourceDeletion(ctx, app) {
				logger.Info("Successfully deleted resources associated with SparkApplication", "state", app.Status.AppState.State)
				r.resetSparkApplicationStatus(app)
				r.recordSparkApplicationEvent(app)
				if !ptr.Deref(app.Spec.Suspend, false) {
					app.Status.AppState = v1beta2.ApplicationState{
						State: v1beta2.ApplicationStateResuming,
					}
				}
			} else {
				logger.Info("Resources associated with SparkApplication still exist")
			}
			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}
			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return ctrl.Result{}, retryErr
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) reconcileResumingSparkApplication(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			if old.Status.AppState.State != v1beta2.ApplicationStateResuming {
				return nil
			}
			app := old.DeepCopy()

			r.recordSparkApplicationEvent(app)

			r.submitSparkApplication(ctx, app)
			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}
			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return ctrl.Result{Requeue: true}, retryErr
	}
	return ctrl.Result{}, nil
}

func (r *Reconciler) transitionToSuspending(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	key := req.NamespacedName
	retryErr := retry.RetryOnConflict(
		retry.DefaultRetry,
		func() error {
			old, err := r.getSparkApplication(ctx, key)
			if err != nil {
				return err
			}
			app := old.DeepCopy()

			app.Status.AppState.State = v1beta2.ApplicationStateSuspending
			if err := r.updateSparkApplicationStatus(ctx, old, app); err != nil {
				return err
			}

			return nil
		},
	)
	if retryErr != nil {
		logger.Error(retryErr, "Failed to reconcile SparkApplication")
		return ctrl.Result{Requeue: true}, retryErr
	}
	return ctrl.Result{}, nil
}

// getSparkApplication gets the SparkApplication with the given name and namespace.
func (r *Reconciler) getSparkApplication(ctx context.Context, key types.NamespacedName) (*v1beta2.SparkApplication, error) {
	app := &v1beta2.SparkApplication{}
	if err := r.client.Get(ctx, key, app); err != nil {
		return nil, err
	}
	return app, nil
}

// submitSparkApplication creates a new submission for the given SparkApplication and submits it using spark-submit.
// The submission result are recorded in app.Status.{AppState,ExecutionAttempts}.
func (r *Reconciler) submitSparkApplication(ctx context.Context, app *v1beta2.SparkApplication) {
	logger := log.FromContext(ctx)
	logger.Info("Submitting SparkApplication", "state", app.Status.AppState.State)

	// SubmissionID must be set before creating any resources to ensure all the resources are labeled.
	app.Status.SubmissionID = uuid.New().String()
	app.Status.DriverInfo.PodName = util.GetDriverPodName(app)
	app.Status.LastSubmissionAttemptTime = metav1.Now()
	app.Status.SubmissionAttempts = app.Status.SubmissionAttempts + 1

	var submitErr error
	defer func() {
		if submitErr == nil {
			app.Status.AppState = v1beta2.ApplicationState{
				State: v1beta2.ApplicationStateSubmitted,
			}
			app.Status.ExecutionAttempts = app.Status.ExecutionAttempts + 1
		} else {
			logger.Info("Failed to submit SparkApplication", "state", app.Status.AppState.State, "error", submitErr)
			app.Status.AppState = v1beta2.ApplicationState{
				State:        v1beta2.ApplicationStateFailedSubmission,
				ErrorMessage: submitErr.Error(),
			}
		}
		r.recordSparkApplicationEvent(app)
	}()

	if app.Spec.Mode == v1beta2.DeployModeClient || app.Spec.Mode == v1beta2.DeployModeInClusterClient {
		submitErr = fmt.Errorf("%q mode is no longer supported; use cluster mode or SparkConnect instead", app.Spec.Mode)
		return
	}

	if err := r.configWebUI(ctx, app); err != nil {
		submitErr = fmt.Errorf("failed to configure web UI: %v", err)
		return
	}

	if util.PrometheusMonitoringEnabled(app) {
		logger.Info("Configure Prometheus monitoring for SparkApplication")
		if err := configPrometheusMonitoring(ctx, app, r.client); err != nil {
			submitErr = fmt.Errorf("failed to configure Prometheus monitoring: %v", err)
			return
		}
	}

	// Use batch scheduler to perform scheduling task before submitting (before build command arguments).
	if needScheduling, scheduler, err := r.shouldDoBatchScheduling(ctx, app); err != nil {
		submitErr = fmt.Errorf("failed during batch scheduler setup or check: %v", err)
		return
	} else if needScheduling {
		logger.Info("Do batch scheduling for SparkApplication")
		if err := scheduler.Schedule(app); err != nil {
			submitErr = fmt.Errorf("failed to process batch scheduler: %v", err)
			return
		}
	}

	defer func() {
		if err := r.cleanUpPodTemplateFiles(ctx, app); err != nil {
			logger.Error(err, "failed to clean up pod template files")
		}
	}()

	// Fall back to the operator-level default service account when neither the SparkApplication
	// nor its driver pod template specifies one. This is applied to a copy of the application so
	// that the fallback is never written back to the custom resource.
	submitApp := util.ApplyDefaultDriverServiceAccount(app, r.options.DefaultServiceAccount)
	if submitApp != app {
		logger.Info("Applied default driver service account", "serviceAccount", r.options.DefaultServiceAccount)
	}

	if err := r.submitter.Submit(ctx, submitApp); err != nil {
		r.recordSparkApplicationEvent(app)
		submitErr = fmt.Errorf("failed to submit spark application: %v", err)
		return
	}

	// Driver PDB creation lives in the Submitted/Running reconcile loops via
	// ensureDriverPDB. Doing it here would couple PDB-create errors to the
	// submit-or-FailedSubmission state machine - the deferred above flips the
	// app to FailedSubmission on any non-nil submitErr, which would corrupt
	// the state of an already-running app if the post-submit PDB call failed.
}

// updateDriverState finds the driver pod of the application
// and updates the driver state based on the current phase of the pod.
func (r *Reconciler) updateDriverState(ctx context.Context, app *v1beta2.SparkApplication) error {
	// Either the driver pod doesn't exist yet or its name has not been updated.
	if app.Status.DriverInfo.PodName == "" {
		return fmt.Errorf("empty driver pod name with application state %s", app.Status.AppState.State)
	}

	driverPod, err := r.getDriverPod(ctx, app)
	if err != nil {
		return err
	}

	if driverPod == nil {
		if app.Status.AppState.State != v1beta2.ApplicationStateSubmitted || metav1.Now().Sub(app.Status.LastSubmissionAttemptTime.Time) > r.options.DriverPodCreationGracePeriod {
			r.recorder.Eventf(
				app,
				nil,
				corev1.EventTypeWarning,
				common.EventSparkDriverNotFound,
				"Reconcile",
				"Driver pod %s not found after grace period %v, marking application as Failing",
				app.Status.DriverInfo.PodName,
				r.options.DriverPodCreationGracePeriod,
			)
			logger := log.FromContext(ctx)
			if app.Status.AppState.State == v1beta2.ApplicationStateSubmitted {
				logger.Info("Driver pod not found after creation grace period; marking SparkApplication as Failing",
					"driverPodName", app.Status.DriverInfo.PodName,
					"lastSubmissionAttemptTime", app.Status.LastSubmissionAttemptTime,
					"gracePeriod", r.options.DriverPodCreationGracePeriod,
				)
			} else {
				logger.Info("Driver pod not found; marking SparkApplication as Failing",
					"driverPodName", app.Status.DriverInfo.PodName,
					"previousState", app.Status.AppState.State,
				)
			}
			app.Status.AppState.State = v1beta2.ApplicationStateFailing
			app.Status.AppState.ErrorMessage = "driver pod not found"
			app.Status.TerminationTime = metav1.Now()
			return nil
		}
		return fmt.Errorf("driver pod not found, while inside the grace period. Grace period of %v expires at %v", r.options.DriverPodCreationGracePeriod, app.Status.LastSubmissionAttemptTime.Add(r.options.DriverPodCreationGracePeriod))
	}

	app.Status.SparkApplicationID = util.GetSparkApplicationID(driverPod)
	driverState := util.GetDriverState(driverPod)
	if util.IsDriverTerminated(driverState) {
		if app.Status.TerminationTime.IsZero() {
			app.Status.TerminationTime = metav1.Now()
		}
		if driverState == v1beta2.DriverStateFailed {
			if state := util.GetDriverContainerTerminatedState(driverPod); state != nil {
				if state.ExitCode != 0 {
					app.Status.AppState.ErrorMessage = fmt.Sprintf("driver container failed with ExitCode: %d, Reason: %s", state.ExitCode, state.Reason)
				}
			} else {
				app.Status.AppState.ErrorMessage = "driver container status missing"
			}
		}
	}

	newState := util.DriverStateToApplicationState(driverState)
	// Only record a driver event if the application state (derived from the driver pod phase) has changed.
	if newState != app.Status.AppState.State {
		r.recordDriverEvent(app, driverState, driverPod.Name)
		app.Status.AppState.State = newState
	}

	return nil
}

// updateExecutorState updates the executor state of the application based on the current phase
// of its executor pods.
func (r *Reconciler) updateExecutorState(ctx context.Context, app *v1beta2.SparkApplication, pods []corev1.Pod) {
	logger := log.FromContext(ctx)

	executorStateMap := make(map[string]v1beta2.ExecutorState)
	var executorApplicationID string
	for _, pod := range pods {
		if util.IsExecutorPod(&pod) {
			// If the executor number is higher than the `MaxTrackedExecutorPerApp` we want to stop persisting executors
			if executorID, _ := strconv.Atoi(util.GetSparkExecutorID(&pod)); executorID > r.options.MaxTrackedExecutorPerApp {
				continue
			}
			newState := util.GetExecutorState(&pod)
			oldState, exists := app.Status.ExecutorState[pod.Name]
			// Only record an executor event if the executor state is new or it has changed.
			if !exists || newState != oldState {
				if newState == v1beta2.ExecutorStateFailed {
					execContainerState := util.GetExecutorContainerTerminatedState(&pod)
					if execContainerState != nil {
						r.recordExecutorEvent(app, newState, pod.Name, execContainerState.ExitCode, execContainerState.Reason, pod.Status.Message)
					} else {
						// If we can't find the container state,
						// we need to set the exitCode and the Reason to unambiguous values.
						r.recordExecutorEvent(app, newState, pod.Name, -1, "Unknown (Container not Found)", pod.Status.Message)
					}
				} else {
					r.recordExecutorEvent(app, newState, pod.Name)
				}
			}
			executorStateMap[pod.Name] = newState

			if executorApplicationID == "" {
				executorApplicationID = util.GetSparkApplicationID(&pod)
			}
		}
	}

	// ApplicationID label can be different on driver/executors. Prefer executor ApplicationID if set.
	// Refer https://issues.apache.org/jira/projects/SPARK/issues/SPARK-25922 for details.
	if executorApplicationID != "" {
		app.Status.SparkApplicationID = executorApplicationID
	}

	if app.Status.ExecutorState == nil {
		app.Status.ExecutorState = make(map[string]v1beta2.ExecutorState)
	}
	for name, state := range executorStateMap {
		app.Status.ExecutorState[name] = state
	}

	// Handle missing/deleted executors.
	for name, oldStatus := range app.Status.ExecutorState {
		_, exists := executorStateMap[name]
		if !util.IsExecutorTerminated(oldStatus) && !exists {
			if !util.IsDriverRunning(app) {
				// If ApplicationState is SUCCEEDING or COMPLETED, in other words, the driver pod has been completed
				// successfully. The executor pods terminate and are cleaned up, so we could not found
				// the executor pod, under this circumstances, we assume the executor pod are completed.
				if app.Status.AppState.State == v1beta2.ApplicationStateSucceeding ||
					app.Status.AppState.State == v1beta2.ApplicationStateCompleted {
					app.Status.ExecutorState[name] = v1beta2.ExecutorStateCompleted
				} else {
					logger.Info("Executor pod not found, assuming it was deleted", "name", name)
					app.Status.ExecutorState[name] = v1beta2.ExecutorStateFailed
				}
			} else {
				app.Status.ExecutorState[name] = v1beta2.ExecutorStateUnknown
			}
		}
	}
}

func (r *Reconciler) getExecutorPods(ctx context.Context, app *v1beta2.SparkApplication) (*corev1.PodList, error) {
	matchLabels := util.GetResourceLabels(app)
	matchLabels[common.LabelSparkRole] = common.SparkRoleExecutor
	pods := &corev1.PodList{}
	if err := r.client.List(ctx, pods, client.InNamespace(app.Namespace), client.MatchingLabels(matchLabels)); err != nil {
		return nil, fmt.Errorf("failed to get pods for SparkApplication %s/%s: %v", app.Namespace, app.Name, err)
	}
	return pods, nil
}

func (r *Reconciler) getDriverPod(ctx context.Context, app *v1beta2.SparkApplication) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	var err error

	key := types.NamespacedName{Namespace: app.Namespace, Name: app.Status.DriverInfo.PodName}
	err = r.client.Get(ctx, key, pod)
	if err == nil {
		return pod, nil
	}
	if !errors.IsNotFound(err) {
		return nil, fmt.Errorf("failed to get driver pod %s: %v", app.Status.DriverInfo.PodName, err)
	}

	return nil, nil
}

func (r *Reconciler) updateSparkApplicationState(ctx context.Context, app *v1beta2.SparkApplication) error {
	if err := r.updateDriverState(ctx, app); err != nil {
		return err
	}

	if err := r.updateExecutorStateAndCounts(ctx, app); err != nil {
		return err
	}

	return nil
}

// updateExecutorCounts counts the executor pods of the current submission in status.executors,
// from the pods rather than from ExecutorState. Counts of another submission are started over.
func updateExecutorCounts(app *v1beta2.SparkApplication, pods []corev1.Pod) {
	counts := v1beta2.ExecutorStatus{SubmissionID: app.Status.SubmissionID}
	for i := range pods {
		pod := &pods[i]
		if !util.IsExecutorPod(pod) {
			continue
		}
		if id, err := strconv.ParseInt(util.GetSparkExecutorID(pod), 10, 64); err == nil {
			counts.MaxExecutorID = max(counts.MaxExecutorID, id)
		}
		if pod.Status.Phase != corev1.PodPending && pod.Status.Phase != corev1.PodRunning {
			continue
		}
		if pod.DeletionTimestamp != nil {
			counts.Terminating++
			continue
		}
		counts.Active++
		if pod.Status.Phase == corev1.PodRunning && util.IsPodReady(pod) {
			counts.Ready++
		}
	}
	previous := app.Status.Executors
	switch {
	case previous != nil && previous.SubmissionID == counts.SubmissionID:
		// A running maximum, since the pods of removed executors can be gone.
		counts.MaxExecutorID = max(counts.MaxExecutorID, previous.MaxExecutorID)
	case counts.Active == 0 && counts.Terminating == 0 && counts.MaxExecutorID == 0:
		// Left unset until an executor pod of the submission is observed.
		app.Status.Executors = nil
		return
	}
	app.Status.Executors = &counts
}

// updateExecutorStateAndCounts lists the executor pods of the application once, and updates both
// its executor state and status.executors from them, so the two agree within a status write.
func (r *Reconciler) updateExecutorStateAndCounts(ctx context.Context, app *v1beta2.SparkApplication) error {
	podList, err := r.getExecutorPods(ctx, app)
	if err != nil {
		return err
	}
	r.updateExecutorState(ctx, app, podList.Items)
	r.updateExecutorCountsIfEnabled(app, podList.Items)
	return nil
}

// refreshExecutorCounts lists the executor pods of the application and updates status.executors
// from them.
func (r *Reconciler) refreshExecutorCounts(ctx context.Context, app *v1beta2.SparkApplication) error {
	if !features.Enabled(features.ExecutorCounts) {
		app.Status.Executors = nil
		return nil
	}
	podList, err := r.getExecutorPods(ctx, app)
	if err != nil {
		return err
	}
	updateExecutorCounts(app, podList.Items)
	return nil
}

// updateExecutorCountsIfEnabled updates status.executors from the executor pods, or clears it
// when the ExecutorCounts feature gate is disabled, so that counts recorded before they were disabled do not
// look current to a consumer.
func (r *Reconciler) updateExecutorCountsIfEnabled(app *v1beta2.SparkApplication, pods []corev1.Pod) {
	if !features.Enabled(features.ExecutorCounts) {
		app.Status.Executors = nil
		return
	}
	updateExecutorCounts(app, pods)
}

// updateSparkApplicationStatus updates the status of the SparkApplication if it differs from the old one.
func (r *Reconciler) updateSparkApplicationStatus(ctx context.Context, old, app *v1beta2.SparkApplication) error {
	if equality.Semantic.DeepEqual(old.Status, app.Status) {
		return nil
	}
	if err := r.client.Status().Update(ctx, app); err != nil {
		return err
	}
	return nil
}

// Delete the resources associated with the spark application.
func (r *Reconciler) deleteSparkResources(ctx context.Context, app *v1beta2.SparkApplication) error {
	// Drop the driver PDB first so an in-flight `kubectl drain` does not block on an orphaned PDB whose target pod is gone.
	if err := r.deleteDriverPDB(ctx, app); err != nil {
		return err
	}

	if err := r.deleteDriverPod(ctx, app); err != nil {
		return err
	}

	if err := r.deleteWebUIService(ctx, app); err != nil {
		return err
	}

	if err := r.deleteWebUIIngress(ctx, app); err != nil {
		return err
	}

	return nil
}

func (r *Reconciler) deleteDriverPod(ctx context.Context, app *v1beta2.SparkApplication) error {
	logger := log.FromContext(ctx)
	podName := app.Status.DriverInfo.PodName
	// Derive the driver pod name in case the driver pod name was not recorded in the status,
	// which could happen if the status update right after submission failed.
	if podName == "" {
		podName = util.GetDriverPodName(app)
	}

	logger.Info("Deleting driver pod", "pod", podName)
	if err := r.client.Delete(
		ctx,
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: app.Namespace,
			},
		},
	); err != nil && !errors.IsNotFound(err) {
		return err
	}

	return nil
}

func (r *Reconciler) deleteWebUIService(ctx context.Context, app *v1beta2.SparkApplication) error {
	logger := log.FromContext(ctx)
	svcName := app.Status.DriverInfo.WebUIServiceName
	if svcName == "" {
		return nil
	}
	logger.Info("Deleting Spark web UI service", "service", svcName)
	if err := r.client.Delete(
		ctx,
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:      svcName,
				Namespace: app.Namespace,
			},
		},
		&client.DeleteOptions{
			GracePeriodSeconds: ptr.To[int64](0),
		},
	); err != nil && !errors.IsNotFound(err) {
		return err
	}
	return nil
}

func (r *Reconciler) deleteWebUIIngress(ctx context.Context, app *v1beta2.SparkApplication) error {
	logger := log.FromContext(ctx)
	ingressName := app.Status.DriverInfo.WebUIIngressName
	if ingressName == "" {
		return nil
	}

	if util.IngressCapabilities.Has("networking.k8s.io/v1") {
		logger.Info("Deleting Spark web UI ingress", "ingress", ingressName)
		if err := r.client.Delete(
			ctx,
			&networkingv1.Ingress{
				ObjectMeta: metav1.ObjectMeta{
					Name:      ingressName,
					Namespace: app.Namespace,
				},
			},
			&client.DeleteOptions{
				GracePeriodSeconds: ptr.To[int64](0),
			},
		); err != nil && !errors.IsNotFound(err) {
			return err
		}
	}

	if util.IngressCapabilities.Has("extensions/v1beta1") {
		logger.Info("Deleting extensions/v1beta1 Spark UI Ingress", "name", ingressName)
		if err := r.client.Delete(
			context.TODO(),
			&extensionsv1beta1.Ingress{
				ObjectMeta: metav1.ObjectMeta{
					Name:      ingressName,
					Namespace: app.Namespace,
				},
			},
			&client.DeleteOptions{
				GracePeriodSeconds: ptr.To[int64](0),
			},
		); err != nil && !errors.IsNotFound(err) {
			return err
		}
	}

	return nil
}

// Validate that any Spark resources (driver/Service/Ingress) created for the application have been deleted.
func (r *Reconciler) validateSparkResourceDeletion(ctx context.Context, app *v1beta2.SparkApplication) bool {
	// Validate whether driver pod has been deleted.
	driverPodName := app.Status.DriverInfo.PodName
	// Derive the driver pod name in case the driver pod name was not recorded in the status,
	// which could happen if the status update right after submission failed.
	if driverPodName == "" {
		driverPodName = util.GetDriverPodName(app)
	}
	if err := r.client.Get(ctx, types.NamespacedName{Name: driverPodName, Namespace: app.Namespace}, &corev1.Pod{}); err == nil || !errors.IsNotFound(err) {
		return false
	}

	// Validate whether Spark web UI service has been deleted.
	sparkUIServiceName := app.Status.DriverInfo.WebUIServiceName
	if sparkUIServiceName != "" {
		if err := r.client.Get(ctx, types.NamespacedName{Name: sparkUIServiceName, Namespace: app.Namespace}, &corev1.Service{}); err == nil || !errors.IsNotFound(err) {
			return false
		}
	}

	// Validate whether Spark web UI ingress has been deleted.
	sparkUIIngressName := app.Status.DriverInfo.WebUIIngressName
	if sparkUIIngressName != "" {
		if err := r.client.Get(ctx, types.NamespacedName{Name: sparkUIIngressName, Namespace: app.Namespace}, &networkingv1.Ingress{}); err == nil || !errors.IsNotFound(err) {
			return false
		}
	}

	return true
}

func (r *Reconciler) recordSparkApplicationEvent(app *v1beta2.SparkApplication) {
	switch app.Status.AppState.State {
	case v1beta2.ApplicationStateNew:
		r.recorder.Eventf(
			app,
			nil,
			corev1.EventTypeNormal,
			common.EventSparkApplicationAdded,
			"Reconcile",
			"SparkApplication %s was added, enqueuing it for submission",
			app.Name,
		)
	case v1beta2.ApplicationStateSubmitted:
		r.recorder.Eventf(
			app,
			nil,
			corev1.EventTypeNormal,
			common.EventSparkApplicationSubmitted,
			"Reconcile",
			"SparkApplication %s was submitted successfully",
			app.Name,
		)
	case v1beta2.ApplicationStateFailedSubmission:
		r.recorder.Eventf(
			app,
			nil,
			corev1.EventTypeWarning,
			common.EventSparkApplicationSubmissionFailed,
			"Reconcile",
			"failed to submit SparkApplication %s: %s",
			app.Name,
			app.Status.AppState.ErrorMessage,
		)
	case v1beta2.ApplicationStateCompleted:
		r.recorder.Eventf(
			app,
			nil,
			corev1.EventTypeNormal,
			common.EventSparkApplicationCompleted,
			"Reconcile",
			"SparkApplication %s completed",
			app.Name,
		)
	case v1beta2.ApplicationStateFailed:
		r.recorder.Eventf(
			app,
			nil,
			corev1.EventTypeWarning,
			common.EventSparkApplicationFailed,
			"Reconcile",
			"SparkApplication %s failed: %s",
			app.Name,
			app.Status.AppState.ErrorMessage,
		)
	case v1beta2.ApplicationStatePendingRerun:
		r.recorder.Eventf(
			app,
			nil,
			corev1.EventTypeWarning,
			common.EventSparkApplicationPendingRerun,
			"Reconcile",
			"SparkApplication %s is pending rerun",
			app.Name,
		)
	case v1beta2.ApplicationStateSuspending:
		r.recorder.Eventf(
			app,
			nil,
			corev1.EventTypeWarning,
			common.EventSparkApplicationSuspending,
			"Reconcile",
			"SparkApplication %s is suspending",
			app.Name,
		)
	case v1beta2.ApplicationStateSuspended:
		r.recorder.Eventf(
			app,
			nil,
			corev1.EventTypeWarning,
			common.EventSparkApplicationSuspended,
			"Reconcile",
			"SparkApplication %s is suspended",
			app.Name,
		)
	case v1beta2.ApplicationStateResuming:
		r.recorder.Eventf(
			app,
			nil,
			corev1.EventTypeWarning,
			common.EventSparkApplicationResuming,
			"Reconcile",
			"SparkApplication %s is resuming",
			app.Name,
		)
	}
}

func (r *Reconciler) recordDriverEvent(app *v1beta2.SparkApplication, state v1beta2.DriverState, name string) {
	switch state {
	case v1beta2.DriverStatePending:
		r.recorder.Eventf(app, nil, corev1.EventTypeNormal, common.EventSparkDriverPending, "Reconcile", "Driver %s is pending", name)
	case v1beta2.DriverStateRunning:
		r.recorder.Eventf(app, nil, corev1.EventTypeNormal, common.EventSparkDriverRunning, "Reconcile", "Driver %s is running", name)
	case v1beta2.DriverStateCompleted:
		r.recorder.Eventf(app, nil, corev1.EventTypeNormal, common.EventSparkDriverCompleted, "Reconcile", "Driver %s completed", name)
	case v1beta2.DriverStateFailed:
		r.recorder.Eventf(app, nil, corev1.EventTypeWarning, common.EventSparkDriverFailed, "Reconcile", "Driver %s failed", name)
	case v1beta2.DriverStateUnknown:
		r.recorder.Eventf(app, nil, corev1.EventTypeWarning, common.EventSparkDriverUnknown, "Reconcile", "Driver %s in unknown state", name)
	}
}

func (r *Reconciler) recordExecutorEvent(app *v1beta2.SparkApplication, state v1beta2.ExecutorState, args ...any) {
	switch state {
	case v1beta2.ExecutorStatePending:
		r.recorder.Eventf(app, nil, corev1.EventTypeNormal, common.EventSparkExecutorPending, "Reconcile", "Executor %s is pending", args...)
	case v1beta2.ExecutorStateRunning:
		r.recorder.Eventf(app, nil, corev1.EventTypeNormal, common.EventSparkExecutorRunning, "Reconcile", "Executor %s is running", args...)
	case v1beta2.ExecutorStateCompleted:
		r.recorder.Eventf(app, nil, corev1.EventTypeNormal, common.EventSparkExecutorCompleted, "Reconcile", "Executor %s completed", args...)
	case v1beta2.ExecutorStateFailed:
		r.recorder.Eventf(app, nil, corev1.EventTypeWarning, common.EventSparkExecutorFailed, "Reconcile", "Executor %s failed with ExitCode: %d, Reason: %s, Pod Message: %s", args...)
	case v1beta2.ExecutorStateUnknown:
		r.recorder.Eventf(app, nil, corev1.EventTypeWarning, common.EventSparkExecutorUnknown, "Reconcile", "Executor %s in unknown state", args...)
	}
}

func (r *Reconciler) resetSparkApplicationStatus(app *v1beta2.SparkApplication) {
	status := &app.Status
	switch status.AppState.State {
	case v1beta2.ApplicationStateSucceeding, v1beta2.ApplicationStateFailing:
		status.SparkApplicationID = ""
		status.TerminationTime = metav1.Time{}
		status.AppState.ErrorMessage = ""
		status.DriverInfo = v1beta2.DriverInfo{}
		status.ExecutorState = nil
	case v1beta2.ApplicationStateInvalidating:
		status.SparkApplicationID = ""
		status.SubmissionAttempts = 0
		status.ExecutionAttempts = 0
		status.LastSubmissionAttemptTime = metav1.Time{}
		status.TerminationTime = metav1.Time{}
		status.AppState.ErrorMessage = ""
		status.DriverInfo = v1beta2.DriverInfo{}
		status.ExecutorState = nil
	case v1beta2.ApplicationStateSuspended:
		status.SparkApplicationID = ""
		status.AppState.ErrorMessage = ""
		status.DriverInfo = v1beta2.DriverInfo{}
		status.ExecutorState = nil
	}
}

func (r *Reconciler) shouldDoBatchScheduling(ctx context.Context, app *v1beta2.SparkApplication) (bool, scheduler.Interface, error) {
	// If batch scheduling isn't enabled
	if r.registry == nil {
		return false, nil, nil
	}

	schedulerName := r.options.DefaultBatchScheduler
	if app.Spec.BatchScheduler != nil && *app.Spec.BatchScheduler != "" {
		schedulerName = *app.Spec.BatchScheduler
	}

	// If both the default and app batch scheduler are unspecified or empty
	if schedulerName == "" {
		return false, nil, nil
	}

	var err error
	var scheduler scheduler.Interface

	switch schedulerName {
	case common.VolcanoSchedulerName:
		config := &volcano.Config{
			RestConfig: r.manager.GetConfig(),
		}
		scheduler, err = r.registry.GetScheduler(schedulerName, config)
	case yunikorn.SchedulerName:
		scheduler, err = r.registry.GetScheduler(schedulerName, nil)
	}

	for _, name := range r.options.KubeSchedulerNames {
		if schedulerName == name {
			config := &kubescheduler.Config{
				SchedulerName: name,
				Client:        r.manager.GetClient(),
			}
			scheduler, err = r.registry.GetScheduler(name, config)
		}
	}

	if err != nil || scheduler == nil {
		return false, nil, fmt.Errorf("failed to get scheduler %s: %v", schedulerName, err)
	}
	return scheduler.ShouldSchedule(app), scheduler, nil
}

// Clean up when the spark application is terminated.
func (r *Reconciler) cleanUpOnTermination(ctx context.Context, _, newApp *v1beta2.SparkApplication) error {
	if needScheduling, scheduler, _ := r.shouldDoBatchScheduling(ctx, newApp); needScheduling {
		if err := scheduler.Cleanup(newApp); err != nil {
			return err
		}
	}
	// The driver PDB no longer protects anything once the app reaches a
	// terminal state (the driver pod is Succeeded/Failed and ineligible for
	// disruption). Removing it here also covers the case where the operator
	// missed the Succeeding/Failing -> terminal transition (e.g. the
	// controller pod itself was drained), since cleanUpOnTermination runs on
	// every reconcile of an already-terminal app and deleteDriverPDB is
	// idempotent.
	if err := r.deleteDriverPDB(ctx, newApp); err != nil {
		return err
	}
	return nil
}

// cleanUpPodTemplateFiles cleans up the driver and executor pod template files.
func (r *Reconciler) cleanUpPodTemplateFiles(ctx context.Context, app *v1beta2.SparkApplication) error {
	logger := log.FromContext(ctx)
	path := fmt.Sprintf("/tmp/spark/%s", app.Status.SubmissionID)
	if err := os.RemoveAll(path); err != nil {
		if !os.IsNotExist(err) {
			return err
		}
	}
	logger.V(1).Info("Deleted pod template files", "path", path)
	return nil
}

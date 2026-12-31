/*
Copyright 2025 The Kubeflow Authors.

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

package sparkconnect

import (
	"context"
	stderrors "errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	"github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
	"github.com/kubeflow/spark-operator/v2/pkg/util"
)

const (
	ExecutorPodTemplateFileName = "executor-pod-template.yaml"
	serverPodReconcileFailed    = "ServerPodReconcileFailed"
	serverUITargetAnnotation    = common.LabelAnnotationPrefix + "web-ui-target-port"

	sparkConnectServerPort       = 15002
	sparkConnectDriverRPCPort    = 7078
	sparkConnectBlockManagerPort = 7079
	sparkConnectBindingPortKey   = "spark.connect.grpc.binding.port"

	// sparkConnectServerProcessName is passed as $0 to the entrypoint shell so that
	// shell diagnostics are attributed to a meaningful name.
	sparkConnectServerProcessName = "spark-connect-server"

	// sparkConnectServerEntrypointScript starts the Spark Connect server with the
	// arguments it receives. It contains no user-supplied data: POD_IP is read from
	// the downward API and wrapped in brackets when it is an IPv6 address, and the
	// generated options are forwarded verbatim through "$@".
	sparkConnectServerEntrypointScript = `host="${POD_IP}"
case "${host}" in
\[*) ;;
*:*) host="[${host}]" ;;
esac
exec "${SPARK_HOME}/sbin/start-connect-server.sh" "$@" --conf "spark.driver.host=${host}"
`
)

// Options defines the options of SparkConnect reconciler.
type Options struct {
	// A list of namespaces that should be watched.
	Namespaces        []string
	NamespaceSelector string

	// DefaultServiceAccount is the name of the service account used by the Spark Connect
	// server pod when neither the SparkConnect nor its server pod template specifies one.
	// An empty value disables the fallback.
	DefaultServiceAccount string
}

// Reconciler reconciles a SparkConnect object.
type Reconciler struct {
	manager  ctrl.Manager
	scheme   *runtime.Scheme
	client   client.Client
	recorder events.EventRecorder
	options  Options
}

// Reconciler implements the reconcile.Reconciler interface.
var _ reconcile.Reconciler = &Reconciler{}

// NewReconciler creates a new SparkConnect Reconciler.
func NewReconciler(
	manager ctrl.Manager,
	scheme *runtime.Scheme,
	client client.Client,
	recorder events.EventRecorder,
	options Options,
) *Reconciler {
	return &Reconciler{
		manager:  manager,
		scheme:   scheme,
		client:   client,
		recorder: recorder,
		options:  options,
	}
}

// SetupWithManager sets up the SparkConnect reconciler with the manager.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager, options controller.Options) error {
	kind := "SparkConnect"

	// Use a custom log constructor.
	options.LogConstructor = util.NewLogConstructor(mgr.GetLogger(), kind)

	// Create predicate before the builder chain.
	namespacePredicate, err := util.NewNamespacePredicate(
		r.client,
		r.options.Namespaces,
		r.options.NamespaceSelector,
	)
	if err != nil {
		return fmt.Errorf("failed to create namespace predicate: %w", err)
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.SparkConnect{}).
		Owns(
			&corev1.ConfigMap{},
			builder.WithPredicates(
				util.NewLabelPredicate(map[string]string{
					common.LabelCreatedBySparkOperator: "true",
				}),
			),
		).
		Owns(
			&corev1.Service{},
			builder.WithPredicates(
				util.NewLabelPredicate(map[string]string{
					common.LabelCreatedBySparkOperator: "true",
				}),
			),
		).
		Watches(
			&corev1.Pod{},
			&handler.TypedFuncs[client.Object, reconcile.Request]{
				CreateFunc: func(ctx context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
					labels := e.Object.GetLabels()
					name := labels[common.LabelSparkConnectName]
					if name != "" {
						key := types.NamespacedName{
							Namespace: e.Object.GetNamespace(),
							Name:      name,
						}
						q.Add(reconcile.Request{NamespacedName: key})
					}
				},
				UpdateFunc: func(ctx context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
					labels := e.ObjectNew.GetLabels()
					name := labels[common.LabelSparkConnectName]
					if name != "" {
						key := types.NamespacedName{
							Namespace: e.ObjectNew.GetNamespace(),
							Name:      name,
						}
						q.Add(reconcile.Request{NamespacedName: key})
					}
				},
				DeleteFunc: func(ctx context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
					labels := e.Object.GetLabels()
					name := labels[common.LabelSparkConnectName]
					if name != "" {
						key := types.NamespacedName{
							Namespace: e.Object.GetNamespace(),
							Name:      name,
						}
						q.Add(reconcile.Request{NamespacedName: key})
					}
				},
				GenericFunc: func(ctx context.Context, e event.TypedGenericEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
					labels := e.Object.GetLabels()
					name := labels[common.LabelSparkConnectName]
					if name != "" {
						key := types.NamespacedName{
							Namespace: e.Object.GetNamespace(),
							Name:      name,
						}
						q.Add(reconcile.Request{NamespacedName: key})
					}
				},
			},
			builder.WithPredicates(
				util.NewLabelPredicate(map[string]string{
					common.LabelLaunchedBySparkOperator: "true",
				}),
			),
		).
		WithEventFilter(namespacePredicate).
		WithOptions(options).
		Complete(r)
}

// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;update
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update
// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=sparkconnects,verbs=get;list;watch
// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=sparkconnects/status,verbs=update
// +kubebuilder:rbac:groups=sparkoperator.k8s.io,resources=sparkconnects/finalizers,verbs=update

// Reconcile implements reconcile.TypedReconciler.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (reconcile.Result, error) {
	// Get SparkConnect object.
	old := &v1alpha1.SparkConnect{}
	if err := r.client.Get(ctx, req.NamespacedName, old); err != nil {
		if errors.IsNotFound(err) {
			return reconcile.Result{}, nil
		}
		return reconcile.Result{}, err
	}

	logger := ctrl.LoggerFrom(ctx)

	// Deep copy the SparkConnect object.
	conn := old.DeepCopy()
	if !conn.DeletionTimestamp.IsZero() {
		logger.Info("Skip reconciling SparkConnect in terminating state")
		return ctrl.Result{}, nil
	}

	logger.Info("Reconciling SparkConnect")

	if conn.Status.StartTime.IsZero() {
		conn.Status.StartTime = metav1.Now()
	}

	if err := r.createOrUpdateConfigMap(ctx, conn); err != nil {
		r.recordResourceFailure(conn, "ConfigMapReconcileFailed", "ConfigMap", GetConfigMapName(conn), err)
		return reconcile.Result{}, err
	}

	pod, creating, err := r.createOrUpdateServerPod(ctx, conn)
	if err != nil {
		r.recordResourceFailure(conn, serverPodReconcileFailed, "server pod", GetServerPodName(conn), err)
		if creating && !errors.IsAlreadyExists(err) {
			if statusErr := r.markServerPodCreationFailed(ctx, old, conn); statusErr != nil && !errors.IsConflict(statusErr) {
				err = stderrors.Join(err, fmt.Errorf("failed to update SparkConnect status: %w", statusErr))
			}
		}
		return reconcile.Result{}, err
	}

	if err := r.createOrUpdateServerService(ctx, conn, pod); err != nil {
		r.recordResourceFailure(conn, "ServerServiceReconcileFailed", "server service", GetServerServiceName(conn), err)
		return reconcile.Result{}, err
	}

	if err := r.updateSparkConnectStatus(ctx, old, conn); err != nil {
		if errors.IsConflict(err) {
			logger.V(1).Info("conflict updating SparkConnect status")
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to update SparkConnect status: %v", err)
	}

	return reconcile.Result{}, nil
}

func (r *Reconciler) markServerPodCreationFailed(ctx context.Context, old, conn *v1alpha1.SparkConnect) error {
	conn.Status.State = v1alpha1.SparkConnectStateNotReady
	conn.Status.Server.PodIP = ""
	meta.SetStatusCondition(&conn.Status.Conditions, metav1.Condition{
		Type:               string(v1alpha1.SparkConnectConditionServerPodReady),
		Status:             metav1.ConditionFalse,
		Reason:             serverPodReconcileFailed,
		Message:            "Could not create the server pod. See events and controller logs.",
		ObservedGeneration: conn.Generation,
	})
	return r.persistSparkConnectStatus(ctx, old, conn)
}

func (r *Reconciler) recordResourceFailure(conn *v1alpha1.SparkConnect, reason, kind, name string, err error) {
	if r.recorder != nil {
		r.recorder.Eventf(conn, nil, corev1.EventTypeWarning, reason, "Reconcile",
			"Could not reconcile %s %s (%s); see controller logs", kind, name, errors.ReasonForError(err))
	}
}

// createOrUpdateConfigMap creates or updates the ConfigMap for the SparkConnect resource.
func (r *Reconciler) createOrUpdateConfigMap(ctx context.Context, conn *v1alpha1.SparkConnect) error {
	logger := ctrl.LoggerFrom(ctx)
	logger.V(1).Info("Create or update ConfigMap")

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      GetConfigMapName(conn),
			Namespace: conn.Namespace,
		},
	}

	_, err := controllerutil.CreateOrUpdate(ctx, r.client, cm, func() error {
		if err := r.mutateConfigMap(ctx, conn, cm); err != nil {
			return fmt.Errorf("failed to mutate configmap: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to create or update configmap: %w", err)
	}

	return nil
}

// mutateConfigMap mutates the configmap for the SparkConnect resource.
func (r *Reconciler) mutateConfigMap(_ context.Context, conn *v1alpha1.SparkConnect, cm *corev1.ConfigMap) error {
	if cm.Labels == nil {
		cm.Labels = map[string]string{}
	}
	for key, val := range GetCommonLabels(conn) {
		cm.Labels[key] = val
	}

	if err := ctrl.SetControllerReference(conn, cm, r.scheme); err != nil {
		return fmt.Errorf("failed to set controller reference")
	}

	podTemplateData, err := yaml.Marshal(conn.Spec.Executor.Template)
	if err != nil {
		return fmt.Errorf("failed to marshal executor pod template: %v", err)
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[ExecutorPodTemplateFileName] = string(podTemplateData)
	return nil
}

// createOrUpdateServerPod returns the active pod and whether reconciliation attempted to create it.
func (r *Reconciler) createOrUpdateServerPod(ctx context.Context, conn *v1alpha1.SparkConnect) (*corev1.Pod, bool, error) {
	logger := ctrl.LoggerFrom(ctx)
	logger.V(1).Info("Create or update server pod")

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      GetServerPodName(conn),
			Namespace: conn.Namespace,
		},
	}

	creating := false
	_, err := controllerutil.CreateOrUpdate(ctx, r.client, pod, func() error {
		creating = pod.ResourceVersion == ""
		// Mutate server pod.
		if err := r.mutateServerPod(ctx, conn, pod); err != nil {
			return fmt.Errorf("failed to build server pod: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, creating, fmt.Errorf("failed to create or update server pod: %w", err)
	}

	// Update SparkConnect status.
	ready := util.IsPodReady(pod)
	if ready {
		condition := metav1.Condition{
			Type:    string(v1alpha1.SparkConnectConditionServerPodReady),
			Status:  metav1.ConditionTrue,
			Reason:  string(v1alpha1.SparkConnectConditionReasonServerPodReady),
			Message: "Server pod is ready",
		}
		_ = meta.SetStatusCondition(&conn.Status.Conditions, condition)
		conn.Status.State = v1alpha1.SparkConnectStateReady
	} else {
		condition := metav1.Condition{
			Type:    string(v1alpha1.SparkConnectConditionServerPodReady),
			Status:  metav1.ConditionFalse,
			Reason:  string(v1alpha1.SparkConnectConditionReasonServerPodNotReady),
			Message: fmt.Sprintf("Server pod is not ready: %s", pod.Status.Message),
		}
		_ = meta.SetStatusCondition(&conn.Status.Conditions, condition)
		conn.Status.State = v1alpha1.SparkConnectStateNotReady
	}

	conn.Status.Server.PodName = pod.Name
	conn.Status.Server.PodIP = pod.Status.PodIP

	return pod, creating, nil
}

// mutateServerPod mutates the server pod for SparkConnect.
func (r *Reconciler) mutateServerPod(ctx context.Context, conn *v1alpha1.SparkConnect, pod *corev1.Pod) error {
	// Server pod not created yet.
	if pod.CreationTimestamp.IsZero() {
		template := conn.Spec.Server.Template.DeepCopy()
		if template != nil {
			// Deep copy the template fields onto the pod. The pod is mutated below, so assigning
			// the maps and spec directly would write those mutations back into the template.
			pod.Labels = maps.Clone(template.Labels)
			pod.Annotations = maps.Clone(template.Annotations)
			template.Spec.DeepCopyInto(&pod.Spec)
		}

		// Fall back to the operator-level default service account. This must happen after the
		// pod template has been copied above, which would otherwise overwrite it.
		if pod.Spec.ServiceAccountName == "" && r.options.DefaultServiceAccount != "" {
			pod.Spec.ServiceAccountName = r.options.DefaultServiceAccount
			ctrl.LoggerFrom(ctx).Info("Applied default service account to Spark Connect server pod",
				"serviceAccount", r.options.DefaultServiceAccount)
		}

		// Add a default server container if not specified.
		if len(pod.Spec.Containers) == 0 {
			pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{
				Name: common.SparkDriverContainerName,
			})
		}

		// Build Spark connect server container.
		container := util.GetContainerByNameOrFirst(
			pod.Spec.Containers,
			common.SparkDriverContainerName,
		)

		// Setup Kubernetes CPU resources for the Connect server container.
		// spark.driver.cores has no effect because the Connect server runs in client mode.
		container = util.SetContainerCPUResources(
			container,
			util.CPURequestOrCores(conn.Spec.Server.CoreRequest, conn.Spec.Server.Cores),
			conn.Spec.Server.CoreLimit,
		)

		// Setup GPU resources.
		if gpu := conn.Spec.Server.GPU; gpu != nil {
			util.SetGPUResources(container, gpu.Name, gpu.Quantity)
		}
		// Setup image.
		if container.Image == "" {
			if conn.Spec.Image == nil || *conn.Spec.Image == "" {
				return fmt.Errorf("image is not specified")
			}
			container.Image = *conn.Spec.Image
		}

		// Setup entrypoint. The server script is invoked through a fixed shell
		// prelude that only resolves SPARK_HOME and the driver host from the
		// environment; every generated option is passed as its own argument via
		// "$@", so no user-supplied value is subject to shell interpretation.
		container.Command = []string{"bash", "-c", sparkConnectServerEntrypointScript, sparkConnectServerProcessName}
		args, err := buildStartConnectServerArgs(conn)
		if err != nil {
			return fmt.Errorf("failed to build spark connection args: %v", err)
		}
		container.Args = args
		grpcPort := r.serverPodPort(conn, sparkConnectBindingPortKey, sparkConnectServerPort)
		uiPort := r.serverPodPort(conn, common.SparkUIPortKey, common.DefaultSparkWebUIPort)
		if strings.EqualFold(conn.Spec.SparkConf["spark.ui.enabled"], "false") {
			uiPort = 0
		}
		rpcPort := r.serverPodPort(conn, driverRPCPortKey, sparkConnectDriverRPCPort)
		blockPort := r.serverPodPort(conn, driverBlockManagerPortKey, sparkConnectBlockManagerPort)
		declareSparkConnectServerPorts(container, rpcPort, blockPort, uiPort, grpcPort)
		setDefaultSparkConnectServerProbes(container, portOrDefault(grpcPort, sparkConnectServerPort))

		// Setup environment variables.
		container.Env = append(
			container.Env,
			corev1.EnvVar{
				Name: "POD_IP",
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{
						FieldPath: "status.podIP",
					},
				},
			},
			corev1.EnvVar{
				Name:  common.EnvSparkNoDaemonize,
				Value: "true",
			},
		)

		// Setup volumes and volumeMounts.
		container.VolumeMounts = append(
			container.VolumeMounts,
			corev1.VolumeMount{
				Name:      common.SparkConfigMapVolumeMountName,
				SubPath:   ExecutorPodTemplateFileName,
				MountPath: fmt.Sprintf("/tmp/spark/%s", ExecutorPodTemplateFileName),
				ReadOnly:  true,
			},
		)

		container.Lifecycle = &corev1.Lifecycle{
			PreStop: &corev1.LifecycleHandler{
				Exec: &corev1.ExecAction{
					Command: []string{
						"bash",
						"-c",
						"${SPARK_HOME}/sbin/stop-connect-server.sh",
					},
				},
			},
		}

		pod.Spec.Volumes = append(
			pod.Spec.Volumes,
			corev1.Volume{
				Name: common.SparkConfigMapVolumeMountName,
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: GetConfigMapName(conn),
						},
						Items: []corev1.KeyToPath{
							{
								Key:  ExecutorPodTemplateFileName,
								Path: ExecutorPodTemplateFileName,
							},
						},
					},
				},
			},
		)
	}

	// Set controller owner reference on server pod.
	if err := ctrl.SetControllerReference(conn, pod, r.scheme); err != nil {
		return fmt.Errorf("failed to set controller reference: %v", err)
	}

	// Set labels on server pod.
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	for key, val := range GetServerSelectorLabels(conn) {
		pod.Labels[key] = val
	}
	pod.Labels[common.LabelSparkVersion] = conn.Spec.SparkVersion

	return nil
}

func declareSparkConnectServerPorts(container *corev1.Container, ports ...int32) {
	for _, port := range ports {
		if port == 0 {
			continue
		}
		if hasTCPPort(container, port) {
			continue
		}
		container.Ports = append(container.Ports, corev1.ContainerPort{ContainerPort: port, Protocol: corev1.ProtocolTCP})
	}
}

func hasTCPPort(container *corev1.Container, port int32) bool {
	return slices.ContainsFunc(container.Ports, func(existing corev1.ContainerPort) bool {
		return existing.ContainerPort == port && (existing.Protocol == "" || existing.Protocol == corev1.ProtocolTCP)
	})
}

func (r *Reconciler) serverPodPort(conn *v1alpha1.SparkConnect, key string, defaultPort int32) int32 {
	value, present := conn.Spec.SparkConf[key]
	if !present {
		return defaultPort
	}
	port, err := parseServerPort(value)
	if err != nil && r.recorder != nil && !strings.Contains(value, "$(") && !strings.Contains(value, "${") {
		r.recorder.Eventf(conn, nil, corev1.EventTypeWarning, "InvalidServerPort", "CreateServerPod",
			"Invalid spec.sparkConf[%s]: use a port between 1 and 65535 for fixed Service routing", key)
	}
	return port
}

func parseServerPort(value string) (int32, error) {
	port, err := strconv.ParseUint(strings.TrimSpace(value), 10, 16)
	if err != nil {
		return 0, err
	}
	return int32(port), nil
}

func portOrDefault(port, fallback int32) int32 {
	if port == 0 {
		return fallback
	}
	return port
}

func setDefaultSparkConnectServerProbes(container *corev1.Container, grpcPort int32) {
	if container.StartupProbe == nil {
		container.StartupProbe = newSparkConnectServerStartupProbe(grpcPort)
	}
	if container.ReadinessProbe == nil {
		container.ReadinessProbe = newSparkConnectServerReadinessProbe(grpcPort)
	}
}

func newSparkConnectServerStartupProbe(grpcPort int32) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			TCPSocket: &corev1.TCPSocketAction{
				Port: intstr.FromInt32(grpcPort),
			},
		},
		InitialDelaySeconds: 5,
		PeriodSeconds:       10,
		TimeoutSeconds:      1,
		FailureThreshold:    30,
	}
}

func newSparkConnectServerReadinessProbe(grpcPort int32) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			TCPSocket: &corev1.TCPSocketAction{
				Port: intstr.FromInt32(grpcPort),
			},
		},
		PeriodSeconds:    10,
		TimeoutSeconds:   1,
		FailureThreshold: 3,
	}
}

// createOrUpdateServerService creates or updates the server service for the SparkConnect resource.
func (r *Reconciler) createOrUpdateServerService(ctx context.Context, conn *v1alpha1.SparkConnect, pod *corev1.Pod) error {
	logger := ctrl.LoggerFrom(ctx)

	// Use the service specified in the server spec if provided.
	svc := conn.Spec.Server.Service
	if svc == nil {
		svc = &corev1.Service{}
	}
	svc.Name = GetServerServiceName(conn)
	// Namespace provided by user will be ignored.
	svc.Namespace = conn.Namespace

	// Create or update server service.
	opResult, err := controllerutil.CreateOrUpdate(ctx, r.client, svc, func() error {
		if err := r.mutateServerService(ctx, conn, svc, pod); err != nil {
			return fmt.Errorf("failed to mutate server service: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to create or update server service: %w", err)
	}
	switch opResult {
	case controllerutil.OperationResultCreated:
		logger.Info("Server service created")
	case controllerutil.OperationResultUpdated:
		logger.Info("Server service updated")
	}

	// Update SparkConnect status.
	conn.Status.Server.ServiceName = svc.Name

	return nil
}

// serverPortConfig reads the arguments applied to the pod. A SparkConnect spec edit does not change a running pod.
func serverPortConfig(container *corev1.Container) map[string]string {
	if container == nil || len(container.Args) == 0 || !slices.Contains(container.Command, sparkConnectServerProcessName) {
		return nil
	}
	conf := make(map[string]string)
	for i := 0; i+1 < len(container.Args); i++ {
		if container.Args[i] != "--conf" {
			continue
		}
		i++
		key, value, found := strings.Cut(container.Args[i], "=")
		if !found {
			continue
		}
		switch key {
		case driverRPCPortKey, driverBlockManagerPortKey, sparkConnectBindingPortKey, common.SparkUIPortKey, "spark.ui.enabled":
			conf[key] = value
		}
	}
	return conf
}

// The operator adds default ports even when a template or mounted defaults suggest a different listener.
func usesDefaultServerPort(container *corev1.Container, port, previous int32, conf map[string]string) bool {
	if !hasTCPPort(container, port) {
		return false
	}
	if hasTCPPort(container, previous) {
		// A different listener may reuse the old target. Named template ports remain ambiguous.
		reused := false
		for _, key := range []string{driverRPCPortKey, driverBlockManagerPortKey, common.SparkUIPortKey, sparkConnectBindingPortKey} {
			if key == common.SparkUIPortKey && strings.EqualFold(conf["spark.ui.enabled"], "false") {
				continue
			}
			if listener, err := parseServerPort(conf[key]); err == nil && listener == previous {
				reused = true
				break
			}
		}
		if !reused {
			return false
		}
		for _, declared := range container.Ports {
			if declared.ContainerPort == previous && declared.Name != "" && (declared.Protocol == "" || declared.Protocol == corev1.ProtocolTCP) {
				return false
			}
		}
	}
	confDir := ""
	for _, env := range container.Env {
		if env.Name != common.EnvSparkConfDir {
			continue
		}
		if env.ValueFrom != nil || strings.Contains(env.Value, "$(") {
			// The effective directory may be any of the Pod's mounts.
			if len(container.VolumeMounts) > 0 {
				return false
			}
		} else if env.Value != "" {
			confDir = path.Clean(env.Value)
		}
	}
	for _, mount := range container.VolumeMounts {
		dir := path.Clean(mount.MountPath)
		if dir == confDir || path.Base(dir) == "spark-defaults.conf" || dir == common.DefaultSparkConfDir || dir == "/opt/spark/conf" {
			return false
		}
	}
	if port == common.DefaultSparkWebUIPort {
		return true
	}
	probe := container.ReadinessProbe
	return probe != nil && probe.TCPSocket != nil && probe.TCPSocket.Port == intstr.FromInt32(port)
}

// An unresolved named target keeps the Service port and its nodePort without routing UI traffic to another listener.
func disabledUITarget(pod *corev1.Pod) intstr.IntOrString {
	names := make(map[string]bool)
	for _, containers := range [][]corev1.Container{pod.Spec.Containers, pod.Spec.InitContainers} {
		for _, container := range containers {
			for _, port := range container.Ports {
				names[port.Name] = true
			}
		}
	}
	for i := 0; ; i++ {
		name := "ui-off-" + strconv.Itoa(i)
		if !names[name] {
			return intstr.FromString(name)
		}
	}
}

func updateServerUITarget(svc *corev1.Service, pod *corev1.Pod, container *corev1.Container, conf map[string]string) {
	managed := svc.Annotations[serverUITargetAnnotation]
	if managed == "" {
		return
	}
	for i := range svc.Spec.Ports {
		port := &svc.Spec.Ports[i]
		if port.Name != "web-ui" || port.Port != common.DefaultSparkWebUIPort || (port.Protocol != "" && port.Protocol != corev1.ProtocolTCP) {
			continue
		}
		if managed != port.TargetPort.String() {
			break
		}
		disabled := strings.EqualFold(conf["spark.ui.enabled"], "false")
		if !disabled {
			if value, present := conf[common.SparkUIPortKey]; present {
				if target, err := parseServerPort(value); err == nil && target != 0 {
					port.TargetPort = intstr.FromInt32(target)
				}
			} else if usesDefaultServerPort(container, port.Port, port.TargetPort.IntVal, conf) {
				port.TargetPort = intstr.FromInt32(port.Port)
			}
		}
		// A replacement Pod can claim the old name before its UI port is known.
		if disabled || port.TargetPort.Type == intstr.String {
			port.TargetPort = disabledUITarget(pod)
		}
		svc.Annotations[serverUITargetAnnotation] = port.TargetPort.String()
		return
	}
	// A user removed or changed the port. Do not reclaim it on a later reconcile.
	delete(svc.Annotations, serverUITargetAnnotation)
}

func updateServerServiceTargetPorts(svc *corev1.Service, pod *corev1.Pod) {
	if pod == nil {
		return
	}
	container := util.GetContainerByNameOrFirst(pod.Spec.Containers, common.SparkDriverContainerName)
	conf := serverPortConfig(container)
	if conf == nil {
		return
	}
	updateServerUITarget(svc, pod, container, conf)
	for i := range svc.Spec.Ports {
		port := &svc.Spec.Ports[i]
		var key string
		switch {
		case port.Name == "driver-rpc" && port.Port == sparkConnectDriverRPCPort:
			key = driverRPCPortKey
		case port.Name == "blockmanager" && port.Port == sparkConnectBlockManagerPort:
			key = driverBlockManagerPortKey
		case port.Name == "spark-connect-server" && port.Port == sparkConnectServerPort:
			key = sparkConnectBindingPortKey
		default:
			continue
		}
		annotation := common.LabelAnnotationPrefix + port.Name + "-target-port"
		if port.TargetPort.Type != intstr.Int || (port.Protocol != "" && port.Protocol != corev1.ProtocolTCP) {
			delete(svc.Annotations, annotation)
			continue
		}
		// Only restore targets we wrote and that have not since been edited.
		if svc.Annotations[annotation] != port.TargetPort.String() {
			delete(svc.Annotations, annotation)
		}
		value, present := conf[key]
		if key == driverRPCPortKey || key == driverBlockManagerPortKey {
			if !present || (port.TargetPort.IntVal != port.Port && svc.Annotations[annotation] == "") {
				continue
			}
		}
		target := port.Port
		if present {
			var err error
			target, err = parseServerPort(value)
			if err != nil || target == 0 {
				continue
			}
		} else if svc.Annotations[annotation] == "" || !usesDefaultServerPort(container, port.Port, port.TargetPort.IntVal, conf) {
			continue
		}
		if target == port.TargetPort.IntVal {
			continue
		}
		port.TargetPort = intstr.FromInt32(target)
		if target == port.Port {
			delete(svc.Annotations, annotation)
		} else {
			metav1.SetMetaDataAnnotation(&svc.ObjectMeta, annotation, port.TargetPort.String())
		}
	}
}

// mutateServerService mutates the server service for the SparkConnect resource.
func (r *Reconciler) mutateServerService(_ context.Context, conn *v1alpha1.SparkConnect, svc *corev1.Service, pod *corev1.Pod) error {
	newService := svc.CreationTimestamp.IsZero()
	if newService {
		svc.Spec.Ports = []corev1.ServicePort{
			{
				Name:        "driver-rpc",
				Port:        sparkConnectDriverRPCPort,
				TargetPort:  intstr.FromInt(sparkConnectDriverRPCPort),
				Protocol:    corev1.ProtocolTCP,
				AppProtocol: ptr.To("tcp"),
			},
			{
				Name:        "blockmanager",
				Port:        sparkConnectBlockManagerPort,
				TargetPort:  intstr.FromInt(sparkConnectBlockManagerPort),
				Protocol:    corev1.ProtocolTCP,
				AppProtocol: ptr.To("tcp"),
			},
			{
				Name:        "web-ui",
				Port:        common.DefaultSparkWebUIPort,
				TargetPort:  intstr.FromInt32(common.DefaultSparkWebUIPort),
				Protocol:    corev1.ProtocolTCP,
				AppProtocol: ptr.To("http"),
			},
			{
				Name:        "spark-connect-server",
				Port:        sparkConnectServerPort,
				TargetPort:  intstr.FromInt32(sparkConnectServerPort),
				Protocol:    corev1.ProtocolTCP,
				AppProtocol: ptr.To("grpc"),
			},
		}

		metav1.SetMetaDataAnnotation(&svc.ObjectMeta, serverUITargetAnnotation, strconv.Itoa(int(common.DefaultSparkWebUIPort)))

		// Set pod label selector on server service.
		if svc.Spec.Selector == nil {
			svc.Spec.Selector = map[string]string{}
		}
		for key, val := range GetServerSelectorLabels(conn) {
			svc.Spec.Selector[key] = val
		}
	}
	if newService || metav1.IsControlledBy(svc, conn) {
		updateServerServiceTargetPorts(svc, pod)
	}

	// Set labels on server service.
	if svc.Labels == nil {
		svc.Labels = make(map[string]string)
	}
	for key, val := range GetCommonLabels(conn) {
		svc.Labels[key] = val
	}

	// Set controller owner reference on server service.
	if err := ctrl.SetControllerReference(conn, svc, r.scheme); err != nil {
		return fmt.Errorf("failed to set controller reference: %v", err)
	}

	return nil
}

// updateSparkConnectStatus updates the status of the SparkConnect resource.
func (r *Reconciler) updateSparkConnectStatus(ctx context.Context, old *v1alpha1.SparkConnect, conn *v1alpha1.SparkConnect) error {
	if err := r.updateExecutorStatus(ctx, conn); err != nil {
		return fmt.Errorf("failed to update status: %v", err)
	}

	return r.persistSparkConnectStatus(ctx, old, conn)
}

func (r *Reconciler) persistSparkConnectStatus(ctx context.Context, old, conn *v1alpha1.SparkConnect) error {
	// Skip updating if the status is not changed.
	if equality.Semantic.DeepEqual(old.Status, conn.Status) {
		return nil
	}

	conn.Status.LastUpdateTime = metav1.Now()
	if err := r.client.Status().Update(ctx, conn); err != nil {
		return err
	}
	if old.Status.State != conn.Status.State && r.recorder != nil {
		switch conn.Status.State {
		case v1alpha1.SparkConnectStateReady:
			r.recorder.Eventf(conn, nil, corev1.EventTypeNormal, "ServerPodReady", "Reconcile", "Server pod %s is ready", conn.Status.Server.PodName)
		case v1alpha1.SparkConnectStateNotReady:
			r.recorder.Eventf(conn, nil, corev1.EventTypeNormal, "ServerPodNotReady", "Reconcile", "Server pod %s is not ready", GetServerPodName(conn))
		}
	}
	log.FromContext(ctx).Info("Updated SparkConnect", "state", conn.Status.State, "executors", conn.Status.Executors)

	return nil
}

// updateExecutorStatus updates the SparkConnect status with the executor status.
func (r *Reconciler) updateExecutorStatus(ctx context.Context, conn *v1alpha1.SparkConnect) error {
	podList, err := r.listExecutorPods(ctx, conn)
	if err != nil {
		return err
	}

	executors := make(map[string]int)
	for _, executor := range podList.Items {
		phase := strings.ToLower(string(executor.Status.Phase))
		executors[phase]++
	}

	conn.Status.Executors = executors
	return nil
}

// listExecutorPods lists all executor pods for a given SparkConnect resource.
func (r *Reconciler) listExecutorPods(ctx context.Context, conn *v1alpha1.SparkConnect) (*corev1.PodList, error) {
	labels := map[string]string{
		common.LabelLaunchedBySparkOperator: "true",
		common.LabelSparkConnectName:        conn.Name,
		common.LabelSparkRole:               common.SparkRoleExecutor,
	}
	pods := &corev1.PodList{}
	if err := r.client.List(ctx,
		pods,
		client.InNamespace(conn.Namespace),
		client.MatchingLabels(labels),
	); err != nil {
		return nil, fmt.Errorf("failed to list executor pods for SparkConnect %s/%s: %v", conn.Namespace, conn.Name, err)
	}
	return pods, nil
}

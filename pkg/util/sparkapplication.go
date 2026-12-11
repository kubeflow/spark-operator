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

package util

import (
	"crypto/md5"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
)

// GetDriverPodName returns name of the driver pod of the given spark application.
func GetDriverPodName(app *v1beta2.SparkApplication) string {
	name := app.Spec.Driver.PodName
	if name != nil && len(*name) > 0 {
		return *name
	}

	sparkConf := app.Spec.SparkConf
	if sparkConf[common.SparkKubernetesDriverPodName] != "" {
		return sparkConf[common.SparkKubernetesDriverPodName]
	}

	return fmt.Sprintf("%s-driver", app.Name)
}

// GetApplicationState returns the state of the given SparkApplication.
func GetApplicationState(app *v1beta2.SparkApplication) v1beta2.ApplicationStateType {
	return app.Status.AppState.State
}

// IsTerminated returns whether the given SparkApplication is terminated.
func IsTerminated(app *v1beta2.SparkApplication) bool {
	return app.Status.AppState.State == v1beta2.ApplicationStateCompleted ||
		app.Status.AppState.State == v1beta2.ApplicationStateFailed
}

// IsExpired returns whether the given terminated SparkApplication has outlived
// the provided TTL. The TTL may originate from the user's spec or from an
// operator-configured default (see EffectiveTimeToLiveSeconds).
//
//   - A nil ttlSeconds means no TTL is defined: the application never expires.
//   - A non-nil ttlSeconds that is <= 0 means the application expires immediately
//     once it has a termination time.
func IsExpired(app *v1beta2.SparkApplication, ttlSeconds *int64) bool {
	// The application has no TTL defined and will never expire.
	if ttlSeconds == nil {
		return false
	}

	ttl := time.Duration(*ttlSeconds) * time.Second
	now := time.Now()
	if !app.Status.TerminationTime.IsZero() && now.Sub(app.Status.TerminationTime.Time) > ttl {
		return true
	}

	return false
}

// EffectiveTimeToLiveSeconds returns the TTL (in seconds) that should govern cleanup
// of the given SparkApplication, and whether the operator default (rather than the
// user spec) was the source.
//
// Resolution order:
//   - the user's spec.timeToLiveSeconds whenever it is set (a value <= 0 is an
//     explicit request to expire immediately and still wins), else
//   - the operator default when defaultSeconds > 0, else
//   - nil, meaning "never expire".
//
// It never mutates the SparkApplication.
func EffectiveTimeToLiveSeconds(app *v1beta2.SparkApplication, defaultSeconds int64) (*int64, bool) {
	if app.Spec.TimeToLiveSeconds != nil {
		return app.Spec.TimeToLiveSeconds, false
	}
	if defaultSeconds > 0 {
		seconds := defaultSeconds
		return &seconds, true
	}
	return nil, false
}

// IsDriverRunning returns whether the driver pod of the given SparkApplication is running.
func IsDriverRunning(app *v1beta2.SparkApplication) bool {
	return app.Status.AppState.State == v1beta2.ApplicationStateRunning
}

func ShouldRetry(app *v1beta2.SparkApplication) bool {
	switch app.Status.AppState.State {
	case v1beta2.ApplicationStateSucceeding:
		return app.Spec.RestartPolicy.Type == v1beta2.RestartPolicyAlways
	case v1beta2.ApplicationStateFailing:
		switch app.Spec.RestartPolicy.Type {
		case v1beta2.RestartPolicyAlways:
			return true
		case v1beta2.RestartPolicyOnFailure:
			// We retry if we haven't hit the retry limit.
			if app.Spec.RestartPolicy.OnFailureRetries != nil && app.Status.ExecutionAttempts <= *app.Spec.RestartPolicy.OnFailureRetries {
				return true
			}
		}
	case v1beta2.ApplicationStateFailedSubmission:
		switch app.Spec.RestartPolicy.Type {
		case v1beta2.RestartPolicyAlways:
			return true
		case v1beta2.RestartPolicyOnFailure:
			// We retry if we haven't hit the retry limit.
			if app.Spec.RestartPolicy.OnSubmissionFailureRetries != nil && app.Status.SubmissionAttempts <= *app.Spec.RestartPolicy.OnSubmissionFailureRetries {
				return true
			}
		}
	}
	return false
}

func TimeUntilNextRetryDue(app *v1beta2.SparkApplication) (time.Duration, error) {
	var retryInterval *int64
	switch app.Status.AppState.State {
	case v1beta2.ApplicationStateFailedSubmission:
		retryInterval = app.Spec.RestartPolicy.OnSubmissionFailureRetryInterval
	case v1beta2.ApplicationStateFailing:
		retryInterval = app.Spec.RestartPolicy.OnFailureRetryInterval
	}
	// The interval is normally defaulted by the mutating webhook, which does not run when
	// the webhook is disabled. Fall back to the same default so the retry can proceed.
	if retryInterval == nil {
		retryInterval = ptr.To(v1beta2.DefaultRestartPolicyRetryIntervalSeconds)
	}

	attemptsDone := app.Status.SubmissionAttempts
	lastAttemptTime := app.Status.LastSubmissionAttemptTime
	if retryInterval == nil || lastAttemptTime.IsZero() || attemptsDone <= 0 {
		return -1, fmt.Errorf("invalid retry interval (%v), last attempt time (%v) or attemptsDone (%v)", retryInterval, lastAttemptTime, attemptsDone)
	}

	// Retry wait time is attempts*RetryInterval to do a linear backoff.
	interval := time.Duration(*retryInterval) * time.Second * time.Duration(attemptsDone)
	currentTime := time.Now()
	return interval - currentTime.Sub(lastAttemptTime.Time), nil
}

func GetLocalVolumes(app *v1beta2.SparkApplication) map[string]corev1.Volume {
	volumes := make(map[string]corev1.Volume)
	for _, volume := range app.Spec.Volumes {
		if strings.HasPrefix(volume.Name, common.SparkLocalDirVolumePrefix) {
			volumes[volume.Name] = volume
		}
	}
	return volumes
}

func GetDriverLocalVolumeMounts(app *v1beta2.SparkApplication) []corev1.VolumeMount {
	volumeMounts := []corev1.VolumeMount{}
	for _, volumeMount := range app.Spec.Driver.VolumeMounts {
		if strings.HasPrefix(volumeMount.Name, common.SparkLocalDirVolumePrefix) {
			volumeMounts = append(volumeMounts, volumeMount)
		}
	}
	return volumeMounts
}

func GetExecutorLocalVolumeMounts(app *v1beta2.SparkApplication) []corev1.VolumeMount {
	volumeMounts := []corev1.VolumeMount{}
	for _, volumeMount := range app.Spec.Executor.VolumeMounts {
		if strings.HasPrefix(volumeMount.Name, common.SparkLocalDirVolumePrefix) {
			volumeMounts = append(volumeMounts, volumeMount)
		}
	}
	return volumeMounts
}

func generateName(name, suffix string) string {
	// Some resource names are used as DNS labels, so must be 63 characters or shorter
	preferredName := fmt.Sprintf("%s-%s", name, suffix)
	if len(preferredName) <= 63 {
		return preferredName
	}

	// Truncate the name and append a hash to ensure uniqueness while staying below the limit
	maxNameLength := 63 - len(suffix) - 10 // 8 for the hash, 2 for the dash
	hash := fmt.Sprintf("%x", md5.Sum([]byte(preferredName)))
	return fmt.Sprintf("%s-%s-%s", name[:maxNameLength], hash[:8], suffix)
}

func GetDefaultUIServiceName(app *v1beta2.SparkApplication) string {
	return generateName(app.Name, "ui-svc")
}

func GetDefaultUIIngressName(app *v1beta2.SparkApplication) string {
	return generateName(app.Name, "ui-ingress")
}

func GetDriverIngressServiceName(app *v1beta2.SparkApplication, port int32) string {
	return generateName(app.Name, fmt.Sprintf("driver-%d", port))
}

func GetResourceLabels(app *v1beta2.SparkApplication) map[string]string {
	labels := map[string]string{
		common.LabelSparkAppName: app.Name,
	}
	if app.Status.SubmissionID != "" {
		labels[common.LabelSubmissionID] = app.Status.SubmissionID
	}
	return labels
}

func GetWebUIServiceLabels(app *v1beta2.SparkApplication) map[string]string {
	labels := map[string]string{}
	if app.Spec.SparkUIOptions != nil && app.Spec.SparkUIOptions.ServiceLabels != nil {
		for key, value := range app.Spec.SparkUIOptions.ServiceLabels {
			labels[key] = value
		}
	}
	return labels
}

func GetWebUIServiceAnnotations(app *v1beta2.SparkApplication) map[string]string {
	serviceAnnotations := map[string]string{}
	if app.Spec.SparkUIOptions != nil && app.Spec.SparkUIOptions.ServiceAnnotations != nil {
		for key, value := range app.Spec.SparkUIOptions.ServiceAnnotations {
			serviceAnnotations[key] = value
		}
	}
	return serviceAnnotations
}

func GetWebUIServiceType(app *v1beta2.SparkApplication) corev1.ServiceType {
	if app.Spec.SparkUIOptions != nil && app.Spec.SparkUIOptions.ServiceType != nil {
		return *app.Spec.SparkUIOptions.ServiceType
	}
	return corev1.ServiceTypeClusterIP
}

func GetWebUIIngressAnnotations(app *v1beta2.SparkApplication) map[string]string {
	annotations := map[string]string{}
	if app.Spec.SparkUIOptions != nil && app.Spec.SparkUIOptions.IngressAnnotations != nil {
		for key, value := range app.Spec.SparkUIOptions.IngressAnnotations {
			annotations[key] = value
		}
	}
	return annotations
}

func GetWebUIIngressTLS(app *v1beta2.SparkApplication) []networkingv1.IngressTLS {
	ingressTLSs := []networkingv1.IngressTLS{}
	if app.Spec.SparkUIOptions != nil && app.Spec.SparkUIOptions.IngressTLS != nil {
		ingressTLSs = append(ingressTLSs, app.Spec.SparkUIOptions.IngressTLS...)
	}
	return ingressTLSs
}

// GetPrometheusConfigMapName returns the name of the ConfigMap for Prometheus configuration.
func GetPrometheusConfigMapName(app *v1beta2.SparkApplication) string {
	return fmt.Sprintf("%s-%s", app.Name, common.PrometheusConfigMapNameSuffix)
}

// PrometheusMonitoringEnabled returns if Prometheus monitoring is enabled or not.
func PrometheusMonitoringEnabled(app *v1beta2.SparkApplication) bool {
	return app.Spec.Monitoring != nil && app.Spec.Monitoring.Prometheus != nil
}

// HasPrometheusConfigFile returns if Prometheus monitoring uses a configuration file in the container.
func HasPrometheusConfigFile(app *v1beta2.SparkApplication) bool {
	return PrometheusMonitoringEnabled(app) &&
		app.Spec.Monitoring.Prometheus.ConfigFile != nil &&
		*app.Spec.Monitoring.Prometheus.ConfigFile != ""
}

// HasPrometheusConfig returns if Prometheus monitoring defines metricsProperties in the spec.
func HasMetricsProperties(app *v1beta2.SparkApplication) bool {
	return app.Spec.Monitoring.MetricsProperties != nil &&
		*app.Spec.Monitoring.MetricsProperties != ""
}

// HasPrometheusConfigFile returns if Monitoring defines metricsPropertiesFile in the spec.
func HasMetricsPropertiesFile(app *v1beta2.SparkApplication) bool {
	return app.Spec.Monitoring.MetricsPropertiesFile != nil &&
		*app.Spec.Monitoring.MetricsPropertiesFile != ""
}

// ExposeDriverMetrics returns if driver metrics should be exposed.
func ExposeDriverMetrics(app *v1beta2.SparkApplication) bool {
	return app.Spec.Monitoring != nil && app.Spec.Monitoring.ExposeDriverMetrics
}

// ExposeExecutorMetrics returns if executor metrics should be exposed.
func ExposeExecutorMetrics(app *v1beta2.SparkApplication) bool {
	return app.Spec.Monitoring != nil && app.Spec.Monitoring.ExposeExecutorMetrics
}

// GetOwnerReference returns an OwnerReference pointing to the given app.
func GetOwnerReference(app *v1beta2.SparkApplication) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion:         v1beta2.SchemeGroupVersion.String(),
		Kind:               reflect.TypeOf(v1beta2.SparkApplication{}).Name(),
		Name:               app.Name,
		UID:                app.UID,
		Controller:         ptr.To(true),
		BlockOwnerDeletion: ptr.To(true),
	}
}

// GetDriverState returns the driver state from the given driver pod.
func GetDriverState(pod *corev1.Pod) v1beta2.DriverState {
	switch pod.Status.Phase {
	case corev1.PodPending:
		return v1beta2.DriverStatePending
	case corev1.PodRunning:
		state := GetDriverContainerTerminatedState(pod)
		if state != nil {
			if state.ExitCode == 0 {
				return v1beta2.DriverStateCompleted
			}
			return v1beta2.DriverStateFailed
		}
		return v1beta2.DriverStateRunning
	case corev1.PodSucceeded:
		return v1beta2.DriverStateCompleted
	case corev1.PodFailed:
		state := GetDriverContainerTerminatedState(pod)
		if state != nil && state.ExitCode == 0 {
			return v1beta2.DriverStateCompleted
		}
		return v1beta2.DriverStateFailed
	default:
		return v1beta2.DriverStateUnknown
	}
}

// GetExecutorState returns the executor state from the given executor pod.
func GetExecutorState(pod *corev1.Pod) v1beta2.ExecutorState {
	switch pod.Status.Phase {
	case corev1.PodPending:
		return v1beta2.ExecutorStatePending
	case corev1.PodRunning:
		return v1beta2.ExecutorStateRunning
	case corev1.PodSucceeded:
		return v1beta2.ExecutorStateCompleted
	case corev1.PodFailed:
		return v1beta2.ExecutorStateFailed
	default:
		return v1beta2.ExecutorStateUnknown
	}
}

// GetDriverContainerTerminatedState returns the terminated state of the driver container.
func GetDriverContainerTerminatedState(pod *corev1.Pod) *corev1.ContainerStateTerminated {
	return GetContainerTerminatedState(pod, common.SparkDriverContainerName)
}

// GetExecutorContainerTerminatedState returns the terminated state of the executor container.
func GetExecutorContainerTerminatedState(pod *corev1.Pod) *corev1.ContainerStateTerminated {
	state := GetContainerTerminatedState(pod, common.Spark3DefaultExecutorContainerName)
	if state == nil {
		state = GetContainerTerminatedState(pod, common.SparkExecutorContainerName)
	}
	return state
}

// GetContainerTerminatedState returns the terminated state of the container.
func GetContainerTerminatedState(pod *corev1.Pod, container string) *corev1.ContainerStateTerminated {
	for _, c := range pod.Status.ContainerStatuses {
		if c.Name == container {
			if c.State.Terminated != nil {
				return c.State.Terminated
			}
			return nil
		}
	}
	return nil
}

// IsDriverTerminated returns whether the driver state is a terminated state.
func IsDriverTerminated(driverState v1beta2.DriverState) bool {
	return driverState == v1beta2.DriverStateCompleted || driverState == v1beta2.DriverStateFailed
}

// IsExecutorTerminated returns whether the executor state is a terminated state.
func IsExecutorTerminated(executorState v1beta2.ExecutorState) bool {
	return executorState == v1beta2.ExecutorStateCompleted || executorState == v1beta2.ExecutorStateFailed
}

// DriverStateToApplicationState converts driver state to application state.
func DriverStateToApplicationState(driverState v1beta2.DriverState) v1beta2.ApplicationStateType {
	switch driverState {
	case v1beta2.DriverStatePending:
		return v1beta2.ApplicationStateSubmitted
	case v1beta2.DriverStateRunning:
		return v1beta2.ApplicationStateRunning
	case v1beta2.DriverStateCompleted:
		return v1beta2.ApplicationStateSucceeding
	case v1beta2.DriverStateFailed:
		return v1beta2.ApplicationStateFailing
	default:
		return v1beta2.ApplicationStateUnknown
	}
}

// GetDriverRequestResource returns the driver request resource list.
func GetDriverRequestResource(app *v1beta2.SparkApplication) corev1.ResourceList {
	minResource := corev1.ResourceList{}

	// Cores correspond to driver's core request
	if app.Spec.Driver.Cores != nil {
		if value, err := resource.ParseQuantity(fmt.Sprintf("%d", *app.Spec.Driver.Cores)); err == nil {
			minResource[corev1.ResourceCPU] = value
		}
	}

	// CoreLimit correspond to driver's core limit, this attribute will be used only when core request is empty.
	if app.Spec.Driver.CoreLimit != nil {
		if _, ok := minResource[corev1.ResourceCPU]; !ok {
			if value, err := resource.ParseQuantity(*app.Spec.Driver.CoreLimit); err == nil {
				minResource[corev1.ResourceCPU] = value
			}
		}
	}

	// Memory + MemoryOverhead correspond to driver's memory request
	if app.Spec.Driver.Memory != nil {
		if value, err := resource.ParseQuantity(*app.Spec.Driver.Memory); err == nil {
			minResource[corev1.ResourceMemory] = value
		}
	}
	if app.Spec.Driver.MemoryOverhead != nil {
		if value, err := resource.ParseQuantity(*app.Spec.Driver.MemoryOverhead); err == nil {
			if existing, ok := minResource[corev1.ResourceMemory]; ok {
				existing.Add(value)
				minResource[corev1.ResourceMemory] = existing
			}
		}
	}

	return minResource
}

// GetExecutorRequestResource returns the executor request resource list.
func GetExecutorRequestResource(app *v1beta2.SparkApplication) corev1.ResourceList {
	minResource := corev1.ResourceList{}

	// CoreRequest correspond to executor's core request
	if app.Spec.Executor.CoreRequest != nil {
		if value, err := resource.ParseQuantity(*app.Spec.Executor.CoreRequest); err == nil {
			minResource[corev1.ResourceCPU] = value
		}
	}

	// Use Core attribute if CoreRequest is empty
	if app.Spec.Executor.Cores != nil {
		if _, ok := minResource[corev1.ResourceCPU]; !ok {
			if value, err := resource.ParseQuantity(fmt.Sprintf("%d", *app.Spec.Executor.Cores)); err == nil {
				minResource[corev1.ResourceCPU] = value
			}
		}
	}

	// CoreLimit correspond to executor's core limit, this attribute will be used only when core request is empty.
	if app.Spec.Executor.CoreLimit != nil {
		if _, ok := minResource[corev1.ResourceCPU]; !ok {
			if value, err := resource.ParseQuantity(*app.Spec.Executor.CoreLimit); err == nil {
				minResource[corev1.ResourceCPU] = value
			}
		}
	}

	// Memory + MemoryOverhead correspond to executor's memory request
	if app.Spec.Executor.Memory != nil {
		if value, err := resource.ParseQuantity(*app.Spec.Executor.Memory); err == nil {
			minResource[corev1.ResourceMemory] = value
		}
	}
	if app.Spec.Executor.MemoryOverhead != nil {
		if value, err := resource.ParseQuantity(*app.Spec.Executor.MemoryOverhead); err == nil {
			if existing, ok := minResource[corev1.ResourceMemory]; ok {
				existing.Add(value)
				minResource[corev1.ResourceMemory] = existing
			}
		}
	}

	instances := GetInitialExecutorNumber(app)

	resourceList := []corev1.ResourceList{{}}
	for i := int32(0); i < instances; i++ {
		resourceList = append(resourceList, minResource)
	}
	return SumResourceList(resourceList)
}

// GetInitialExecutorNumber calculates the initial number of executor pods that will be requested by the driver on startup.
func GetInitialExecutorNumber(app *v1beta2.SparkApplication) int32 {
	// The reference for this implementation: https://github.com/apache/spark/blob/ba208b9ca99990fa329c36b28d0aa2a5f4d0a77e/core/src/main/scala/org/apache/spark/scheduler/cluster/SchedulerBackendUtils.scala#L31
	var initialNumExecutors int32

	dynamicAllocationEnabled := app.Spec.DynamicAllocation != nil && app.Spec.DynamicAllocation.Enabled
	if dynamicAllocationEnabled {
		if app.Spec.Executor.Instances != nil {
			initialNumExecutors = max(initialNumExecutors, *app.Spec.Executor.Instances)
		}
		if app.Spec.DynamicAllocation.InitialExecutors != nil {
			initialNumExecutors = max(initialNumExecutors, *app.Spec.DynamicAllocation.InitialExecutors)
		}
		if app.Spec.DynamicAllocation.MinExecutors != nil {
			initialNumExecutors = max(initialNumExecutors, *app.Spec.DynamicAllocation.MinExecutors)
		}
	} else {
		initialNumExecutors = 2
		if app.Spec.Executor.Instances != nil {
			initialNumExecutors = *app.Spec.Executor.Instances
		}
	}

	return initialNumExecutors
}

// IsDynamicAllocationEnabled determines if Spark Dynamic Allocation is enabled in app.Spec.DynamicAllocation or in
// app.Spec.SparkConf. app.Spec.DynamicAllocation configs will take precedence over app.Spec.SparkConf configs.
func IsDynamicAllocationEnabled(app *v1beta2.SparkApplication) bool {
	if app.Spec.DynamicAllocation != nil {
		return app.Spec.DynamicAllocation.Enabled
	}
	dynamicAllocationConfVal, _ := strconv.ParseBool(app.Spec.SparkConf[common.SparkDynamicAllocationEnabled])
	return dynamicAllocationConfVal
}

// ApplyDefaultDriverServiceAccount returns a SparkApplication whose driver service account is
// set to defaultServiceAccount when neither the application nor its driver pod template
// specifies one. The original application is returned unchanged when no fallback is
// configured, or when a service account is already specified, so that the fallback is only
// ever visible in the spark-submit invocation and never written back to the custom resource.
//
// Precedence, highest first:
//  1. app.Spec.Driver.ServiceAccount
//  2. app.Spec.Driver.Template.Spec.ServiceAccountName
//  3. defaultServiceAccount
func ApplyDefaultDriverServiceAccount(app *v1beta2.SparkApplication, defaultServiceAccount string) *v1beta2.SparkApplication {
	if defaultServiceAccount == "" {
		return app
	}

	if serviceAccount := app.Spec.Driver.ServiceAccount; serviceAccount != nil && *serviceAccount != "" {
		return app
	}

	// A service account set in the driver pod template is honoured by Spark when rendering the
	// driver pod, so the fallback must not override it.
	if template := app.Spec.Driver.Template; template != nil && template.Spec.ServiceAccountName != "" {
		return app
	}

	copied := app.DeepCopy()
	copied.Spec.Driver.ServiceAccount = &defaultServiceAccount
	return copied
}

// ApplyDefaultPodLabelsAndAnnotations injects default labels and annotations into the driver
// and executor pod specs if they are not already set. Existing keys take precedence.
func ApplyDefaultPodLabelsAndAnnotations(app *v1beta2.SparkApplication, defaultLabels, defaultAnnotations map[string]string) *v1beta2.SparkApplication {
	if len(defaultLabels) == 0 && len(defaultAnnotations) == 0 {
		return app
	}

	copied := app.DeepCopy()

	// Spark 2.x accepts native Kubernetes metadata settings but cannot load pod templates.
	if CompareSemanticVersion(copied.Spec.SparkVersion, "3.0.0") < 0 {
		if copied.Spec.SparkConf == nil {
			copied.Spec.SparkConf = make(map[string]string)
		}
		addDefaults := func(property string, defaults map[string]string) {
			for key, value := range defaults {
				conf := fmt.Sprintf(property, key)
				if _, exists := copied.Spec.SparkConf[conf]; !exists {
					copied.Spec.SparkConf[conf] = value
				}
			}
		}
		addDefaults(common.SparkKubernetesDriverLabelTemplate, defaultLabels)
		addDefaults(common.SparkKubernetesExecutorLabelTemplate, defaultLabels)
		addDefaults(common.SparkKubernetesDriverAnnotationTemplate, defaultAnnotations)
		addDefaults(common.SparkKubernetesExecutorAnnotationTemplate, defaultAnnotations)
		return copied
	}

	if copied.Spec.Driver.Template == nil {
		copied.Spec.Driver.Template = defaultPodTemplate(common.SparkDriverContainerName)
	}
	applyDefaultsToPodTemplate(copied.Spec.Driver.Template, defaultLabels, defaultAnnotations,
		copied.Spec.Driver.Labels, copied.Spec.Driver.Annotations)

	if copied.Spec.Executor.Template == nil {
		copied.Spec.Executor.Template = defaultPodTemplate(common.Spark3DefaultExecutorContainerName)
	}
	applyDefaultsToPodTemplate(copied.Spec.Executor.Template, defaultLabels, defaultAnnotations,
		copied.Spec.Executor.Labels, copied.Spec.Executor.Annotations)

	return copied
}

// Generated templates need the standard Spark container and the webhook mutations
// normally requested when the application omits a pod template.
func defaultPodTemplate(containerName string) *corev1.PodTemplateSpec {
	return &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{common.LabelMutatedBySparkOperator: "true"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: containerName}}},
	}
}

// applyDefaultsToPodTemplate injects default labels/annotations onto a pod template,
// skipping any key that already exists on the template or in spec-level overrides.
func applyDefaultsToPodTemplate(template *corev1.PodTemplateSpec, defaultLabels, defaultAnnotations, specLabels, specAnnotations map[string]string) {
	if len(defaultLabels) > 0 {
		if template.Labels == nil {
			template.Labels = make(map[string]string)
		}
		for k, v := range defaultLabels {
			if _, exists := template.Labels[k]; exists {
				continue
			}
			if _, exists := specLabels[k]; exists {
				continue
			}
			template.Labels[k] = v
		}
	}
	if len(defaultAnnotations) > 0 {
		if template.Annotations == nil {
			template.Annotations = make(map[string]string)
		}
		for k, v := range defaultAnnotations {
			if _, exists := template.Annotations[k]; exists {
				continue
			}
			if _, exists := specAnnotations[k]; exists {
				continue
			}
			template.Annotations[k] = v
		}
	}
}

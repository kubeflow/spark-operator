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
	lastAttemptTime := app.Status.LastSubmissionAttemptTime
	switch app.Status.AppState.State {
	case v1beta2.ApplicationStateFailedSubmission:
		retryInterval = app.Spec.RestartPolicy.OnSubmissionFailureRetryInterval
	case v1beta2.ApplicationStateFailing:
		retryInterval = app.Spec.RestartPolicy.OnFailureRetryInterval
		// Count from the end of the run, or a run longer than the interval is retried with no delay.
		// A termination time older than the submission belongs to an earlier run.
		if app.Status.TerminationTime.After(lastAttemptTime.Time) {
			lastAttemptTime = app.Status.TerminationTime
		}
	}
	// The interval is normally defaulted by the mutating webhook, which does not run when
	// the webhook is disabled. Fall back to the same default so the retry can proceed.
	if retryInterval == nil {
		retryInterval = ptr.To(v1beta2.DefaultRestartPolicyRetryIntervalSeconds)
	}

	attemptsDone := app.Status.SubmissionAttempts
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
		if value, err := resource.ParseQuantity(ConvertJavaMemoryStringToK8sMemoryString(*app.Spec.Driver.Memory)); err == nil {
			minResource[corev1.ResourceMemory] = value
		}
	}
	if app.Spec.Driver.MemoryOverhead != nil {
		if value, err := resource.ParseQuantity(ConvertJavaMemoryStringToK8sMemoryString(*app.Spec.Driver.MemoryOverhead)); err == nil {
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
		if value, err := resource.ParseQuantity(ConvertJavaMemoryStringToK8sMemoryString(*app.Spec.Executor.Memory)); err == nil {
			minResource[corev1.ResourceMemory] = value
		}
	}
	if app.Spec.Executor.MemoryOverhead != nil {
		if value, err := resource.ParseQuantity(ConvertJavaMemoryStringToK8sMemoryString(*app.Spec.Executor.MemoryOverhead)); err == nil {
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

// sparkConfInt32 reads an int32 value from app.Spec.SparkConf[key].
// Returns (value, true) on success, (0, false) if the key is absent, unparsable,
// or negative. Negative values are treated as absent because executor counts must
// be non-negative; silently ignoring them matches IsDynamicAllocationEnabled's
// behaviour for unparsable values.
func sparkConfInt32(app *v1beta2.SparkApplication, key string) (int32, bool) {
	raw, found := app.Spec.SparkConf[key]
	if !found {
		return 0, false
	}
	v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
	if err != nil || v < 0 {
		return 0, false
	}
	return int32(v), true
}

// effectiveDynamicAllocationEnabled mirrors how spark-submit decides whether dynamic
// allocation is active. The CRD Enabled=true field always wins (dynamicAllocationOption
// emits its --conf after sparkConfOption, so it is last-wins at the Spark level too).
// When the CRD does not set Enabled=true the sparkConf value governs. An unparsable
// sparkConf value is treated as false; Spark would reject the app at submit time anyway.
func effectiveDynamicAllocationEnabled(app *v1beta2.SparkApplication) bool {
	if app.Spec.DynamicAllocation != nil && app.Spec.DynamicAllocation.Enabled {
		return true
	}
	val, ok := app.Spec.SparkConf[common.SparkDynamicAllocationEnabled]
	if !ok {
		return false
	}
	enabled, err := ParseSparkBoolean(val)
	if err != nil {
		return false
	}
	return enabled
}

// GetInitialExecutorNumber calculates the initial number of executor pods that will be
// requested by the driver on startup.
//
// Precedence rule (mirrors how the operator builds spark-submit args): CRD fields take
// precedence over sparkConf entries for the same logical setting. When a CRD field is set it
// is used; otherwise the corresponding sparkConf key is consulted.
//
// Mirrors Spark's SchedulerBackendUtils.getInitialTargetExecutorNumber:
// https://github.com/apache/spark/blob/ba208b9ca99990fa329c36b28d0aa2a5f4d0a77e/core/src/main/scala/org/apache/spark/scheduler/cluster/SchedulerBackendUtils.scala#L31
//
// Dynamic allocation enabled:
//
//	initialNumExecutors = max(0, max(instances, max(initialExecutors, minExecutors)))
//	where initialExecutors defaults to minExecutors, and all values default to 0.
//
// Dynamic allocation disabled:
//
//	initialNumExecutors = instances, defaulting to 2 when unset.
//	Negative CRD instances values are clamped to 0.
func GetInitialExecutorNumber(app *v1beta2.SparkApplication) int32 {
	// Resolve spark.executor.instances from CRD first, then sparkConf.
	// sparkConfInt32 already rejects negatives. CRD values may be negative if the
	// spec bypasses webhook validation; clamp at the return sites below.
	var instances int32
	var instancesSet bool
	if app.Spec.Executor.Instances != nil {
		instances = *app.Spec.Executor.Instances
		instancesSet = true
	} else if v, ok := sparkConfInt32(app, common.SparkExecutorInstances); ok {
		instances = v
		instancesSet = true
	}

	if !effectiveDynamicAllocationEnabled(app) {
		if instancesSet {
			return max(0, instances)
		}
		return 2
	}

	// Dynamic allocation is enabled. Resolve minExecutors and initialExecutors from
	// CRD fields first, falling back to sparkConf.
	var minExecutors int32
	if app.Spec.DynamicAllocation != nil && app.Spec.DynamicAllocation.MinExecutors != nil {
		minExecutors = max(0, *app.Spec.DynamicAllocation.MinExecutors)
	} else if v, ok := sparkConfInt32(app, common.SparkDynamicAllocationMinExecutors); ok {
		minExecutors = v
	}

	// initialExecutors defaults to minExecutors when unset (Spark behaviour).
	initialExecutors := minExecutors
	if app.Spec.DynamicAllocation != nil && app.Spec.DynamicAllocation.InitialExecutors != nil {
		initialExecutors = max(0, *app.Spec.DynamicAllocation.InitialExecutors)
	} else if v, ok := sparkConfInt32(app, common.SparkDynamicAllocationInitialExecutors); ok {
		initialExecutors = v
	}

	return max(0, max(instances, max(initialExecutors, minExecutors)))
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

// IsJVMApp returns whether the application runs on the JVM, that is, whether its type is Java or Scala.
// Spark applies a smaller default memory overhead factor to JVM applications than to Python and R ones.
func IsJVMApp(app *v1beta2.SparkApplication) bool {
	return app.Spec.Type == v1beta2.SparkApplicationTypeJava || app.Spec.Type == v1beta2.SparkApplicationTypeScala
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

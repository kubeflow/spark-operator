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

package webhook

import (
	"context"
	"crypto/sha256"
	"fmt"
	"reflect"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
	"github.com/kubeflow/spark-operator/v2/pkg/util"
)

const (
	maxNameLength = 63
)

// +kubebuilder:webhook:admissionReviewVersions=v1,failurePolicy=fail,groups="",matchPolicy=Exact,mutating=true,name=mutate-pod.sparkoperator.k8s.io,path=/mutate--v1-pod,reinvocationPolicy=Never,resources=pods,sideEffects=None,verbs=create,versions=v1,webhookVersions=v1

// SparkPodDefaulter defaults Spark pods.
type SparkPodDefaulter struct {
	client client.Client
}

// SparkPodDefaulter implements admission.CustomDefaulter.
var _ admission.Defaulter[*corev1.Pod] = &SparkPodDefaulter{}

// NewSparkPodDefaulter creates a new SparkPodDefaulter instance.
func NewSparkPodDefaulter(client client.Client) *SparkPodDefaulter {
	return &SparkPodDefaulter{client: client}
}

// Default implements admission.Defaulter.
func (d *SparkPodDefaulter) Default(ctx context.Context, pod *corev1.Pod) error {
	if pod == nil {
		return nil
	}

	logger := log.FromContext(ctx)
	namespace := pod.Namespace

	appName := pod.Labels[common.LabelSparkAppName]
	if appName == "" {
		return nil
	}

	app := &v1beta2.SparkApplication{}
	if err := d.client.Get(ctx, types.NamespacedName{Name: appName, Namespace: namespace}, app); err != nil {
		return fmt.Errorf("failed to get SparkApplication %s/%s: %v", namespace, appName, err)
	}

	logger.Info("Mutating Pod", "phase", pod.Status.Phase)
	if err := mutateSparkPod(pod, app); err != nil {
		return fmt.Errorf("failed to mutate Spark pod: %v", err)
	}

	return nil
}

func addMemoryLimit(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	i := findContainer(pod)
	if i < 0 {
		return fmt.Errorf("failed to add memory limit as Spark container was not found in pod %s", pod.Name)
	}

	var memoryLimit *string
	if util.IsDriverPod(pod) {
		memoryLimit = app.Spec.Driver.MemoryLimit
	} else if util.IsExecutorPod(pod) {
		memoryLimit = app.Spec.Executor.MemoryLimit
	}

	if memoryLimit == nil {
		return nil
	}

	// Convert memory limit to a Kubernetes-style unit
	limitQuantity, err := resource.ParseQuantity(util.ConvertJavaMemoryStringToK8sMemoryString(*memoryLimit))
	if err != nil {
		return fmt.Errorf("failed to parse memory limit %s: %v", *memoryLimit, err)
	}

	if pod.Spec.Containers[i].Resources.Limits == nil {
		pod.Spec.Containers[i].Resources.Limits = corev1.ResourceList{}
	}

	// Apply the memory limit to the container's resources
	pod.Spec.Containers[i].Resources.Limits[corev1.ResourceMemory] = limitQuantity
	return nil
}

type mutateSparkPodOption func(pod *corev1.Pod, app *v1beta2.SparkApplication) error

func mutateSparkPod(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	options := []mutateSparkPodOption{
		addOwnerReference,
		addEnvVars,
		addEnvFrom,
		addHadoopConfigMap,
		addSparkConfigMap,
		addGeneralConfigMaps,
		addVolumes,
		addContainerPorts,
		addHostNetwork,
		addHostAliases,
		addInitContainers,
		addSidecarContainers,
		addDNSConfig,
		addPriorityClassName,
		addSchedulerName,
		addNodeSelectors,
		addAffinity,
		addTolerations,
		addMemoryLimit,
		addGPU,
		addPrometheusConfig,
		addContainerSecurityContext,
		addPodSecurityContext,
		addTerminationGracePeriodSeconds,
		addPodLifeCycleConfig,
		addShareProcessNamespace,
		// Must run last, when all containers and generated volumes are in the pod.
		addMissingVolumes,
	}

	for _, option := range options {
		if err := option(pod, app); err != nil {
			return err
		}
	}

	return nil
}

func addOwnerReference(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	if !util.IsDriverPod(pod) {
		return nil
	}
	ownerReference := util.GetOwnerReference(app)
	if !slices.ContainsFunc(pod.OwnerReferences, func(r metav1.OwnerReference) bool {
		return reflect.DeepEqual(r, ownerReference)
	}) {
		pod.OwnerReferences = append(pod.OwnerReferences, ownerReference)
	}
	return nil
}

func addVolumes(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	volumes := app.Spec.Volumes

	volumeMap := make(map[string]corev1.Volume)
	for _, v := range volumes {
		volumeMap[v.Name] = v
	}

	var volumeMounts []corev1.VolumeMount
	if util.IsDriverPod(pod) {
		volumeMounts = app.Spec.Driver.VolumeMounts
	} else if util.IsExecutorPod(pod) {
		volumeMounts = app.Spec.Executor.VolumeMounts
	}

	for _, m := range volumeMounts {
		// Skip adding localDirVolumes
		if strings.HasPrefix(m.Name, common.SparkLocalDirVolumePrefix) {
			continue
		}

		if v, ok := volumeMap[m.Name]; ok {
			if err := addVolume(pod, v); err != nil {
				return err
			}
			if err := addVolumeMount(pod, m); err != nil {
				return err
			}
		}
	}
	return nil
}

func addMissingVolumes(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	for _, container := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
		for _, m := range container.VolumeMounts {
			hasName := func(v corev1.Volume) bool { return v.Name == m.Name }
			if slices.ContainsFunc(pod.Spec.Volumes, hasName) {
				continue
			}
			if i := slices.IndexFunc(app.Spec.Volumes, hasName); i >= 0 {
				_ = addVolume(pod, app.Spec.Volumes[i])
			}
		}
	}
	return nil
}

func addVolume(pod *corev1.Pod, volume corev1.Volume) error {
	if i := slices.IndexFunc(pod.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == volume.Name }); i >= 0 {
		if !isSameVolume(volume, pod.Spec.Volumes[i]) {
			return fmt.Errorf("failed to add volume %s as the pod already has a different volume with the same name", volume.Name)
		}
		return nil
	}

	pod.Spec.Volumes = append(pod.Spec.Volumes, volume)
	return nil
}

// isSameVolume ignores fields that are not set in volume, as the API server may have set defaults for them in existing.
func isSameVolume(volume, existing corev1.Volume) bool {
	if !equality.Semantic.DeepDerivative(volume, existing) {
		return false
	}

	// DeepDerivative also ignores extra list entries, which are never API server defaults.
	switch {
	case volume.ConfigMap != nil:
		return len(volume.ConfigMap.Items) == len(existing.ConfigMap.Items)
	case volume.Secret != nil:
		return len(volume.Secret.Items) == len(existing.Secret.Items)
	case volume.DownwardAPI != nil:
		return len(volume.DownwardAPI.Items) == len(existing.DownwardAPI.Items)
	case volume.Projected != nil:
		return len(volume.Projected.Sources) == len(existing.Projected.Sources)
	}
	return true
}

func addVolumeMount(pod *corev1.Pod, mount corev1.VolumeMount) error {
	i := findContainer(pod)
	if i < 0 {
		return fmt.Errorf("failed to add volumeMounts as Spark container not found")
	}

	mounts := pod.Spec.Containers[i].VolumeMounts
	if j := slices.IndexFunc(mounts, func(m corev1.VolumeMount) bool { return m.MountPath == mount.MountPath }); j >= 0 {
		if !equality.Semantic.DeepEqual(mount, mounts[j]) {
			return fmt.Errorf("failed to mount volume %s as the Spark container already has a different mount at %s", mount.Name, mount.MountPath)
		}
		return nil
	}

	pod.Spec.Containers[i].VolumeMounts = append(pod.Spec.Containers[i].VolumeMounts, mount)
	return nil
}

func addEnvVars(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	i := findContainer(pod)
	if util.IsDriverPod(pod) {
		if len(app.Spec.Driver.Env) == 0 {
			return nil
		} else if i < 0 {
			return fmt.Errorf("failed to add envs as driver container not found")
		}
		pod.Spec.Containers[i].Env = append(pod.Spec.Containers[i].Env, app.Spec.Driver.Env...)
	} else if util.IsExecutorPod(pod) {
		if len(app.Spec.Executor.Env) == 0 {
			return nil
		} else if i < 0 {
			return fmt.Errorf("failed to add envs as executor container not found")
		}
		pod.Spec.Containers[i].Env = append(pod.Spec.Containers[i].Env, app.Spec.Executor.Env...)
	}
	return nil
}

func addEnvFrom(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var envFrom []corev1.EnvFromSource
	if util.IsDriverPod(pod) {
		envFrom = app.Spec.Driver.EnvFrom
	} else if util.IsExecutorPod(pod) {
		envFrom = app.Spec.Executor.EnvFrom
	}

	i := findContainer(pod)
	if i < 0 {
		return fmt.Errorf("failed to add envFrom as Spark container not found")
	}

	pod.Spec.Containers[i].EnvFrom = append(pod.Spec.Containers[i].EnvFrom, envFrom...)
	return nil
}

func addEnvironmentVariable(pod *corev1.Pod, name, value string) error {
	i := findContainer(pod)
	if i < 0 {
		return fmt.Errorf("failed to add env as Spark container not found")
	}

	pod.Spec.Containers[i].Env = append(pod.Spec.Containers[i].Env, corev1.EnvVar{
		Name:  name,
		Value: value,
	})
	return nil
}

func addSparkConfigMap(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	if app.Spec.SparkConfigMap == nil {
		return nil
	}

	if err := addConfigMapVolume(pod, *app.Spec.SparkConfigMap, common.SparkConfigMapVolumeName); err != nil {
		return err
	}

	if err := addConfigMapVolumeMount(pod, common.SparkConfigMapVolumeName, common.DefaultSparkConfDir); err != nil {
		return err
	}

	if err := addEnvironmentVariable(pod, common.EnvSparkConfDir, common.DefaultSparkConfDir); err != nil {
		return err
	}

	return nil
}

func addHadoopConfigMap(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	if app.Spec.HadoopConfigMap == nil {
		return nil
	}

	if err := addConfigMapVolume(pod, *app.Spec.HadoopConfigMap, common.HadoopConfigMapVolumeName); err != nil {
		return err
	}

	if err := addConfigMapVolumeMount(pod, common.HadoopConfigMapVolumeName, common.DefaultHadoopConfDir); err != nil {
		return err
	}

	if err := addEnvironmentVariable(pod, common.EnvHadoopConfDir, common.DefaultHadoopConfDir); err != nil {
		return err
	}

	return nil
}

func addGeneralConfigMaps(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var configMaps []v1beta2.NamePath
	if util.IsDriverPod(pod) {
		configMaps = app.Spec.Driver.ConfigMaps
	} else if util.IsExecutorPod(pod) {
		configMaps = app.Spec.Executor.ConfigMaps
	}

	for _, namePath := range configMaps {
		volumeName := getConfigMapVolumeName(namePath.Name)
		if err := addConfigMapVolume(pod, namePath.Name, volumeName); err != nil {
			return err
		}

		if err := addConfigMapVolumeMount(pod, volumeName, namePath.Path); err != nil {
			return err
		}
	}
	return nil
}

func getConfigMapVolumeName(configMapName string) string {
	const volumeSuffix = "-vol"
	preferredName := configMapName + volumeSuffix
	if len(preferredName) <= maxNameLength && !strings.Contains(preferredName, ".") {
		return preferredName
	}

	// ConfigMap names are DNS subdomains and may contain dots, while volume names
	// must be DNS labels. Add a hash so sanitizing or truncating stays unique.
	sanitizedName := strings.ReplaceAll(configMapName, ".", "-")
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(configMapName)))[:8]
	hashedSuffix := "-" + hash + volumeSuffix
	maxPrefixLength := maxNameLength - len(hashedSuffix)
	if len(sanitizedName) > maxPrefixLength {
		sanitizedName = sanitizedName[:maxPrefixLength]
	}
	sanitizedName = strings.TrimRight(sanitizedName, "-")
	return sanitizedName + hashedSuffix
}

func addPrometheusConfig(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	// Skip if Prometheus Monitoring is not enabled or an in-container ConfigFile is used,
	// in which cases a Prometheus ConfigMap won't be created.
	if !util.PrometheusMonitoringEnabled(app) || (util.HasMetricsPropertiesFile(app) && util.HasPrometheusConfigFile(app)) {
		return nil
	}

	if util.IsDriverPod(pod) && !util.ExposeDriverMetrics(app) {
		return nil
	}
	if util.IsExecutorPod(pod) && !util.ExposeExecutorMetrics(app) {
		return nil
	}

	name := util.GetPrometheusConfigMapName(app)
	volumeName := getConfigMapVolumeName(name)
	mountPath := common.PrometheusConfigMapMountPath
	promPort := common.DefaultPrometheusJavaAgentPort
	if app.Spec.Monitoring.Prometheus.Port != nil {
		promPort = *app.Spec.Monitoring.Prometheus.Port
	}
	promProtocol := common.DefaultPrometheusPortProtocol
	promPortName := common.DefaultPrometheusPortName
	if app.Spec.Monitoring.Prometheus.PortName != nil {
		promPortName = *app.Spec.Monitoring.Prometheus.PortName
	}

	if err := addConfigMapVolume(pod, name, volumeName); err != nil {
		return err
	}

	if err := addConfigMapVolumeMount(pod, volumeName, mountPath); err != nil {
		return fmt.Errorf("failed to mount volume %s in path %s: %v", volumeName, mountPath, err)
	}

	if err := addContainerPort(pod, promPort, promProtocol, promPortName); err != nil {
		return fmt.Errorf("failed to expose port %d to scrape metrics outside the pod: %v", promPort, err)
	}

	return nil
}

func addContainerPorts(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var ports []v1beta2.Port

	if util.IsDriverPod(pod) {
		ports = app.Spec.Driver.Ports
	} else if util.IsExecutorPod(pod) {
		ports = app.Spec.Executor.Ports
	}

	for _, p := range ports {
		if err := addContainerPort(pod, p.ContainerPort, p.Protocol, p.Name); err != nil {
			return fmt.Errorf("failed to expose port named %s: %v", p.Name, err)
		}
	}
	return nil
}

func addContainerPort(pod *corev1.Pod, port int32, protocol string, portName string) error {
	i := findContainer(pod)
	if i < 0 {
		return fmt.Errorf("failed to add containerPort %d as Spark container not found", port)
	}

	containerPort := corev1.ContainerPort{
		Name:          portName,
		ContainerPort: port,
		Protocol:      corev1.Protocol(protocol),
	}
	pod.Spec.Containers[i].Ports = append(pod.Spec.Containers[i].Ports, containerPort)
	return nil
}

func addConfigMapVolume(pod *corev1.Pod, configMapName string, configMapVolumeName string) error {
	volume := corev1.Volume{
		Name: configMapVolumeName,
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{
					Name: configMapName,
				},
			},
		},
	}
	return addVolume(pod, volume)
}

func addConfigMapVolumeMount(pod *corev1.Pod, configMapVolumeName string, mountPath string) error {
	mount := corev1.VolumeMount{
		Name:      configMapVolumeName,
		ReadOnly:  true,
		MountPath: mountPath,
	}
	return addVolumeMount(pod, mount)
}

func addAffinity(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var affinity *corev1.Affinity
	if util.IsDriverPod(pod) {
		affinity = app.Spec.Driver.Affinity
	} else if util.IsExecutorPod(pod) {
		affinity = app.Spec.Executor.Affinity
	}
	if affinity == nil {
		return nil
	}
	pod.Spec.Affinity = affinity.DeepCopy()
	return nil
}

func addTolerations(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var tolerations []corev1.Toleration
	if util.IsDriverPod(pod) {
		tolerations = app.Spec.Driver.Tolerations
	} else if util.IsExecutorPod(pod) {
		tolerations = app.Spec.Executor.Tolerations
	}

	if pod.Spec.Tolerations == nil {
		pod.Spec.Tolerations = []corev1.Toleration{}
	}

	pod.Spec.Tolerations = append(pod.Spec.Tolerations, tolerations...)
	return nil
}

func addNodeSelectors(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var nodeSelector map[string]string
	if util.IsDriverPod(pod) {
		nodeSelector = app.Spec.Driver.NodeSelector
	} else if util.IsExecutorPod(pod) {
		nodeSelector = app.Spec.Executor.NodeSelector
	}

	if pod.Spec.NodeSelector == nil {
		pod.Spec.NodeSelector = make(map[string]string)
	}

	for k, v := range nodeSelector {
		pod.Spec.NodeSelector[k] = v
	}
	return nil
}

func addDNSConfig(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var dnsConfig *corev1.PodDNSConfig
	if util.IsDriverPod(pod) {
		dnsConfig = app.Spec.Driver.DNSConfig
	} else if util.IsExecutorPod(pod) {
		dnsConfig = app.Spec.Executor.DNSConfig
	}

	if dnsConfig != nil {
		pod.Spec.DNSConfig = dnsConfig
	}
	return nil
}

func addSchedulerName(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var schedulerName *string
	// NOTE: Preferred to use `BatchScheduler` if application spec has it configured.
	if app.Spec.BatchScheduler != nil {
		schedulerName = app.Spec.BatchScheduler
	} else if util.IsDriverPod(pod) {
		schedulerName = app.Spec.Driver.SchedulerName
	} else if util.IsExecutorPod(pod) {
		schedulerName = app.Spec.Executor.SchedulerName
	}

	if schedulerName == nil || *schedulerName == "" {
		return nil
	}

	pod.Spec.SchedulerName = *schedulerName
	return nil
}

func addPriorityClassName(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var priorityClassName *string

	if util.IsDriverPod(pod) {
		priorityClassName = app.Spec.Driver.PriorityClassName
	} else if util.IsExecutorPod(pod) {
		priorityClassName = app.Spec.Executor.PriorityClassName
	}

	if priorityClassName != nil && *priorityClassName != "" {
		pod.Spec.PriorityClassName = *priorityClassName
		pod.Spec.Priority = nil
		pod.Spec.PreemptionPolicy = nil
	}

	return nil
}

func addPodSecurityContext(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var securityContext *corev1.PodSecurityContext
	if util.IsDriverPod(pod) {
		securityContext = app.Spec.Driver.PodSecurityContext
	} else if util.IsExecutorPod(pod) {
		securityContext = app.Spec.Executor.PodSecurityContext
	}

	if securityContext != nil {
		pod.Spec.SecurityContext = securityContext
	}
	return nil
}

func addContainerSecurityContext(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	i := findContainer(pod)
	if util.IsDriverPod(pod) {
		if i < 0 {
			return fmt.Errorf("driver container not found in pod")
		}
		if app.Spec.Driver.SecurityContext == nil {
			return nil
		}
		pod.Spec.Containers[i].SecurityContext = app.Spec.Driver.SecurityContext
	} else if util.IsExecutorPod(pod) {
		if i < 0 {
			return fmt.Errorf("executor container not found in pod")
		}
		if app.Spec.Executor.SecurityContext == nil {
			return nil
		}
		pod.Spec.Containers[i].SecurityContext = app.Spec.Executor.SecurityContext
	}
	return nil
}

func addSidecarContainers(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var sidecars []corev1.Container
	if util.IsDriverPod(pod) {
		sidecars = app.Spec.Driver.Sidecars
	} else if util.IsExecutorPod(pod) {
		sidecars = app.Spec.Executor.Sidecars
	}

	for _, sidecar := range sidecars {
		if !hasContainer(pod, &sidecar) {
			pod.Spec.Containers = append(pod.Spec.Containers, *sidecar.DeepCopy())
		}
	}
	return nil
}

func addInitContainers(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var initContainers []corev1.Container
	if util.IsDriverPod(pod) {
		initContainers = app.Spec.Driver.InitContainers
	} else if util.IsExecutorPod(pod) {
		initContainers = app.Spec.Executor.InitContainers
	}

	if pod.Spec.InitContainers == nil {
		pod.Spec.InitContainers = []corev1.Container{}
	}

	for _, container := range initContainers {
		if !hasInitContainer(pod, &container) {
			pod.Spec.InitContainers = append(pod.Spec.InitContainers, *container.DeepCopy())
		}
	}
	return nil
}

func addGPU(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var gpu *v1beta2.GPUSpec
	if util.IsDriverPod(pod) {
		gpu = app.Spec.Driver.GPU
	}
	if util.IsExecutorPod(pod) {
		gpu = app.Spec.Executor.GPU
	}
	if gpu == nil {
		return nil
	}

	logger := log.FromContext(context.TODO())
	if gpu.Name == "" {
		logger.V(1).Info(fmt.Sprintf("Please specify GPU resource name, such as: nvidia.com/gpu, amd.com/gpu etc. Current gpu spec: %+v", gpu))
		return nil
	}
	if gpu.Quantity <= 0 {
		logger.V(1).Info(fmt.Sprintf("GPU Quantity must be positive. Current gpu spec: %+v", gpu))
		return nil
	}

	i := findContainer(pod)
	if i < 0 {
		return fmt.Errorf("failed to add GPU as Spark container was not found in pod %s", pod.Name)
	}
	if pod.Spec.Containers[i].Resources.Limits == nil {
		pod.Spec.Containers[i].Resources.Limits = make(corev1.ResourceList)
	}
	pod.Spec.Containers[i].Resources.Limits[corev1.ResourceName(gpu.Name)] = *resource.NewQuantity(gpu.Quantity, resource.DecimalSI)
	return nil
}

func addHostNetwork(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var hostNetwork *bool
	if util.IsDriverPod(pod) {
		hostNetwork = app.Spec.Driver.HostNetwork
	}
	if util.IsExecutorPod(pod) {
		hostNetwork = app.Spec.Executor.HostNetwork
	}

	if hostNetwork == nil || !*hostNetwork {
		return nil
	}

	// For Pods with hostNetwork, explicitly set its DNS policy to “ClusterFirstWithHostNet”
	// Detail: https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/#pod-s-dns-policy
	pod.Spec.HostNetwork = true
	pod.Spec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
	return nil
}

func addTerminationGracePeriodSeconds(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var gracePeriodSeconds *int64
	if util.IsDriverPod(pod) {
		gracePeriodSeconds = app.Spec.Driver.TerminationGracePeriodSeconds
	} else if util.IsExecutorPod(pod) {
		gracePeriodSeconds = app.Spec.Executor.TerminationGracePeriodSeconds
	}

	if gracePeriodSeconds == nil {
		return nil
	}

	pod.Spec.TerminationGracePeriodSeconds = gracePeriodSeconds
	return nil
}

func addPodLifeCycleConfig(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var lifeCycle *corev1.Lifecycle
	if util.IsDriverPod(pod) {
		lifeCycle = app.Spec.Driver.Lifecycle
	} else if util.IsExecutorPod(pod) {
		lifeCycle = app.Spec.Executor.Lifecycle
	}
	if lifeCycle == nil {
		return nil
	}

	i := findContainer(pod)
	if i < 0 {
		return fmt.Errorf("failed to add lifecycle config as Spark container was not found in pod %s", pod.Name)
	}

	pod.Spec.Containers[i].Lifecycle = lifeCycle
	return nil
}

func addHostAliases(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var hostAliases []corev1.HostAlias
	if util.IsDriverPod(pod) {
		hostAliases = app.Spec.Driver.HostAliases
	} else if util.IsExecutorPod(pod) {
		hostAliases = app.Spec.Executor.HostAliases
	}

	pod.Spec.HostAliases = append(pod.Spec.HostAliases, hostAliases...)
	return nil
}

func addShareProcessNamespace(pod *corev1.Pod, app *v1beta2.SparkApplication) error {
	var shareProcessNamespace *bool
	if util.IsDriverPod(pod) {
		shareProcessNamespace = app.Spec.Driver.ShareProcessNamespace
	} else if util.IsExecutorPod(pod) {
		shareProcessNamespace = app.Spec.Executor.ShareProcessNamespace
	}

	if shareProcessNamespace == nil || !*shareProcessNamespace {
		return nil
	}

	pod.Spec.ShareProcessNamespace = shareProcessNamespace
	return nil
}

func findContainer(pod *corev1.Pod) int {
	var candidateContainerNames []string
	if util.IsDriverPod(pod) {
		candidateContainerNames = append(candidateContainerNames, common.SparkDriverContainerName)
	} else if util.IsExecutorPod(pod) {
		// Spark 3.x changed the default executor container name so we need to include both.
		candidateContainerNames = append(candidateContainerNames, common.SparkExecutorContainerName, common.Spark3DefaultExecutorContainerName)
	}

	// return -1 if the pod is not a Driver or an Executor pod
	if len(candidateContainerNames) == 0 {
		return -1
	}

	for i := 0; i < len(pod.Spec.Containers); i++ {
		for _, name := range candidateContainerNames {
			if pod.Spec.Containers[i].Name == name {
				return i
			}
		}
	}
	// if no containers match the candidateContainerNames, assume the first container is the spark container.
	return 0
}

func hasContainer(pod *corev1.Pod, container *corev1.Container) bool {
	for _, c := range pod.Spec.Containers {
		if container.Name == c.Name && container.Image == c.Image {
			return true
		}
	}
	return false
}

func hasInitContainer(pod *corev1.Pod, container *corev1.Container) bool {
	for _, c := range pod.Spec.InitContainers {
		if container.Name == c.Name && container.Image == c.Image {
			return true
		}
	}
	return false
}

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
	"fmt"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
	"github.com/kubeflow/spark-operator/v2/pkg/util"
)

type sparkConnectOptionFunc func(*v1alpha1.SparkConnect) ([]string, error)

// buildStartConnectServerArgs returns the arguments for starting Spark Connect server.
func buildStartConnectServerArgs(conn *v1alpha1.SparkConnect) ([]string, error) {
	optionFuncs := []sparkConnectOptionFunc{
		masterOption,
		namespaceOption,
		imageOption,
		dependenciesOption,
		sparkConfOption,
		hadoopConfOption,
		driverConfOption,
		executorConfOption,
		gpuConfOption,
		executorPodTemplateOption,
		dynamicAllocationOption,
	}

	// The server script path is part of the container entrypoint, so the
	// arguments built here contain only the options passed to that script.
	var args []string

	for _, optionFunc := range optionFuncs {
		option, err := optionFunc(conn)
		if err != nil {
			return nil, err
		}
		args = append(args, option...)
	}

	return args, nil
}

func masterOption(_ *v1alpha1.SparkConnect) ([]string, error) {
	masterURL, err := util.GetMasterURL()
	if err != nil {
		return nil, fmt.Errorf("failed to get master URL: %v", err)
	}
	args := []string{
		"--master",
		masterURL,
	}
	return args, nil
}

func namespaceOption(conn *v1alpha1.SparkConnect) ([]string, error) {
	args := []string{
		"--conf",
		fmt.Sprintf("%s=%s", common.SparkKubernetesNamespace, conn.Namespace),
	}
	return args, nil
}

func imageOption(conn *v1alpha1.SparkConnect) ([]string, error) {
	var args []string

	executorImage := ""
	if conn.Spec.Image != nil && *conn.Spec.Image != "" {
		executorImage = *conn.Spec.Image
	}

	template := conn.Spec.Executor.Template
	if template != nil && len(template.Spec.Containers) != 0 {

		container := util.GetContainerByNameOrFirst(
			template.Spec.Containers,
			common.Spark3DefaultExecutorContainerName,
		)

		if container.Image != "" {
			executorImage = container.Image
		}
	}

	if executorImage == "" {
		return nil, fmt.Errorf("image is not specified")
	}

	args = append(
		args,
		"--conf",
		fmt.Sprintf("%s=%s", common.SparkKubernetesContainerImage, executorImage),
		"--conf",
		fmt.Sprintf("%s=%s", common.SparkKubernetesExecutorContainerImage, executorImage),
	)

	return args, nil
}

func dependenciesOption(conn *v1alpha1.SparkConnect) ([]string, error) {
	var args []string
	deps := conn.Spec.Deps

	// Options are passed as individual container arguments via "$@", so values
	// are not shell-interpreted and do not need quoting.
	if len(deps.Jars) > 0 {
		args = append(args, "--jars", strings.Join(deps.Jars, ","))
	}

	if len(deps.Packages) > 0 {
		args = append(args, "--packages", strings.Join(deps.Packages, ","))
	}

	if len(deps.ExcludePackages) > 0 {
		args = append(args, "--exclude-packages", strings.Join(deps.ExcludePackages, ","))
	}

	if len(deps.Repositories) > 0 {
		args = append(args, "--repositories", strings.Join(deps.Repositories, ","))
	}

	// The Apache Spark image runs as a non-root user whose passwd HOME may not
	// exist; Ivy must write under a writable directory to resolve Maven coords.
	if len(deps.Packages) > 0 || len(deps.ExcludePackages) > 0 || len(deps.Repositories) > 0 {
		args = append(args, "--conf", "spark.jars.ivy=/tmp/.ivy2")
	}

	return args, nil
}

func sparkConfOption(conn *v1alpha1.SparkConnect) ([]string, error) {
	if conn.Spec.SparkConf == nil {
		return nil, nil
	}
	var args []string
	// Add Spark configuration properties.
	for key, value := range conn.Spec.SparkConf {
		// Configuration property for the driver pod name has already been set.
		if key != common.SparkKubernetesDriverPodName {
			args = append(args, "--conf", fmt.Sprintf("%s=%s", key, value))
		}
	}
	return args, nil
}

func hadoopConfOption(conn *v1alpha1.SparkConnect) ([]string, error) {
	if conn.Spec.HadoopConf == nil {
		return nil, nil
	}
	var args []string
	// Add Hadoop configuration properties.
	for key, value := range conn.Spec.HadoopConf {
		if strings.HasPrefix(key, common.SparkHadoopPropertiesPrefix) {
			args = append(args, "--conf", fmt.Sprintf("%s=%s", key, value))
		} else {
			// Add prefix to the configuration key if it does not start with `spark.hadoop.`.
			// Users will be able to use the configuration key with or without prefix.
			args = append(args, "--conf", fmt.Sprintf("%s=%s", common.SparkHadoopPropertiesPrefix+key, value))
		}
	}
	return args, nil
}

var driverPorts = [...]struct {
	key  string
	name string
	port int32
}{
	{"spark.driver.port", "driver-rpc", 7078},
	{"spark.driver.blockManager.port", "blockmanager", 7079},
}

func parseDriverPort(value string) (int32, error) {
	port, err := strconv.ParseUint(value, 10, 16)
	if err != nil || port == 0 {
		return 0, fmt.Errorf("expected a port between 1 and 65535")
	}
	return int32(port), nil
}

func driverConfOption(conn *v1alpha1.SparkConnect) ([]string, error) {
	var args []string
	var property string

	property = fmt.Sprintf(common.SparkKubernetesDriverLabelTemplate, common.LabelLaunchedBySparkOperator)
	args = append(args, "--conf", fmt.Sprintf("%s=%s", property, "true"))

	property = fmt.Sprintf(common.SparkKubernetesDriverLabelTemplate, common.LabelSparkConnectName)
	args = append(args, "--conf", fmt.Sprintf("%s=%s", property, conn.Name))

	// Populate SparkApplication labels to driver pod
	for key, value := range conn.Labels {
		property = fmt.Sprintf(common.SparkKubernetesDriverLabelTemplate, key)
		args = append(args, "--conf", fmt.Sprintf("%s=%s", property, value))
	}

	// Driver memory
	if conn.Spec.Server.Memory != nil {
		args = append(args, "--conf",
			fmt.Sprintf("%s=%s", common.SparkDriverMemory, *conn.Spec.Server.Memory))
	}

	args = append(args, "--conf", "spark.driver.bindAddress=0.0.0.0")

	// Property "spark.driver.host" is appended by the container entrypoint, which
	// resolves POD_IP at runtime and wraps IPv6 addresses in brackets.
	var previousPort int32
	for _, driverPort := range driverPorts {
		port := driverPort.port
		if value, configured := conn.Spec.SparkConf[driverPort.key]; configured {
			var err error
			port, err = parseDriverPort(value)
			if err != nil {
				return nil, fmt.Errorf("invalid %s: %w", driverPort.key, err)
			}
		} else {
			args = append(args, "--conf", fmt.Sprintf("%s=%d", driverPort.key, port))
		}
		if port == previousPort {
			return nil, fmt.Errorf("spark.driver.port and spark.driver.blockManager.port must be different")
		}
		previousPort = port
	}

	// Driver pod name
	args = append(args, "--conf", fmt.Sprintf("%s=%s", common.SparkKubernetesDriverPodName, fmt.Sprintf("%s-server", conn.Name)))

	return args, nil
}

func executorConfOption(conn *v1alpha1.SparkConnect) ([]string, error) {
	var args []string
	var property string

	// Add a label to mark the pod as created by SparkOperator
	property = fmt.Sprintf(common.SparkKubernetesExecutorLabelTemplate, common.LabelLaunchedBySparkOperator)
	args = append(args, "--conf", fmt.Sprintf("%s=%s", property, "true"))

	// Add a label to recognize SparkConnect object name
	property = fmt.Sprintf(common.SparkKubernetesExecutorLabelTemplate, common.LabelSparkConnectName)
	args = append(args, "--conf", fmt.Sprintf("%s=%s", property, conn.Name))

	// Populate SparkApplication labels to executor pod
	for key, value := range conn.Labels {
		property := fmt.Sprintf(common.SparkKubernetesExecutorLabelTemplate, key)
		args = append(args, "--conf", fmt.Sprintf("%s=%s", property, value))
	}

	// Executor instances
	if conn.Spec.Executor.Instances != nil {
		args = append(args, "--conf",
			fmt.Sprintf("%s=%d", common.SparkExecutorInstances, *conn.Spec.Executor.Instances))
	}

	// Executor cores
	if conn.Spec.Executor.Cores != nil {
		// Property "spark.executor.cores" does not allow float values.
		args = append(args, "--conf",
			fmt.Sprintf("%s=%d", common.SparkExecutorCores, *conn.Spec.Executor.Cores))
	}

	// Executor memory
	if conn.Spec.Executor.Memory != nil {
		args = append(args, "--conf",
			fmt.Sprintf("%s=%s", common.SparkExecutorMemory, *conn.Spec.Executor.Memory))
	}

	// Executor CPU request
	if conn.Spec.Executor.CoreRequest != nil {
		args = append(args, "--conf",
			fmt.Sprintf("%s=%s", common.SparkKubernetesExecutorRequestCores, conn.Spec.Executor.CoreRequest.String()))
	}

	// Executor CPU limit
	if conn.Spec.Executor.CoreLimit != nil {
		args = append(args, "--conf",
			fmt.Sprintf("%s=%s", common.SparkKubernetesExecutorLimitCores, conn.Spec.Executor.CoreLimit.String()))
	}

	// Use SparkConnect object name as executor pod name prefix.
	args = append(args, "--conf", fmt.Sprintf("%s=%s", common.SparkKubernetesExecutorPodNamePrefix, conn.Name))

	return args, nil
}

// gpuConfOption configures Spark's resource scheduler in addition to pod resources.
func gpuConfOption(conn *v1alpha1.SparkConnect) ([]string, error) {
	var args []string
	for _, role := range []struct {
		name string
		gpu  *v1alpha1.GPUSpec
	}{
		{name: "driver", gpu: conn.Spec.Server.GPU},
		{name: "executor", gpu: conn.Spec.Executor.GPU},
	} {
		if role.gpu == nil {
			continue
		}
		vendor, name, ok := strings.Cut(role.gpu.Name, "/")
		if !ok || name != "gpu" || len(validation.IsDNS1123Subdomain(vendor)) != 0 {
			return nil, fmt.Errorf("%s GPU resource name must have the form <vendor-domain>/gpu, got %q", role.name, role.gpu.Name)
		}
		if role.gpu.Quantity <= 0 {
			return nil, fmt.Errorf("%s GPU quantity must be positive, got %d", role.name, role.gpu.Quantity)
		}
		args = append(args,
			"--conf", fmt.Sprintf("spark.%s.resource.gpu.amount=%d", role.name, role.gpu.Quantity),
			"--conf", fmt.Sprintf("spark.%s.resource.gpu.vendor=%s", role.name, vendor),
		)
	}
	return args, nil
}

// executorPodTemplateOption returns the executor pod template arguments.
func executorPodTemplateOption(conn *v1alpha1.SparkConnect) ([]string, error) {
	if conn.Spec.Executor.Template == nil {
		return []string{}, nil
	}

	podTemplateFile := fmt.Sprintf("/tmp/spark/%s", ExecutorPodTemplateFileName)
	if err := util.WriteObjectToFile(conn.Spec.Executor.Template, podTemplateFile); err != nil {
		return []string{}, err
	}

	args := []string{
		"--conf",
		fmt.Sprintf("%s=%s", common.SparkKubernetesExecutorPodTemplateFile, podTemplateFile),
		"--conf",
		fmt.Sprintf("%s=%s", common.SparkKubernetesExecutorPodTemplateContainerName, common.Spark3DefaultExecutorContainerName),
	}
	return args, nil
}

func dynamicAllocationOption(conn *v1alpha1.SparkConnect) ([]string, error) {
	if conn.Spec.DynamicAllocation == nil || !conn.Spec.DynamicAllocation.Enabled {
		return nil, nil
	}

	var args []string
	dynamicAllocation := conn.Spec.DynamicAllocation
	args = append(args, "--conf",
		fmt.Sprintf("%s=true", common.SparkDynamicAllocationEnabled))

	if dynamicAllocation.InitialExecutors != nil {
		args = append(args, "--conf",
			fmt.Sprintf("%s=%d", common.SparkDynamicAllocationInitialExecutors, *dynamicAllocation.InitialExecutors))
	}

	if dynamicAllocation.MinExecutors != nil {
		args = append(args, "--conf",
			fmt.Sprintf("%s=%d", common.SparkDynamicAllocationMinExecutors, *dynamicAllocation.MinExecutors))
	}

	if dynamicAllocation.MaxExecutors != nil {
		args = append(args, "--conf",
			fmt.Sprintf("%s=%d", common.SparkDynamicAllocationMaxExecutors, *dynamicAllocation.MaxExecutors))
	}

	shuffleTrackingEnabled := true
	if dynamicAllocation.ShuffleTrackingEnabled != nil {
		shuffleTrackingEnabled = *dynamicAllocation.ShuffleTrackingEnabled
	}

	args = append(args, "--conf",
		fmt.Sprintf("%s=%t", common.SparkDynamicAllocationShuffleTrackingEnabled, shuffleTrackingEnabled))
	if dynamicAllocation.ShuffleTrackingTimeout != nil {
		args = append(args, "--conf",
			fmt.Sprintf("%s=%d", common.SparkDynamicAllocationShuffleTrackingTimeout, *dynamicAllocation.ShuffleTrackingTimeout))
	}

	return args, nil
}

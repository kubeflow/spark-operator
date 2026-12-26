/*
Copyright The Kubeflow Authors.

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

package resourceusage

import (
	"fmt"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/util"
)

func isJVMApp(appType v1beta2.SparkApplicationType) bool {
	return appType == v1beta2.SparkApplicationTypeJava || appType == v1beta2.SparkApplicationTypeScala
}

// formatMi renders an already-whole-MiB value as a Kubernetes memory quantity.
func formatMi(mib int64) string {
	return fmt.Sprintf("%dMi", mib)
}

// executorPysparkMemoryMiB returns the pyspark memory contribution for Python
// executors, floored to whole MiB like every other component.
// spark.executor.pyspark.memory: bare number means MiB.
// https://spark.apache.org/docs/latest/configuration.html#execution-behavior
func executorPysparkMemoryMiB(app *v1beta2.SparkApplication) (int64, error) {
	pysparkMemory, found := app.Spec.SparkConf["spark.executor.pyspark.memory"]
	if app.Spec.Type != v1beta2.SparkApplicationTypePython || !found {
		return 0, nil
	}
	b, err := byteStringAsBytes(pysparkMemory, DefaultUnitMiB)
	if err != nil {
		return 0, fmt.Errorf("failed to parse spark.executor.pyspark.memory=%q: %w", pysparkMemory, err)
	}
	return b / bytesPerMiB, nil
}

// sparkOffHeapMemoryMiB returns the off-heap memory contribution, floored to
// whole MiB like every other component.
// spark.memory.offHeap.size: bare number means bytes (not MiB).
// https://spark.apache.org/docs/latest/configuration.html#memory-management
func sparkOffHeapMemoryMiB(app *v1beta2.SparkApplication) (int64, error) {
	value, found := app.Spec.SparkConf["spark.memory.offHeap.enabled"]
	if !found {
		return 0, nil
	}
	enabled, err := util.ParseSparkBoolean(value)
	if err != nil {
		return 0, fmt.Errorf("failed to parse spark.memory.offHeap.enabled=%q: %w", value, err)
	}
	if !enabled {
		return 0, nil
	}
	offHeapSize, found := app.Spec.SparkConf["spark.memory.offHeap.size"]
	if !found {
		return 0, nil
	}
	b, err := byteStringAsBytes(offHeapSize, DefaultUnitBytes)
	if err != nil {
		return 0, fmt.Errorf("failed to parse spark.memory.offHeap.size=%q: %w", offHeapSize, err)
	}
	return b / bytesPerMiB, nil
}

// driverMemoryRequest returns the total driver pod memory request as a MiB
// string. See effective_config.go for the precedence rules.
//
// https://github.com/apache/spark/blob/11b682cf5b7c5360a02410be288b7905eecc1d28/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/deploy/k8s/features/BasicDriverFeatureStep.scala#L88
func driverMemoryRequest(app *v1beta2.SparkApplication) (string, error) {
	cfg, err := effectiveDriverConfig(app)
	if err != nil {
		return "", err
	}
	return formatMi(cfg.totalMiB()), nil
}

// executorMemoryRequest returns the total executor pod memory request as a MiB
// string, including pyspark and off-heap contributions, each floored to whole
// MiB before being summed.
// See effective_config.go for the precedence rules.
//
// https://github.com/apache/spark/blob/11b682cf5b7c5360a02410be288b7905eecc1d28/resource-managers/kubernetes/core/src/main/scala/org/apache/spark/deploy/k8s/features/BasicExecutorFeatureStep.scala#L121
func executorMemoryRequest(app *v1beta2.SparkApplication) (string, error) {
	cfg, err := effectiveExecutorConfig(app)
	if err != nil {
		return "", err
	}

	pysparkMiB, err := executorPysparkMemoryMiB(app)
	if err != nil {
		return "", err
	}

	offHeapMiB, err := sparkOffHeapMemoryMiB(app)
	if err != nil {
		return "", err
	}

	total := cfg.totalMiB()
	total = addMiB(total, pysparkMiB)
	total = addMiB(total, offHeapMiB)
	return formatMi(total), nil
}

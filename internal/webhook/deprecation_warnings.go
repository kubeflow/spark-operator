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

package webhook

import (
	"fmt"

	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
)

// deprecatedSpecWarnings reports spec fields that are accepted but have no effect.
func deprecatedSpecWarnings(spec *v1beta2.SparkApplicationSpec, path *field.Path) admission.Warnings {
	var warnings admission.Warnings
	if spec.FailureRetries != nil {
		warnings = append(warnings, fmt.Sprintf(
			"%s is deprecated and has no effect: retries are controlled by %s",
			path.Child("failureRetries"), path.Child("restartPolicy")))
	}
	if spec.RetryInterval != nil {
		warnings = append(warnings, fmt.Sprintf(
			"%s is deprecated and has no effect: retry timing is controlled by %s",
			path.Child("retryInterval"), path.Child("restartPolicy")))
	}
	return warnings
}

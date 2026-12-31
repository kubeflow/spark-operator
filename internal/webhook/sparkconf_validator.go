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
	"fmt"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/kubeflow/spark-operator/v2/pkg/common"
)

const (
	minSparkUIPort = 1024
	maxSparkUIPort = 65535
)

type SparkConfKeyDeniedError struct {
	Key     string
	Message string
}

func (e *SparkConfKeyDeniedError) Error() string {
	return fmt.Sprintf("sparkConf key %q is not allowed: %s", e.Key, e.Message)
}

var deniedSparkConfKeys = map[string]string{
	common.SparkKubernetesAuthenticateDriverServiceAccountName:   "configure the service account via the CRD spec or pod template instead",
	common.SparkKubernetesAuthenticateExecutorServiceAccountName: "configure the service account via the CRD spec or pod template instead",
	common.SparkKubernetesAuthenticateOAuthTokenFile:             "authentication credentials are managed by the operator",
	common.SparkKubernetesAuthenticateOAuthToken:                 "authentication credentials are managed by the operator",
	common.SparkKubernetesAuthenticateDriverOAuthTokenFile:       "authentication credentials are managed by the operator",
	common.SparkKubernetesAuthenticateDriverOAuthToken:           "authentication credentials are managed by the operator",
	common.SparkKubernetesAuthenticateExecutorOAuthTokenFile:     "authentication credentials are managed by the operator",
	common.SparkKubernetesAuthenticateExecutorOAuthToken:         "authentication credentials are managed by the operator",
	common.SparkMaster:                           "this value is managed by the operator",
	common.SparkKubernetesDriverMaster:           "this value is managed by the operator",
	common.SparkKubernetesContainerImage:         "use the image field on the CRD instead",
	common.SparkKubernetesDriverContainerImage:   "use the image field on the CRD instead",
	common.SparkKubernetesExecutorContainerImage: "use the image field on the CRD instead",
}

func validateSparkConf(sparkConf map[string]string, namespace string) error {
	for key, value := range sparkConf {
		if msg, denied := deniedSparkConfKeys[key]; denied {
			return &SparkConfKeyDeniedError{Key: key, Message: msg}
		}
		if key == common.SparkKubernetesNamespace && value != namespace {
			return &SparkConfKeyDeniedError{
				Key:     key,
				Message: fmt.Sprintf("must equal the application namespace %q, got %q", namespace, value),
			}
		}
	}
	return nil
}

// validateSparkUIPort checks spark.ui.port because the controller uses it as the web UI Service
// target port, and as the Service port when sparkUIOptions is unset.
func validateSparkUIPort(path *field.Path, sparkConf map[string]string) field.ErrorList {
	value, ok := sparkConf[common.SparkUIPortKey]
	if !ok {
		return nil
	}
	path = path.Key(common.SparkUIPortKey)
	// Spark trims surrounding whitespace from integer configuration values.
	port, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil {
		return field.ErrorList{field.Invalid(path, value, "must be an integer")}
	}
	// Spark only binds the web UI to 1024-65535, or to a random port for 0, which the Service cannot target.
	if port < minSparkUIPort || port > maxSparkUIPort {
		return field.ErrorList{field.Invalid(path, value, fmt.Sprintf("must be between %d and %d, inclusive", minSparkUIPort, maxSparkUIPort))}
	}
	return nil
}

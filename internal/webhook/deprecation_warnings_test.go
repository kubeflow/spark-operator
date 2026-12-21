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

package webhook

import (
	"context"
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
)

func TestSparkApplicationValidatorValidateCreate_DeprecatedRetryFieldsWarn(t *testing.T) {
	validator := newTestValidator(t, false)

	app := newSparkApplication()
	app.Spec.FailureRetries = ptr.To[int32](3)
	app.Spec.RetryInterval = ptr.To[int64](30)

	warnings, err := validator.ValidateCreate(context.Background(), app)
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}

	joined := strings.Join(warnings, " | ")
	if !strings.Contains(joined, "spec.failureRetries") {
		t.Fatalf("expected a warning naming spec.failureRetries, got %v", warnings)
	}
	if !strings.Contains(joined, "spec.retryInterval") {
		t.Fatalf("expected a warning naming spec.retryInterval, got %v", warnings)
	}
}

func TestSparkApplicationValidatorValidateUpdate_DeprecatedRetryFieldsWarn(t *testing.T) {
	validator := newTestValidator(t, false)

	oldApp := newSparkApplication()
	newApp := newSparkApplication()
	newApp.Spec.FailureRetries = ptr.To[int32](5)

	warnings, err := validator.ValidateUpdate(context.Background(), oldApp, newApp)
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if !strings.Contains(strings.Join(warnings, " | "), "spec.failureRetries") {
		t.Fatalf("expected a warning naming spec.failureRetries, got %v", warnings)
	}
}

func TestSparkApplicationValidatorValidateCreate_NoWarningsWithoutDeprecatedFields(t *testing.T) {
	validator := newTestValidator(t, false)

	warnings, err := validator.ValidateCreate(context.Background(), newSparkApplication())
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("expected no warnings, got %v", warnings)
	}
}

func TestScheduledSparkApplicationValidatorValidateCreate_DeprecatedRetryFieldsWarn(t *testing.T) {
	validator := NewScheduledSparkApplicationValidator()

	app := &v1beta2.ScheduledSparkApplication{}
	app.Name = "scheduled"
	app.Spec.Schedule = "@daily"
	app.Spec.Template.FailureRetries = ptr.To[int32](2)

	warnings, err := validator.ValidateCreate(context.Background(), app)
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if !strings.Contains(strings.Join(warnings, " | "), "spec.template.failureRetries") {
		t.Fatalf("expected a warning naming spec.template.failureRetries, got %v", warnings)
	}
}

func TestSparkApplicationValidatorValidateUpdate_MetadataOnlyKeepsWarnings(t *testing.T) {
	validator := newTestValidator(t, false)

	oldApp := newSparkApplication()
	oldApp.Spec.FailureRetries = ptr.To[int32](3)
	newApp := oldApp.DeepCopy()
	newApp.Labels = map[string]string{"team": "search"}

	warnings, err := validator.ValidateUpdate(context.Background(), oldApp, newApp)
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if !strings.Contains(strings.Join(warnings, " | "), "spec.failureRetries") {
		t.Fatalf("expected a warning naming spec.failureRetries on a metadata-only update, got %v", warnings)
	}
}

func TestScheduledSparkApplicationValidatorValidateUpdate_MetadataOnlyKeepsWarnings(t *testing.T) {
	validator := NewScheduledSparkApplicationValidator()

	oldApp := &v1beta2.ScheduledSparkApplication{}
	oldApp.Name = "scheduled"
	oldApp.Spec.Schedule = "@daily"
	oldApp.Spec.Template.FailureRetries = ptr.To[int32](2)
	newApp := oldApp.DeepCopy()
	newApp.Labels = map[string]string{"team": "search"}

	warnings, err := validator.ValidateUpdate(context.Background(), oldApp, newApp)
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if !strings.Contains(strings.Join(warnings, " | "), "spec.template.failureRetries") {
		t.Fatalf("expected a warning naming spec.template.failureRetries on a metadata-only update, got %v", warnings)
	}
}

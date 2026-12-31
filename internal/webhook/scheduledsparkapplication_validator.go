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
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
)

// NOTE: The 'path' attribute must follow a specific pattern and should not be modified directly here.
// Modifying the path for an invalid path can cause API server errors; failing to locate the webhook.
// +kubebuilder:webhook:admissionReviewVersions=v1,failurePolicy=fail,groups=sparkoperator.k8s.io,matchPolicy=Exact,mutating=false,name=validate-scheduledsparkapplication.sparkoperator.k8s.io,path=/validate-sparkoperator-k8s-io-v1beta2-scheduledsparkapplication,reinvocationPolicy=Never,resources=scheduledsparkapplications,sideEffects=None,verbs=create;update,versions=v1beta2,webhookVersions=v1

type ScheduledSparkApplicationValidator struct {
	enableURLSchemeValidation bool
	urlValidationPolicy
}

// NewScheduledSparkApplicationValidator creates a new ScheduledSparkApplicationValidator instance.
// enableURLSchemeValidation turns on fetch-field URL validation (default off / opt-in).
// The remaining arguments define allowed schemes and scheme-qualified exact, wildcard, or
// all-host URL policies for the scheduled application's template.
func NewScheduledSparkApplicationValidator(enableURLSchemeValidation bool, allowedURLSchemes, allowAllURLHostsSchemes, allowedURLHosts, allowedWildcardURLHosts []string) *ScheduledSparkApplicationValidator {
	return &ScheduledSparkApplicationValidator{
		enableURLSchemeValidation: enableURLSchemeValidation,
		urlValidationPolicy:       newURLValidationPolicy(allowedURLSchemes, allowAllURLHostsSchemes, allowedURLHosts, allowedWildcardURLHosts),
	}
}

var _ admission.Validator[*v1beta2.ScheduledSparkApplication] = &ScheduledSparkApplicationValidator{}

// ValidateCreate implements admission.Validator.
func (v *ScheduledSparkApplicationValidator) ValidateCreate(ctx context.Context, app *v1beta2.ScheduledSparkApplication) (warnings admission.Warnings, err error) {
	if app == nil {
		return nil, nil
	}

	logger := log.FromContext(ctx)
	logger.Info("Validating ScheduledSparkApplication create")
	// Validate metadata.name early to prevent downstream Service creation failures
	if err := v.validateName(app.Name); err != nil {
		return nil, err
	}
	if err := validateDeployMode(&app.Spec.Template, field.NewPath("spec", "template")); err != nil {
		return nil, err
	}
	if err := v.validate(app); err != nil {
		return nil, err
	}
	return nil, nil
}

// ValidateUpdate implements admission.Validator.
func (v *ScheduledSparkApplicationValidator) ValidateUpdate(ctx context.Context, oldApp *v1beta2.ScheduledSparkApplication, newApp *v1beta2.ScheduledSparkApplication) (warnings admission.Warnings, err error) {
	if oldApp == nil || newApp == nil {
		return nil, nil
	}

	logger := log.FromContext(ctx)
	logger.Info("Validating ScheduledSparkApplication update")
	// Name is immutable in Kubernetes, but validate anyway for safety in case of admission reconcilers
	if err := v.validateName(newApp.Name); err != nil {
		return nil, err
	}

	// Skip validating when spec does not change.
	if equality.Semantic.DeepEqual(oldApp.Spec, newApp.Spec) {
		return nil, nil
	}

	if err := validateDeployMode(&newApp.Spec.Template, field.NewPath("spec", "template")); err != nil {
		return nil, err
	}

	if err := v.validate(newApp); err != nil {
		return nil, err
	}
	return nil, nil
}

// ValidateDelete implements admission.Validator.
func (v *ScheduledSparkApplicationValidator) ValidateDelete(ctx context.Context, app *v1beta2.ScheduledSparkApplication) (warnings admission.Warnings, err error) {
	if app == nil {
		return nil, nil
	}

	logger := log.FromContext(ctx)
	logger.Info("Validating ScheduledSparkApplication delete")
	return nil, nil
}

func (v *ScheduledSparkApplicationValidator) validate(app *v1beta2.ScheduledSparkApplication) error {
	if err := validateSparkConf(app.Spec.Template.SparkConf, app.Namespace); err != nil {
		return err
	}
	if err := validateConfigMaps(&app.Spec.Template, field.NewPath("spec", "template")); err != nil {
		return err
	}
	if err := validateGPU(&app.Spec.Template, field.NewPath("spec", "template")); err != nil {
		return err
	}
	if !v.enableURLSchemeValidation {
		return nil
	}

	return (&SparkApplicationValidator{urlValidationPolicy: v.urlValidationPolicy}).validateURLSchemes(&app.Spec.Template, "spec.template.")
}

// validateName ensures the ScheduledSparkApplication metadata.name, when combined with suffixes,
// results in a valid DNS-1035 label for Kubernetes Service names. This prevents failures later
// when creating SparkApplication resources that require DNS-1035 compliant names.
func (v *ScheduledSparkApplicationValidator) validateName(name string) error {
	if errs := validation.IsDNS1035Label(name); len(errs) > 0 {
		return fmt.Errorf("invalid ScheduledSparkApplication name %q: %s", name, strings.Join(errs, ", "))
	}
	return nil
}

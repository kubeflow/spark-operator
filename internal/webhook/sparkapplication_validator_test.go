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
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
)

func TestSparkApplicationValidatorValidateCreate_NodeSelectorConflict(t *testing.T) {
	validator := newTestValidator(t, false)

	app := newSparkApplication()
	app.Spec.NodeSelector = map[string]string{"role": "shared"}
	app.Spec.Driver.NodeSelector = map[string]string{"role": "driver"}

	if _, err := validator.ValidateCreate(context.Background(), app); err == nil || !strings.Contains(err.Error(), "node selector cannot be defined") {
		t.Fatalf("expected node selector validation error, got %v", err)
	}
}

func TestSparkApplicationValidatorValidateCreate_Success(t *testing.T) {
	validator := newTestValidator(t, false)

	if _, err := validator.ValidateCreate(context.Background(), newSparkApplication()); err != nil {
		t.Fatalf("expected success, got %v", err)
	}
}

func TestSparkApplicationValidatorValidateCreate_DriverIngressDuplicatePort(t *testing.T) {
	validator := newTestValidator(t, false)

	app := newSparkApplication()
	app.Spec.DriverIngressOptions = []v1beta2.DriverIngressConfiguration{
		{
			ServicePort:      ptr.To[int32](4040),
			IngressURLFormat: "http://spark-a",
		},
		{
			ServicePort:      ptr.To[int32](4040),
			IngressURLFormat: "http://spark-b",
		},
	}

	if _, err := validator.ValidateCreate(context.Background(), app); err == nil || !strings.Contains(err.Error(), "duplicate ServicePort") {
		t.Fatalf("expected duplicate service port error, got %v", err)
	}
}

func TestSparkApplicationValidatorValidateCreate_PodTemplateRequiresSpark3(t *testing.T) {
	validator := newTestValidator(t, false)

	app := newSparkApplication()
	app.Spec.SparkVersion = "2.4.0"
	app.Spec.Driver.Template = &corev1.PodTemplateSpec{}

	if _, err := validator.ValidateCreate(context.Background(), app); err == nil || !strings.Contains(err.Error(), "requires Spark version 3.0.0 or higher") {
		t.Fatalf("expected spark version validation error, got %v", err)
	}
}

func TestSparkApplicationValidatorValidateCreate_ResourceQuotaSatisfied(t *testing.T) {
	quota := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ample",
			Namespace: "default",
		},
		Spec: corev1.ResourceQuotaSpec{
			Hard: corev1.ResourceList{
				corev1.ResourceCPU:         resource.MustParse("20"),
				corev1.ResourceRequestsCPU: resource.MustParse("20"),
				corev1.ResourceLimitsCPU:   resource.MustParse("20"),
			},
		},
		Status: corev1.ResourceQuotaStatus{
			Hard: corev1.ResourceList{
				corev1.ResourceCPU:         resource.MustParse("20"),
				corev1.ResourceRequestsCPU: resource.MustParse("20"),
				corev1.ResourceLimitsCPU:   resource.MustParse("20"),
			},
			Used: corev1.ResourceList{
				corev1.ResourceCPU:         resource.MustParse("0"),
				corev1.ResourceRequestsCPU: resource.MustParse("0"),
				corev1.ResourceLimitsCPU:   resource.MustParse("0"),
			},
		},
	}

	validator := newTestValidator(t, true, quota)

	if _, err := validator.ValidateCreate(context.Background(), newSparkApplication()); err != nil {
		t.Fatalf("expected quota satisfied, got %v", err)
	}
}

func TestSparkApplicationValidatorValidateCreate_ResourceQuotaMemoryWithoutUnit(t *testing.T) {
	validator := newTestValidator(t, true)

	app := newSparkApplication()
	app.Spec.Driver.MemoryOverhead = ptr.To("384")
	app.Spec.Executor.Memory = ptr.To("2048")

	if _, err := validator.ValidateCreate(context.Background(), app); err != nil {
		t.Fatalf("expected memory values without a unit to be accepted, got %v", err)
	}

	// A value without a unit is MiB, so it must be counted the same as the explicit "m" form.
	withUnits := newSparkApplication()
	withUnits.Spec.Driver.MemoryOverhead = ptr.To("384m")
	withUnits.Spec.Executor.Memory = ptr.To("2048m")

	got, err := getResourceList(app)
	if err != nil {
		t.Fatalf("failed to calculate resource list: %v", err)
	}
	want, err := getResourceList(withUnits)
	if err != nil {
		t.Fatalf("failed to calculate resource list: %v", err)
	}
	for _, name := range []corev1.ResourceName{corev1.ResourceMemory, corev1.ResourceRequestsMemory} {
		g, w := got[name], want[name]
		if g.Cmp(w) != 0 {
			t.Errorf("%s: expected %s, got %s", name, w.String(), g.String())
		}
	}
}

func TestSparkApplicationValidatorValidateUpdate_SameSpecSkipsValidation(t *testing.T) {
	validator := newTestValidator(t, true)

	base := newSparkApplication()
	base.Spec.NodeSelector = map[string]string{"role": "shared"}
	base.Spec.Driver.NodeSelector = map[string]string{"role": "driver"}

	oldApp := base.DeepCopy()
	newApp := base.DeepCopy()

	if _, err := validator.ValidateUpdate(context.Background(), oldApp, newApp); err != nil {
		t.Fatalf("expected no error when spec unchanged, got %v", err)
	}
}

func TestSparkApplicationValidatorValidateUpdate_SpecChangedTriggersValidation(t *testing.T) {
	validator := newTestValidator(t, false)

	oldApp := newSparkApplication()
	newApp := oldApp.DeepCopy()
	newApp.Spec.NodeSelector = map[string]string{"role": "shared"}
	newApp.Spec.Driver.NodeSelector = map[string]string{"role": "driver"}

	if _, err := validator.ValidateUpdate(context.Background(), oldApp, newApp); err == nil || !strings.Contains(err.Error(), "node selector cannot be defined") {
		t.Fatalf("expected node selector validation error, got %v", err)
	}
}

func TestSparkApplicationValidatorValidateUpdate_SuccessWithSpecChange(t *testing.T) {
	quota := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ample",
			Namespace: "default",
		},
		Spec: corev1.ResourceQuotaSpec{
			Hard: corev1.ResourceList{
				corev1.ResourceCPU:         resource.MustParse("20"),
				corev1.ResourceRequestsCPU: resource.MustParse("20"),
				corev1.ResourceLimitsCPU:   resource.MustParse("20"),
			},
		},
		Status: corev1.ResourceQuotaStatus{
			Hard: corev1.ResourceList{
				corev1.ResourceCPU:         resource.MustParse("20"),
				corev1.ResourceRequestsCPU: resource.MustParse("20"),
				corev1.ResourceLimitsCPU:   resource.MustParse("20"),
			},
			Used: corev1.ResourceList{
				corev1.ResourceCPU:         resource.MustParse("1"),
				corev1.ResourceRequestsCPU: resource.MustParse("1"),
				corev1.ResourceLimitsCPU:   resource.MustParse("1"),
			},
		},
	}

	validator := newTestValidator(t, true, quota)

	oldApp := newSparkApplication()
	newApp := oldApp.DeepCopy()
	newApp.Spec.Arguments = []string{"--foo"}

	if _, err := validator.ValidateUpdate(context.Background(), oldApp, newApp); err != nil {
		t.Fatalf("expected successful update validation, got %v", err)
	}
}

func TestSparkApplicationValidatorValidateCreate_ResourceQuotaExceeded(t *testing.T) {
	quota := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "strict",
			Namespace: "default",
		},
		Spec: corev1.ResourceQuotaSpec{
			Hard: corev1.ResourceList{
				corev1.ResourceLimitsCPU: resource.MustParse("1"),
			},
		},
		Status: corev1.ResourceQuotaStatus{
			Hard: corev1.ResourceList{
				corev1.ResourceLimitsCPU: resource.MustParse("1"),
			},
			Used: corev1.ResourceList{
				corev1.ResourceLimitsCPU: resource.MustParse("0"),
			},
		},
	}

	validator := newTestValidator(t, true, quota)

	if _, err := validator.ValidateCreate(context.Background(), newSparkApplication()); err == nil || !strings.Contains(err.Error(), "failed to validate resource quota") {
		t.Fatalf("expected resource quota validation error, got %v", err)
	}
}

func TestSparkApplicationValidatorValidateDelete_Success(t *testing.T) {
	validator := newTestValidator(t, false)

	if _, err := validator.ValidateDelete(context.Background(), newSparkApplication()); err != nil {
		t.Fatalf("expected successful delete validation, got %v", err)
	}
}

func newTestValidator(t *testing.T, enforceQuota bool, objs ...client.Object) *SparkApplicationValidator {
	t.Helper()

	scheme := newTestScheme(t)

	builder := fake.NewClientBuilder().WithScheme(scheme)
	if len(objs) > 0 {
		builder = builder.WithObjects(objs...)
	}

	return NewSparkApplicationValidator(builder.Build(), enforceQuota)
}

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add corev1 to scheme: %v", err)
	}
	if err := v1beta2.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add v1beta2 to scheme: %v", err)
	}
	return scheme
}

func TestSparkApplicationValidatorValidateName(t *testing.T) {
	validator := newTestValidator(t, false)

	tests := []struct {
		name      string
		appName   string
		wantError bool
	}{
		// Valid names
		{"valid simple name", "test-app", false},
		{"valid name with numbers", "test-app-123", false},
		{"valid single letter", "a", false},
		{"valid name ending with number", "my-app-1", false},
		{"valid name with multiple hyphens", "my-test-app-123", false},
		{"valid 63 char name", strings.Repeat("a", 63), false},
		{"valid name with hyphens in middle", "a-b-c-d-e", false},

		// Invalid names
		{"name starting with number", "123test-app", true},
		{"name with uppercase", "Test-App", true},
		{"name with uppercase at start", "TestApp", true},
		{"name with uppercase in middle", "test-App", true},
		{"name starting with hyphen", "-test-app", true},
		{"name ending with hyphen", "test-app-", true},
		{"name with consecutive hyphens", "test--app", false}, // Kubernetes validation allows consecutive hyphens
		{"empty name", "", true},
		{"name too long", strings.Repeat("a", 64), true},
		{"name with special characters", "test@app", true},
		{"name with underscore", "test_app", true},
		{"name with spaces", "test app", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := newSparkApplication()
			app.Name = tt.appName

			_, err := validator.ValidateCreate(context.Background(), app)
			hasError := err != nil

			if hasError != tt.wantError {
				t.Errorf("validateName(%q) = error %v, wantError %v, got error: %v", tt.appName, hasError, tt.wantError, err)
			}

			if hasError && err.Error() == "" {
				t.Errorf("validateName(%q) should return a non-empty error message, got: %v", tt.appName, err)
			}
		})
	}
}

func newSparkApplication() *v1beta2.SparkApplication {
	mainFile := "local:///app.py"
	return &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: v1beta2.SparkApplicationSpec{
			Type:                v1beta2.SparkApplicationTypeScala,
			SparkVersion:        "3.5.0",
			Mode:                v1beta2.DeployModeCluster,
			MainApplicationFile: &mainFile,
			Driver: v1beta2.DriverSpec{
				SparkPodSpec: v1beta2.SparkPodSpec{
					Cores:  ptr.To[int32](1),
					Memory: ptr.To("1g"),
				},
			},
			Executor: v1beta2.ExecutorSpec{
				SparkPodSpec: v1beta2.SparkPodSpec{
					Cores:  ptr.To[int32](1),
					Memory: ptr.To("1g"),
				},
				Instances: ptr.To[int32](1),
			},
		},
	}
}

var sparkConfSecurityVectors = []struct {
	name      string
	sparkConf map[string]string
}{
	{
		name:      "driver service account override",
		sparkConf: map[string]string{common.SparkKubernetesAuthenticateDriverServiceAccountName: "cluster-admin"},
	},
	{
		name:      "executor service account override",
		sparkConf: map[string]string{common.SparkKubernetesAuthenticateExecutorServiceAccountName: "cluster-admin"},
	},
	{
		name:      "submission OAuth token file path",
		sparkConf: map[string]string{common.SparkKubernetesAuthenticateOAuthTokenFile: "/var/run/secrets/attacker/token"},
	},
	{
		name:      "submission OAuth token injection",
		sparkConf: map[string]string{common.SparkKubernetesAuthenticateOAuthToken: "stolen-token"},
	},
	{
		name:      "driver OAuth token file path",
		sparkConf: map[string]string{common.SparkKubernetesAuthenticateDriverOAuthTokenFile: "/var/run/secrets/attacker/token"},
	},
	{
		name:      "driver OAuth token injection",
		sparkConf: map[string]string{common.SparkKubernetesAuthenticateDriverOAuthToken: "stolen-token"},
	},
	{
		name:      "executor OAuth token file path",
		sparkConf: map[string]string{common.SparkKubernetesAuthenticateExecutorOAuthTokenFile: "/var/run/secrets/attacker/token"},
	},
	{
		name:      "executor OAuth token injection",
		sparkConf: map[string]string{common.SparkKubernetesAuthenticateExecutorOAuthToken: "stolen-token"},
	},
	{
		name:      "namespace override",
		sparkConf: map[string]string{common.SparkKubernetesNamespace: "kube-system"},
	},
	{
		name:      "spark.master redirect",
		sparkConf: map[string]string{common.SparkMaster: "k8s://https://attacker-cluster:443"},
	},
	{
		name:      "spark.kubernetes.driver.master redirect",
		sparkConf: map[string]string{common.SparkKubernetesDriverMaster: "k8s://https://attacker-cluster:443"},
	},
	{
		name:      "container image override",
		sparkConf: map[string]string{common.SparkKubernetesContainerImage: "attacker/malicious-image:latest"},
	},
	{
		name:      "driver container image override",
		sparkConf: map[string]string{common.SparkKubernetesDriverContainerImage: "attacker/malicious-image:latest"},
	},
	{
		name:      "executor container image override",
		sparkConf: map[string]string{common.SparkKubernetesExecutorContainerImage: "attacker/malicious-image:latest"},
	},
}

func TestSparkApplicationValidatorSparkConf_SecurityVectorsRejected(t *testing.T) {
	validator := newTestValidator(t, false)

	for _, tt := range sparkConfSecurityVectors {
		t.Run(tt.name, func(t *testing.T) {
			app := newSparkApplication()
			app.Spec.SparkConf = tt.sparkConf

			if _, err := validator.ValidateCreate(context.Background(), app); err == nil {
				t.Fatalf("expected sparkConf to be rejected, but it was allowed")
			}
		})
	}
}

func TestSparkApplicationValidatorSparkConf_UpdateRejected(t *testing.T) {
	validator := newTestValidator(t, false)

	oldApp := newSparkApplication()
	newApp := newSparkApplication()
	newApp.Spec.SparkConf = map[string]string{common.SparkMaster: "k8s://https://attacker-cluster:443"}

	if _, err := validator.ValidateUpdate(context.Background(), oldApp, newApp); err == nil {
		t.Fatalf("expected sparkConf to be rejected on update, but it was allowed")
	}
}

func TestSparkApplicationValidatorSparkConf_TypedError(t *testing.T) {
	validator := newTestValidator(t, false)

	app := newSparkApplication()
	app.Spec.SparkConf = map[string]string{common.SparkMaster: "k8s://https://attacker-cluster:443"}

	_, err := validator.ValidateCreate(context.Background(), app)
	if err == nil {
		t.Fatalf("expected error, got nil")
	}

	var denied *SparkConfKeyDeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("expected SparkConfKeyDeniedError, got %T", err)
	}
	if denied.Key != common.SparkMaster {
		t.Fatalf("expected key %q, got %q", common.SparkMaster, denied.Key)
	}
}

func TestSparkApplicationValidatorSparkConf_BenignKeysPass(t *testing.T) {
	validator := newTestValidator(t, false)

	tests := []struct {
		name      string
		sparkConf map[string]string
	}{
		{name: "executor memory tuning", sparkConf: map[string]string{"spark.executor.memory": "4g"}},
		{name: "shuffle partitions tuning", sparkConf: map[string]string{"spark.sql.shuffle.partitions": "200"}},
		{name: "namespace matching app namespace", sparkConf: map[string]string{common.SparkKubernetesNamespace: "default"}},
		{name: "arbitrary user-defined key", sparkConf: map[string]string{"spark.myapp.customSetting": "42"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := newSparkApplication()
			app.Spec.SparkConf = tt.sparkConf

			if _, err := validator.ValidateCreate(context.Background(), app); err != nil {
				t.Fatalf("expected benign sparkConf to be allowed, got error: %v", err)
			}
		})
	}
}

func TestSparkApplicationValidatorValidateCreate_ConfigMapNames(t *testing.T) {
	validator := newTestValidator(t, false)

	tests := []struct {
		name       string
		mutate     func(app *v1beta2.SparkApplication)
		wantErrors []string
	}{
		{
			name:   "valid driver ConfigMap name",
			mutate: func(app *v1beta2.SparkApplication) { app.Spec.Driver.ConfigMaps = configMapRefs("spark.conf") },
		},
		{
			// Volume names are DNS labels, but ConfigMap names are DNS subdomains,
			// so the longest legal name must keep passing.
			name: "driver ConfigMap name at the length limit",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Driver.ConfigMaps = configMapRefs(strings.Repeat("a", 253))
			},
		},
		{
			name:       "driver ConfigMap name with uppercase and underscore",
			mutate:     func(app *v1beta2.SparkApplication) { app.Spec.Driver.ConfigMaps = configMapRefs("MY_CONFIG") },
			wantErrors: []string{`spec.driver.configMaps[0].name has invalid ConfigMap name "MY_CONFIG"`},
		},
		{
			name: "invalid name after a valid one",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Driver.ConfigMaps = configMapRefs("spark-conf", "MY_CONFIG")
			},
			wantErrors: []string{`spec.driver.configMaps[1].name has invalid ConfigMap name "MY_CONFIG"`},
		},
		{
			name:       "empty executor ConfigMap name",
			mutate:     func(app *v1beta2.SparkApplication) { app.Spec.Executor.ConfigMaps = configMapRefs("") },
			wantErrors: []string{`spec.executor.configMaps[0].name has invalid ConfigMap name ""`},
		},
		{
			name:       "Spark ConfigMap name with a space",
			mutate:     func(app *v1beta2.SparkApplication) { app.Spec.SparkConfigMap = ptr.To("spark conf") },
			wantErrors: []string{`spec.sparkConfigMap has invalid ConfigMap name "spark conf"`},
		},
		{
			name:       "Hadoop ConfigMap name that is too long",
			mutate:     func(app *v1beta2.SparkApplication) { app.Spec.HadoopConfigMap = ptr.To(strings.Repeat("a", 254)) },
			wantErrors: []string{fmt.Sprintf("spec.hadoopConfigMap has invalid ConfigMap name %q", strings.Repeat("a", 254))},
		},
		{
			name: "same ConfigMap mounted twice at different paths",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Driver.ConfigMaps = configMapRefs("spark-conf", "spark-conf")
			},
		},
		{
			name: "duplicate driver ConfigMap mount paths",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Driver.ConfigMaps = []v1beta2.NamePath{
					{Name: "spark-conf", Path: "/etc/spark/conf"},
					{Name: "other-conf", Path: "/etc/spark/conf"},
				}
			},
			wantErrors: []string{`spec.driver.configMaps[1].path has duplicate mount path "/etc/spark/conf"`},
		},
		{
			name: "same ConfigMap in both driver and executor",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Driver.ConfigMaps = configMapRefs("spark-conf")
				app.Spec.Executor.ConfigMaps = configMapRefs("spark-conf")
			},
		},
		{
			name: "empty driver ConfigMap mount path",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Driver.ConfigMaps = []v1beta2.NamePath{{Name: "spark-conf", Path: ""}}
			},
			wantErrors: []string{`spec.driver.configMaps[0].path must not be empty`},
		},
		{
			name: "driver ConfigMap mount path collides with sparkConfigMap",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.SparkConfigMap = ptr.To("spark-conf")
				app.Spec.Driver.ConfigMaps = []v1beta2.NamePath{{Name: "other-conf", Path: "/etc/spark/conf"}}
			},
			wantErrors: []string{`spec.driver.configMaps[0].path has mount path "/etc/spark/conf" reserved for sparkConfigMap`},
		},
		{
			name: "executor ConfigMap mount path collides with hadoopConfigMap",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.HadoopConfigMap = ptr.To("hadoop-conf")
				app.Spec.Executor.ConfigMaps = []v1beta2.NamePath{{Name: "other-conf", Path: "/etc/hadoop/conf"}}
			},
			wantErrors: []string{`spec.executor.configMaps[0].path has mount path "/etc/hadoop/conf" reserved for hadoopConfigMap`},
		},
		{
			name: "driver ConfigMap mount path collides with Prometheus ConfigMap",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Monitoring = &v1beta2.MonitoringSpec{
					ExposeDriverMetrics: true,
					Prometheus:          &v1beta2.PrometheusSpec{JmxExporterJar: "/prometheus/jmx_prometheus_javaagent.jar"},
				}
				app.Spec.Driver.ConfigMaps = []v1beta2.NamePath{{Name: "other-conf", Path: "/etc/metrics/conf"}}
			},
			wantErrors: []string{`spec.driver.configMaps[0].path has mount path "/etc/metrics/conf" reserved for monitoring.prometheus`},
		},
		{
			name: "executor ConfigMap mount path matching Prometheus path is fine when executor metrics are not exposed",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Monitoring = &v1beta2.MonitoringSpec{
					ExposeDriverMetrics: true,
					Prometheus:          &v1beta2.PrometheusSpec{JmxExporterJar: "/prometheus/jmx_prometheus_javaagent.jar"},
				}
				app.Spec.Executor.ConfigMaps = []v1beta2.NamePath{{Name: "other-conf", Path: "/etc/metrics/conf"}}
			},
		},
		{
			name: "every invalid name is reported",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.SparkConfigMap = ptr.To("BAD_SPARK")
				app.Spec.Driver.ConfigMaps = configMapRefs("BAD_DRIVER")
				app.Spec.Executor.ConfigMaps = configMapRefs("BAD_EXECUTOR")
			},
			wantErrors: []string{
				`spec.sparkConfigMap has invalid ConfigMap name "BAD_SPARK"`,
				`spec.driver.configMaps[0].name has invalid ConfigMap name "BAD_DRIVER"`,
				`spec.executor.configMaps[0].name has invalid ConfigMap name "BAD_EXECUTOR"`,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := newSparkApplication()
			tt.mutate(app)

			_, err := validator.ValidateCreate(context.Background(), app)
			if hasError := err != nil; hasError != (len(tt.wantErrors) > 0) {
				t.Fatalf("ValidateCreate() error = %v, wantErrors %v", err, tt.wantErrors)
			}
			for _, want := range tt.wantErrors {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("expected error to report %s, got %v", want, err)
				}
			}
		})
	}
}

func TestSparkApplicationValidatorValidateUpdate_ConfigMapNames(t *testing.T) {
	validator := newTestValidator(t, false)

	t.Run("metadata-only update to an invalid application is allowed", func(t *testing.T) {
		oldApp := newSparkApplication()
		oldApp.Spec.Driver.ConfigMaps = configMapRefs("MY_CONFIG")
		newApp := oldApp.DeepCopy()
		newApp.Labels = map[string]string{"team": "data"}

		if _, err := validator.ValidateUpdate(context.Background(), oldApp, newApp); err != nil {
			t.Fatalf("expected an unchanged spec to skip validation, got %v", err)
		}
	})

	t.Run("spec update to an invalid application is rejected", func(t *testing.T) {
		oldApp := newSparkApplication()
		oldApp.Spec.Driver.ConfigMaps = configMapRefs("MY_CONFIG")
		newApp := oldApp.DeepCopy()
		newApp.Spec.Arguments = []string{"--foo"}

		_, err := validator.ValidateUpdate(context.Background(), oldApp, newApp)
		if err == nil || !strings.Contains(err.Error(), `spec.driver.configMaps[0].name has invalid ConfigMap name "MY_CONFIG"`) {
			t.Fatalf("expected an invalid ConfigMap name error, got %v", err)
		}
	})

	t.Run("spec update to a valid application is allowed", func(t *testing.T) {
		oldApp := newSparkApplication()
		oldApp.Spec.Driver.ConfigMaps = configMapRefs("spark-conf")
		newApp := oldApp.DeepCopy()
		newApp.Spec.Arguments = []string{"--foo"}

		if _, err := validator.ValidateUpdate(context.Background(), oldApp, newApp); err != nil {
			t.Fatalf("expected a valid spec update to be allowed, got %v", err)
		}
	})
}

func configMapRefs(names ...string) []v1beta2.NamePath {
	refs := make([]v1beta2.NamePath, 0, len(names))
	for i, name := range names {
		refs = append(refs, v1beta2.NamePath{Name: name, Path: fmt.Sprintf("/etc/spark/conf%d", i)})
	}
	return refs
}

func TestSparkApplicationValidatorValidateCreate_ServiceOptions(t *testing.T) {
	unknownType := corev1.ServiceType("Foo")
	externalName := corev1.ServiceTypeExternalName
	clusterIP := corev1.ServiceTypeClusterIP
	nodePort := corev1.ServiceTypeNodePort
	emptyType := corev1.ServiceType("")
	loadBalancer := corev1.ServiceTypeLoadBalancer
	sourceRanges := corev1.AnnotationLoadBalancerSourceRangesKey

	tests := []struct {
		name      string
		ui        *v1beta2.SparkUIConfiguration
		ingress   []v1beta2.DriverIngressConfiguration
		sparkConf map[string]string
		wantError string
	}{
		{
			name:      "valid spark.ui.port",
			sparkConf: map[string]string{common.SparkUIPortKey: "4041"},
		},
		{
			name:      "spark.ui.port zero",
			sparkConf: map[string]string{common.SparkUIPortKey: "0"},
			wantError: "spec.sparkConf[spark.ui.port]",
		},
		{
			name:      "spark.ui.port negative",
			sparkConf: map[string]string{common.SparkUIPortKey: "-1"},
			wantError: "spec.sparkConf[spark.ui.port]",
		},
		{
			name:      "spark.ui.port below 1024",
			sparkConf: map[string]string{common.SparkUIPortKey: "1023"},
			wantError: "spec.sparkConf[spark.ui.port]",
		},
		{
			name:      "spark.ui.port lowest accepted by Spark",
			sparkConf: map[string]string{common.SparkUIPortKey: "1024"},
		},
		{
			name:      "spark.ui.port highest",
			sparkConf: map[string]string{common.SparkUIPortKey: "65535"},
		},
		{
			name:      "spark.ui.port above 65535",
			sparkConf: map[string]string{common.SparkUIPortKey: "65536"},
			wantError: "spec.sparkConf[spark.ui.port]",
		},
		{
			name:      "spark.ui.port not an integer",
			sparkConf: map[string]string{common.SparkUIPortKey: "ui"},
			wantError: "spec.sparkConf[spark.ui.port]",
		},
		{
			name:      "spark.ui.port with surrounding whitespace",
			sparkConf: map[string]string{common.SparkUIPortKey: " 4041 "},
		},
		{
			name: "valid sparkUIOptions",
			ui: &v1beta2.SparkUIConfiguration{
				ServicePort:        ptr.To[int32](4041),
				ServicePortName:    ptr.To("spark-ui"),
				ServiceType:        &nodePort,
				ServiceLabels:      map[string]string{"team": "data-eng"},
				ServiceAnnotations: map[string]string{"example.com/owner": "data eng"},
			},
		},
		{
			name: "sparkUIOptions explicit ClusterIP serviceType and empty servicePortName",
			ui:   &v1beta2.SparkUIConfiguration{ServiceType: &clusterIP, ServicePortName: ptr.To("")},
		},
		{
			name:      "sparkUIOptions servicePort out of range",
			ui:        &v1beta2.SparkUIConfiguration{ServicePort: ptr.To[int32](70000)},
			wantError: "spec.sparkUIOptions.servicePort:",
		},
		{
			name:      "sparkUIOptions servicePortName with uppercase letters",
			ui:        &v1beta2.SparkUIConfiguration{ServicePortName: ptr.To("SparkUI")},
			wantError: "spec.sparkUIOptions.servicePortName",
		},
		{
			name:      "sparkUIOptions unknown serviceType",
			ui:        &v1beta2.SparkUIConfiguration{ServiceType: &unknownType},
			wantError: "spec.sparkUIOptions.serviceType",
		},
		{
			name:      "sparkUIOptions ExternalName serviceType",
			ui:        &v1beta2.SparkUIConfiguration{ServiceType: &externalName},
			wantError: "spec.sparkUIOptions.serviceType",
		},
		{
			name:      "sparkUIOptions invalid label value",
			ui:        &v1beta2.SparkUIConfiguration{ServiceLabels: map[string]string{"team": "data eng"}},
			wantError: "spec.sparkUIOptions.serviceLabels",
		},
		{
			name:      "sparkUIOptions invalid annotation key",
			ui:        &v1beta2.SparkUIConfiguration{ServiceAnnotations: map[string]string{"bad key": "value"}},
			wantError: "spec.sparkUIOptions.serviceAnnotations",
		},
		{
			name: "sparkUIOptions empty serviceType is treated as unset",
			ui:   &v1beta2.SparkUIConfiguration{ServiceType: &emptyType},
		},
		{
			name: "valid sparkUIOptions ingress fields",
			ui: &v1beta2.SparkUIConfiguration{
				IngressAnnotations: map[string]string{"nginx.ingress.kubernetes.io/rewrite-target": "/"},
				IngressTLS:         []networkingv1.IngressTLS{{Hosts: []string{"spark.example.com", "*.example.com"}, SecretName: "spark-tls"}},
			},
		},
		{
			name:      "sparkUIOptions invalid ingressAnnotations key",
			ui:        &v1beta2.SparkUIConfiguration{IngressAnnotations: map[string]string{"bad key": "value"}},
			wantError: "spec.sparkUIOptions.ingressAnnotations",
		},
		{
			name:      "sparkUIOptions invalid ingressTLS host",
			ui:        &v1beta2.SparkUIConfiguration{IngressTLS: []networkingv1.IngressTLS{{Hosts: []string{"Spark_UI.example.com"}}}},
			wantError: "spec.sparkUIOptions.ingressTLS[0].hosts[0]",
		},
		{
			name:      "sparkUIOptions invalid ingressTLS wildcard host",
			ui:        &v1beta2.SparkUIConfiguration{IngressTLS: []networkingv1.IngressTLS{{Hosts: []string{"spark.*.example.com"}}}},
			wantError: "spec.sparkUIOptions.ingressTLS[0].hosts[0]",
		},
		{
			name: "sparkUIOptions ingressTLS without a secretName",
			ui:   &v1beta2.SparkUIConfiguration{IngressTLS: []networkingv1.IngressTLS{{Hosts: []string{"spark.example.com"}}}},
		},
		{
			name:      "sparkUIOptions invalid ingressTLS secretName",
			ui:        &v1beta2.SparkUIConfiguration{IngressTLS: []networkingv1.IngressTLS{{SecretName: "Spark_TLS"}}},
			wantError: "spec.sparkUIOptions.ingressTLS[0].secretName",
		},
		{
			name: "sparkUIOptions source ranges annotation on a LoadBalancer Service",
			ui: &v1beta2.SparkUIConfiguration{
				ServiceType:        &loadBalancer,
				ServiceAnnotations: map[string]string{sourceRanges: "10.0.0.0/8, 192.168.0.0/16"},
			},
		},
		{
			name: "sparkUIOptions empty source ranges annotation on a LoadBalancer Service",
			ui: &v1beta2.SparkUIConfiguration{
				ServiceType:        &loadBalancer,
				ServiceAnnotations: map[string]string{sourceRanges: ""},
			},
		},
		{
			name: "sparkUIOptions source ranges annotation on an explicit ClusterIP Service",
			ui: &v1beta2.SparkUIConfiguration{
				ServiceType:        &clusterIP,
				ServiceAnnotations: map[string]string{sourceRanges: "10.0.0.0/8"},
			},
			wantError: "spec.sparkUIOptions.serviceAnnotations[service.beta.kubernetes.io/load-balancer-source-ranges]",
		},
		{
			name:      "sparkUIOptions source ranges annotation on the default ClusterIP Service",
			ui:        &v1beta2.SparkUIConfiguration{ServiceAnnotations: map[string]string{sourceRanges: "10.0.0.0/8"}},
			wantError: "spec.sparkUIOptions.serviceAnnotations[service.beta.kubernetes.io/load-balancer-source-ranges]",
		},
		{
			name: "sparkUIOptions source ranges annotation with an invalid CIDR",
			ui: &v1beta2.SparkUIConfiguration{
				ServiceType:        &loadBalancer,
				ServiceAnnotations: map[string]string{sourceRanges: "10.0.0.0/8,not-a-cidr"},
			},
			wantError: "spec.sparkUIOptions.serviceAnnotations[service.beta.kubernetes.io/load-balancer-source-ranges]",
		},
		{
			name: "valid driverIngressOptions",
			ingress: []v1beta2.DriverIngressConfiguration{{
				ServicePort:      ptr.To[int32](4040),
				ServicePortName:  ptr.To("driver-ui"),
				IngressURLFormat: "http://spark",
			}},
		},
		{
			name: "driverIngressOptions source ranges annotation on the default ClusterIP Service",
			ingress: []v1beta2.DriverIngressConfiguration{{
				ServicePort:        ptr.To[int32](4040),
				ServicePortName:    ptr.To("driver-ui"),
				IngressURLFormat:   "http://spark",
				ServiceAnnotations: map[string]string{sourceRanges: "10.0.0.0/8"},
			}},
			wantError: "spec.driverIngressOptions[0].serviceAnnotations[service.beta.kubernetes.io/load-balancer-source-ranges]",
		},
		{
			name: "driverIngressOptions invalid ingressTLS host",
			ingress: []v1beta2.DriverIngressConfiguration{{
				ServicePort:      ptr.To[int32](4040),
				ServicePortName:  ptr.To("driver-ui"),
				IngressURLFormat: "http://spark",
				IngressTLS:       []networkingv1.IngressTLS{{Hosts: []string{"-bad-.example.com"}}},
			}},
			wantError: "spec.driverIngressOptions[0].ingressTLS[0].hosts[0]",
		},
		{
			name: "driverIngressOptions invalid servicePortName",
			ingress: []v1beta2.DriverIngressConfiguration{{
				ServicePort:      ptr.To[int32](4040),
				ServicePortName:  ptr.To("Driver_UI"),
				IngressURLFormat: "http://spark",
			}},
			wantError: "spec.driverIngressOptions[0].servicePortName",
		},
		{
			name: "driverIngressOptions invalid label value",
			ingress: []v1beta2.DriverIngressConfiguration{{
				ServicePort:      ptr.To[int32](4040),
				ServicePortName:  ptr.To("driver-ui"),
				ServiceLabels:    map[string]string{"team": "data eng"},
				IngressURLFormat: "http://spark",
			}},
			wantError: "spec.driverIngressOptions[0].serviceLabels",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			validator := newTestValidator(t, false)
			app := newSparkApplication()
			app.Spec.SparkUIOptions = tt.ui
			app.Spec.DriverIngressOptions = tt.ingress
			app.Spec.SparkConf = tt.sparkConf

			_, err := validator.ValidateCreate(context.Background(), app)
			if tt.wantError == "" {
				if err != nil {
					t.Fatalf("expected success, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("expected error for %s, got %v", tt.wantError, err)
			}
		})
	}
}

func TestSparkApplicationValidatorValidateUpdate_ServiceOptions(t *testing.T) {
	validator := newTestValidator(t, false)

	t.Run("metadata-only update to an invalid application is allowed", func(t *testing.T) {
		oldApp := newSparkApplication()
		oldApp.Spec.SparkUIOptions = &v1beta2.SparkUIConfiguration{ServicePortName: ptr.To("SparkUI")}
		newApp := oldApp.DeepCopy()
		newApp.Labels = map[string]string{"team": "data"}

		if _, err := validator.ValidateUpdate(context.Background(), oldApp, newApp); err != nil {
			t.Fatalf("expected an unchanged spec to skip validation, got %v", err)
		}
	})

	t.Run("spec update to an invalid application is rejected", func(t *testing.T) {
		oldApp := newSparkApplication()
		newApp := oldApp.DeepCopy()
		newApp.Spec.SparkUIOptions = &v1beta2.SparkUIConfiguration{ServicePortName: ptr.To("SparkUI")}

		_, err := validator.ValidateUpdate(context.Background(), oldApp, newApp)
		if err == nil || !strings.Contains(err.Error(), "spec.sparkUIOptions.servicePortName") {
			t.Fatalf("expected an invalid servicePortName error, got %v", err)
		}
	})
}

func TestSparkApplicationValidatorValidateCreate_ClusterModeNoWarning(t *testing.T) {
	validator := newTestValidator(t, false)

	warnings, err := validator.ValidateCreate(context.Background(), newSparkApplication())
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("expected no warnings, got %v", warnings)
	}
}

func TestSparkApplicationValidatorValidateCreate_ClientModeRejected(t *testing.T) {
	validator := newTestValidator(t, false)

	for _, mode := range []v1beta2.DeployMode{v1beta2.DeployModeClient, v1beta2.DeployModeInClusterClient} {
		app := newSparkApplication()
		app.Spec.Mode = mode

		if _, err := validator.ValidateCreate(context.Background(), app); err == nil || !strings.Contains(err.Error(), "no longer supported") {
			t.Fatalf("mode %q: expected client mode to be rejected, got %v", mode, err)
		}
	}
}

func TestSparkApplicationValidatorValidateUpdate_ClientModeRejected(t *testing.T) {
	validator := newTestValidator(t, false)

	oldApp := newSparkApplication()
	newApp := newSparkApplication()
	newApp.Spec.Mode = v1beta2.DeployModeClient

	if _, err := validator.ValidateUpdate(context.Background(), oldApp, newApp); err == nil || !strings.Contains(err.Error(), "no longer supported") {
		t.Fatalf("expected client mode to be rejected, got %v", err)
	}
}

func TestSparkApplicationValidatorValidateCreate_GPU(t *testing.T) {
	tests := []struct {
		name      string
		mutate    func(app *v1beta2.SparkApplication)
		wantError string
	}{
		{
			name:   "no GPU",
			mutate: func(*v1beta2.SparkApplication) {},
		},
		{
			name: "valid driver and executor GPU",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Driver.GPU = &v1beta2.GPUSpec{Name: "nvidia.com/gpu", Quantity: 1}
				app.Spec.Executor.GPU = &v1beta2.GPUSpec{Name: "nvidia.com/gpu", Quantity: 2}
			},
		},
		{
			name: "driver GPU with empty name",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Driver.GPU = &v1beta2.GPUSpec{Quantity: 1}
			},
			wantError: "spec.driver.gpu.name must not be empty",
		},
		{
			name: "executor GPU with zero quantity",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Executor.GPU = &v1beta2.GPUSpec{Name: "nvidia.com/gpu", Quantity: 0}
			},
			wantError: "spec.executor.gpu.quantity must be positive, got 0",
		},
		{
			name: "executor GPU with negative quantity",
			mutate: func(app *v1beta2.SparkApplication) {
				app.Spec.Executor.GPU = &v1beta2.GPUSpec{Name: "nvidia.com/gpu", Quantity: -1}
			},
			wantError: "spec.executor.gpu.quantity must be positive, got -1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			validator := newTestValidator(t, false)
			app := newSparkApplication()
			tt.mutate(app)

			_, err := validator.ValidateCreate(context.Background(), app)
			if tt.wantError == "" {
				if err != nil {
					t.Fatalf("expected success, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("expected error containing %q, got %v", tt.wantError, err)
			}
		})
	}
}

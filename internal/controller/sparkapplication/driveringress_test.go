/*
Copyright 2024 spark-operator contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sparkapplication

import (
	"context"
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	extensionsv1beta1 "k8s.io/api/extensions/v1beta1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
	"github.com/kubeflow/spark-operator/v2/pkg/util"
)

func TestCreateDriverIngressService(t *testing.T) {
	type testcase struct {
		name             string
		app              *v1beta2.SparkApplication
		expectedServices []SparkService
		expectedSelector map[string]string
		expectError      bool
	}
	testFn := func(tc testcase, t *testing.T) {
		fakeClient := fake.NewFakeClient()
		reconciler := Reconciler{
			client: fakeClient,
		}
		t.Logf("test case: %s", tc.name)

		if len(tc.app.Spec.DriverIngressOptions) == 0 {
			t.Fatalf("Test case %s has no DriverIngressOptions", tc.name)
		}

		ingressOptions := tc.app.Spec.DriverIngressOptions[0]
		ingressConfig, err := reconciler.createDriverIngressServiceFromConfiguration(context.TODO(), tc.app, &ingressOptions)

		if tc.expectError {
			assert.Error(t, err, "Expected an error but got none")
			return
		}

		assert.NoError(t, err, "Failed to create driver ingress service")

		// Verify the service matches expected values
		if len(tc.expectedServices) > 0 {
			expectedService := tc.expectedServices[0]

			assert.Equal(t, expectedService.serviceName, ingressConfig.serviceName, "Service name mismatch")
			assert.Equal(t, expectedService.serviceType, ingressConfig.serviceType, "Service type mismatch")
			assert.Equal(t, expectedService.servicePort, ingressConfig.servicePort, "Service port mismatch")
			assert.Equal(t, expectedService.servicePortName, ingressConfig.servicePortName, "Service port name mismatch")

			if expectedService.targetPort.IntVal != 0 {
				assert.Equal(t, expectedService.targetPort.IntVal, ingressConfig.targetPort.IntVal, "Target port mismatch")
			}

			// Check service annotations if specified
			if len(expectedService.serviceAnnotations) > 0 {
				assert.Equal(t, expectedService.serviceAnnotations, ingressConfig.serviceAnnotations, "Service annotations mismatch")
			}

			// Check service labels if specified
			if len(expectedService.serviceLabels) > 0 {
				for k, v := range expectedService.serviceLabels {
					assert.Equal(t, v, ingressConfig.serviceLabels[k], "Service label %s mismatch", k)
				}
			}
		}

		// Test ingress creation
		driverUrl, err := url.Parse("http://localhost")
		assert.NoError(t, err, "Failed to parse driver ingress url")
		_, err = reconciler.createDriverIngress(context.TODO(), tc.app, &ingressOptions, *ingressConfig, driverUrl, "ingressClass", []networkingv1.IngressTLS{}, map[string]string{})

		if tc.expectError {
			assert.Error(t, err, "Expected an error but got none")
		} else {
			assert.NoError(t, err, "Failed to create driver ingress")
		}
	}

	serviceNameFormat := "%s-driver-%d"
	portNameFormat := "driver-ing-%d"
	app1 := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo1",
			Namespace: "default",
			UID:       "foo-123",
		},
		Spec: v1beta2.SparkApplicationSpec{
			DriverIngressOptions: []v1beta2.DriverIngressConfiguration{
				{
					ServicePort:   ptr.To[int32](8888),
					ServiceLabels: map[string]string{"foo": "bar"},
				},
			},
		},
		Status: v1beta2.SparkApplicationStatus{
			SparkApplicationID: "foo-1",
			ExecutionAttempts:  1,
		},
	}
	app2 := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo2",
			Namespace: "default",
			UID:       "foo-123",
		},
		Spec: v1beta2.SparkApplicationSpec{
			DriverIngressOptions: []v1beta2.DriverIngressConfiguration{
				{
					ServicePort: ptr.To[int32](8888),
				},
			},
		},
		Status: v1beta2.SparkApplicationStatus{
			SparkApplicationID: "foo-2",
			ExecutionAttempts:  2,
		},
	}
	app3 := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo3",
			Namespace: "default",
			UID:       "foo-123",
		},
		Spec: v1beta2.SparkApplicationSpec{
			DriverIngressOptions: []v1beta2.DriverIngressConfiguration{
				{
					ServicePort: nil,
				},
			},
		},
		Status: v1beta2.SparkApplicationStatus{
			SparkApplicationID: "foo-3",
		},
	}
	var appPort int32 = 80
	app4 := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo4",
			Namespace: "default",
			UID:       "foo-123",
		},
		Spec: v1beta2.SparkApplicationSpec{
			DriverIngressOptions: []v1beta2.DriverIngressConfiguration{
				{
					ServicePort: ptr.To[int32](4041),
				},
			},
		},
		Status: v1beta2.SparkApplicationStatus{
			SparkApplicationID: "foo-3",
		},
	}
	var serviceTypeNodePort = corev1.ServiceTypeNodePort
	app5 := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo5",
			Namespace: "default",
			UID:       "foo-123",
		},
		Spec: v1beta2.SparkApplicationSpec{
			DriverIngressOptions: []v1beta2.DriverIngressConfiguration{
				{
					ServicePort: ptr.To[int32](8888),
					ServiceType: &serviceTypeNodePort,
				},
			},
		},
		Status: v1beta2.SparkApplicationStatus{
			SparkApplicationID: "foo-2",
			ExecutionAttempts:  2,
		},
	}
	appPortName := "http-spark-test"
	app6 := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo6",
			Namespace: "default",
			UID:       "foo-123",
		},
		Spec: v1beta2.SparkApplicationSpec{
			DriverIngressOptions: []v1beta2.DriverIngressConfiguration{
				{
					ServicePort:     &appPort,
					ServicePortName: &appPortName,
				},
			},
		},
		Status: v1beta2.SparkApplicationStatus{
			SparkApplicationID: "foo-6",
		},
	}
	app7 := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo7",
			Namespace: "default",
			UID:       "foo-123",
		},
		Spec: v1beta2.SparkApplicationSpec{
			DriverIngressOptions: []v1beta2.DriverIngressConfiguration{
				{
					ServicePort: ptr.To[int32](8888),
					ServiceAnnotations: map[string]string{
						"key": "value",
					},
				},
			},
		},
		Status: v1beta2.SparkApplicationStatus{
			SparkApplicationID: "foo-7",
			ExecutionAttempts:  1,
		},
	}
	app8 := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo8",
			Namespace: "default",
			UID:       "foo-123",
		},
		Spec: v1beta2.SparkApplicationSpec{
			DriverIngressOptions: []v1beta2.DriverIngressConfiguration{
				{
					ServicePort: ptr.To[int32](8888),
					ServiceLabels: map[string]string{
						"foo": "bar",
					},
				},
			},
		},
		Status: v1beta2.SparkApplicationStatus{
			SparkApplicationID: "foo-8",
			ExecutionAttempts:  1,
		},
	}
	testcases := []testcase{
		{
			name: "service with custom serviceport and serviceport and target port are same",
			app:  app1,
			expectedServices: []SparkService{
				{
					serviceName:     fmt.Sprintf(serviceNameFormat, app1.GetName(), *app1.Spec.DriverIngressOptions[0].ServicePort),
					serviceType:     corev1.ServiceTypeClusterIP,
					servicePortName: fmt.Sprintf(portNameFormat, *app1.Spec.DriverIngressOptions[0].ServicePort),
					servicePort:     *app1.Spec.DriverIngressOptions[0].ServicePort,
					serviceLabels: map[string]string{
						"foo": "bar",
					},
					targetPort: intstr.IntOrString{
						Type:   intstr.Int,
						IntVal: *app1.Spec.DriverIngressOptions[0].ServicePort,
					},
				},
			},
			expectedSelector: map[string]string{
				common.LabelSparkAppName: "foo1",
				common.LabelSparkRole:    common.SparkRoleDriver,
			},
			expectError: false,
		},
		{
			name: "service with default port",
			app:  app2,
			expectedServices: []SparkService{
				{
					serviceName:     fmt.Sprintf(serviceNameFormat, app2.GetName(), *app2.Spec.DriverIngressOptions[0].ServicePort),
					serviceType:     corev1.ServiceTypeClusterIP,
					servicePortName: fmt.Sprintf(portNameFormat, *app2.Spec.DriverIngressOptions[0].ServicePort),
					servicePort:     *app2.Spec.DriverIngressOptions[0].ServicePort,
				},
			},
			expectedSelector: map[string]string{
				common.LabelSparkAppName: "foo2",
				common.LabelSparkRole:    common.SparkRoleDriver,
			},
			expectError: false,
		},
		{
			name: "service with custom serviceport and serviceport and target port are different",
			app:  app4,
			expectedServices: []SparkService{
				{
					serviceName:     fmt.Sprintf(serviceNameFormat, app4.GetName(), *app4.Spec.DriverIngressOptions[0].ServicePort),
					serviceType:     corev1.ServiceTypeClusterIP,
					servicePortName: fmt.Sprintf(portNameFormat, *app4.Spec.DriverIngressOptions[0].ServicePort),
					servicePort:     4041,
					targetPort: intstr.IntOrString{
						Type:   intstr.Int,
						IntVal: int32(4041),
					},
				},
			},
			expectedSelector: map[string]string{
				common.LabelSparkAppName: "foo4",
				common.LabelSparkRole:    common.SparkRoleDriver,
			},
			expectError: false,
		},
		{
			name: "service with custom servicetype",
			app:  app5,
			expectedServices: []SparkService{
				{
					serviceName:     fmt.Sprintf(serviceNameFormat, app5.GetName(), *app5.Spec.DriverIngressOptions[0].ServicePort),
					serviceType:     corev1.ServiceTypeNodePort,
					servicePortName: fmt.Sprintf(portNameFormat, *app5.Spec.DriverIngressOptions[0].ServicePort),
					servicePort:     *app5.Spec.DriverIngressOptions[0].ServicePort,
				},
			},
			expectedSelector: map[string]string{
				common.LabelSparkAppName: "foo5",
				common.LabelSparkRole:    common.SparkRoleDriver,
			},
			expectError: false,
		},
		{
			name: "service with custom serviceportname",
			app:  app6,
			expectedServices: []SparkService{
				{
					serviceName:     fmt.Sprintf(serviceNameFormat, app6.GetName(), *app6.Spec.DriverIngressOptions[0].ServicePort),
					serviceType:     corev1.ServiceTypeClusterIP,
					servicePortName: "http-spark-test",
					servicePort:     int32(80),
				},
			},
			expectedSelector: map[string]string{
				common.LabelSparkAppName: "foo6",
				common.LabelSparkRole:    common.SparkRoleDriver,
			},
			expectError: false,
		},
		{
			name: "service with annotation",
			app:  app7,
			expectedServices: []SparkService{
				{
					serviceName:     fmt.Sprintf(serviceNameFormat, app7.GetName(), *app7.Spec.DriverIngressOptions[0].ServicePort),
					serviceType:     corev1.ServiceTypeClusterIP,
					servicePortName: fmt.Sprintf(portNameFormat, *app7.Spec.DriverIngressOptions[0].ServicePort),
					servicePort:     *app7.Spec.DriverIngressOptions[0].ServicePort,
					serviceAnnotations: map[string]string{
						"key": "value",
					},
					targetPort: intstr.IntOrString{
						Type:   intstr.Int,
						IntVal: int32(8888),
					},
				},
			},
			expectedSelector: map[string]string{
				common.LabelSparkAppName: "foo7",
				common.LabelSparkRole:    common.SparkRoleDriver,
			},
			expectError: false,
		},
		{
			name: "service with custom labels",
			app:  app8,
			expectedServices: []SparkService{
				{
					serviceName:     fmt.Sprintf(serviceNameFormat, app8.GetName(), *app8.Spec.DriverIngressOptions[0].ServicePort),
					serviceType:     corev1.ServiceTypeClusterIP,
					servicePortName: fmt.Sprintf(portNameFormat, *app8.Spec.DriverIngressOptions[0].ServicePort),
					servicePort:     *app8.Spec.DriverIngressOptions[0].ServicePort,
					serviceLabels: map[string]string{
						"foo": "bar",
					},
					targetPort: intstr.IntOrString{
						Type:   intstr.Int,
						IntVal: int32(8888),
					},
				},
			},
			expectedSelector: map[string]string{
				common.LabelSparkAppName: "foo8",
				common.LabelSparkRole:    common.SparkRoleDriver,
			},
			expectError: false,
		},
		{
			name:             "service with bad port configurations",
			app:              app3,
			expectError:      true,
			expectedServices: []SparkService{{}},
		},
	}
	for _, test := range testcases {
		testFn(test, t)
	}
}

// TestDriverIngressAnnotationPrecedence tests that user annotations take precedence over operator defaults
func TestDriverIngressAnnotationPrecedence(t *testing.T) {
	// Set up Ingress capabilities to use networking.k8s.io/v1
	util.IngressCapabilities = util.Capabilities{"networking.k8s.io/v1": true}

	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, networkingv1.AddToScheme(scheme))
	require.NoError(t, extensionsv1beta1.AddToScheme(scheme))
	require.NoError(t, v1beta2.AddToScheme(scheme))

	testCases := []struct {
		name                string
		userAnnotations     map[string]string
		userTLS             []networkingv1.IngressTLS
		defaultAnnotations  map[string]string
		defaultTLS          []networkingv1.IngressTLS
		expectHasUserKey    bool
		expectHasDefaultKey bool
		expectUserTLSHost   bool
	}{
		{
			name: "user annotations take precedence over defaults",
			userAnnotations: map[string]string{
				"user-key": "user-value",
			},
			defaultAnnotations: map[string]string{
				"default-key": "default-value",
			},
			expectHasUserKey:    true,
			expectHasDefaultKey: false,
		},
		{
			name:            "fallback to defaults when user annotations empty",
			userAnnotations: nil,
			defaultAnnotations: map[string]string{
				"default-key": "default-value",
			},
			expectHasUserKey:    false,
			expectHasDefaultKey: true,
		},
		{
			name:                "both empty results in no annotations",
			userAnnotations:     nil,
			defaultAnnotations:  nil,
			expectHasUserKey:    false,
			expectHasDefaultKey: false,
		},
		{
			name:              "user TLS takes precedence over defaults",
			userTLS:           []networkingv1.IngressTLS{{Hosts: []string{"user.example.com"}}},
			defaultTLS:        []networkingv1.IngressTLS{{Hosts: []string{"default.example.com"}}},
			expectUserTLSHost: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
			reconciler := Reconciler{
				client: fakeClient,
			}

			driverURL, _ := url.Parse("http://test.example.com")
			service := SparkService{
				serviceName: "test-service",
				servicePort: 4040,
			}

			app := &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-app",
					Namespace: "default",
					UID:       "test-uid",
				},
				Spec: v1beta2.SparkApplicationSpec{
					DriverIngressOptions: []v1beta2.DriverIngressConfiguration{
						{
							ServicePort:        ptr.To[int32](4040),
							IngressAnnotations: tc.userAnnotations,
							IngressTLS:         tc.userTLS,
						},
					},
				},
			}

			_, err := reconciler.createDriverIngress(
				context.TODO(),
				app,
				&app.Spec.DriverIngressOptions[0],
				service,
				driverURL,
				"",
				tc.defaultTLS,
				tc.defaultAnnotations,
			)

			if err != nil {
				t.Fatalf("createDriverIngress failed: %v", err)
			}

			// Verify by checking the created Ingress resource in the fake client
			createdIngress := &networkingv1.Ingress{}
			err = fakeClient.Get(context.TODO(), client.ObjectKey{
				Namespace: "default",
				Name:      "test-app-ing-4040",
			}, createdIngress)

			assert.NoError(t, err, "Ingress should be created")

			// Verify annotations based on precedence
			if tc.expectHasUserKey {
				assert.Contains(t, createdIngress.Annotations, "user-key")
				assert.Equal(t, "user-value", createdIngress.Annotations["user-key"])
			}
			if tc.expectHasDefaultKey {
				assert.Contains(t, createdIngress.Annotations, "default-key")
				assert.Equal(t, "default-value", createdIngress.Annotations["default-key"])
			}

			// Verify TLS based on precedence
			if tc.expectUserTLSHost {
				assert.Len(t, createdIngress.Spec.TLS, 1)
				assert.Contains(t, createdIngress.Spec.TLS[0].Hosts, "user.example.com")
			}
		})
	}
}

func TestCreateDriverIngressWithoutNginxRewrite(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, networkingv1.AddToScheme(scheme))
	require.NoError(t, extensionsv1beta1.AddToScheme(scheme))
	ingressURL := &url.URL{Scheme: "https", Host: "spark.example.com", Path: "/spark/my-job"}
	app := &v1beta2.SparkApplication{ObjectMeta: metav1.ObjectMeta{Name: "my-job", Namespace: "default"}}
	service := SparkService{serviceName: "my-job-ui", servicePort: 4040}
	annotations := map[string]string{
		disableNginxRewriteAnnotation: "true",
		"example.com/middleware":      "strip-spark-prefix",
	}

	t.Run("networking v1", func(t *testing.T) {
		kubeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
		reconciler := Reconciler{client: kubeClient}
		result, err := reconciler.createDriverIngressV1(
			t.Context(), app, service, "my-job-ing", ingressURL, "traefik", nil, annotations,
		)
		require.NoError(t, err)

		ingress := &networkingv1.Ingress{}
		require.NoError(t, kubeClient.Get(t.Context(), client.ObjectKey{
			Namespace: app.Namespace,
			Name:      result.ingressName,
		}, ingress))
		path := ingress.Spec.Rules[0].HTTP.Paths[0]
		assert.Equal(t, ingressURL.Path, path.Path)
		assert.Equal(t, ptr.To(networkingv1.PathTypePrefix), path.PathType)
		assert.Equal(t, annotations, ingress.Annotations)
	})

	t.Run("legacy", func(t *testing.T) {
		kubeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
		reconciler := Reconciler{client: kubeClient}
		result, err := reconciler.createDriverIngressLegacy(
			t.Context(), app, service, "my-job-ing", ingressURL, nil, annotations,
		)
		require.NoError(t, err)

		ingress := &extensionsv1beta1.Ingress{}
		require.NoError(t, kubeClient.Get(t.Context(), client.ObjectKey{
			Namespace: app.Namespace,
			Name:      result.ingressName,
		}, ingress))
		path := ingress.Spec.Rules[0].HTTP.Paths[0]
		assert.Equal(t, ingressURL.Path, path.Path)
		assert.Equal(t, ptr.To(extensionsv1beta1.PathTypePrefix), path.PathType)
		assert.Equal(t, annotations, ingress.Annotations)
	})
}

func TestIngressPathAndAnnotations(t *testing.T) {
	t.Run("default nginx rewrite", func(t *testing.T) {
		path, pathType, annotations, err := ingressPathAndAnnotations("/spark/my-job", nil)
		require.NoError(t, err)
		assert.Equal(t, "/spark/my-job(/|$)(.*)", path)
		assert.Equal(t, networkingv1.PathTypeImplementationSpecific, pathType)
		assert.Equal(t, "/$2", annotations[nginxRewriteTargetAnnotation])
	})
	t.Run("missing Spark application ID", func(t *testing.T) {
		url, err := getDriverIngressURL("https://spark.example.com/spark/{{$appId}}/ui", &v1beta2.SparkApplication{})
		require.NoError(t, err)
		_, _, _, err = ingressPathAndAnnotations(url.Path, map[string]string{disableNginxRewriteAnnotation: "true"})
		require.ErrorContains(t, err, `Ingress path "/spark//ui" is invalid for a Prefix rule`)
	})
}

// TestDriverIngressAnnotationMutationPrevention tests that modifying annotations doesn't corrupt source
func TestDriverIngressAnnotationMutationPrevention(t *testing.T) {
	// Set up Ingress capabilities to use networking.k8s.io/v1
	util.IngressCapabilities = util.Capabilities{"networking.k8s.io/v1": true}

	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, networkingv1.AddToScheme(scheme))
	require.NoError(t, extensionsv1beta1.AddToScheme(scheme))
	require.NoError(t, v1beta2.AddToScheme(scheme))

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	reconciler := Reconciler{
		client: fakeClient,
	}

	driverURL, _ := url.Parse("http://test.example.com/path")
	service := SparkService{
		serviceName: "test-service",
		servicePort: 4040,
	}

	// Create source maps that we'll verify aren't mutated
	userAnnotations := map[string]string{
		"user-key": "user-value",
	}
	defaultAnnotations := map[string]string{
		"default-key": "default-value",
	}

	// Store original values
	originalUserKey := userAnnotations["user-key"]
	originalDefaultKey := defaultAnnotations["default-key"]

	app := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
			UID:       "test-uid",
		},
		Spec: v1beta2.SparkApplicationSpec{
			DriverIngressOptions: []v1beta2.DriverIngressConfiguration{
				{
					ServicePort:        ptr.To[int32](4040),
					IngressAnnotations: userAnnotations,
				},
			},
		},
	}

	_, err := reconciler.createDriverIngress(
		context.TODO(),
		app,
		&app.Spec.DriverIngressOptions[0],
		service,
		driverURL,
		"",
		nil,
		defaultAnnotations,
	)

	assert.NoError(t, err)

	// Verify source maps weren't mutated
	assert.Equal(t, originalUserKey, userAnnotations["user-key"], "User annotations map was mutated")
	assert.Equal(t, originalDefaultKey, defaultAnnotations["default-key"], "Default annotations map was mutated")

	// Verify rewrite-target annotation wasn't added to source (it's added internally for subpath)
	_, userHasRewrite := userAnnotations["nginx.ingress.kubernetes.io/rewrite-target"]
	assert.False(t, userHasRewrite, "Rewrite-target annotation leaked into user's source map")

	_, defaultHasRewrite := defaultAnnotations["nginx.ingress.kubernetes.io/rewrite-target"]
	assert.False(t, defaultHasRewrite, "Rewrite-target annotation leaked into default source map")
}

func TestFailingApplicationCleansUpUnrecordedWebUI(t *testing.T) {
	s := webUIScheme(t)
	for _, tc := range []struct {
		name       string
		legacy     bool
		foreign    bool
		failDelete bool
	}{
		{name: "owned"},
		{name: "legacy ingress", legacy: true},
		{name: "previous application with the same name", foreign: true},
		{name: "terminal failure before cleanup error", failDelete: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := &v1beta2.SparkApplication{ObjectMeta: metav1.ObjectMeta{
				Name: "example", Namespace: "default", UID: "current",
			}}
			app.Status.AppState.State = v1beta2.ApplicationStateFailing
			owner := util.GetOwnerReference(app)
			if tc.foreign {
				owner.UID = "previous"
			}
			svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
				Name: util.GetDefaultUIServiceName(app), Namespace: app.Namespace,
				UID: "svc", OwnerReferences: []metav1.OwnerReference{owner},
			}}
			meta := metav1.ObjectMeta{
				Name: util.GetDefaultUIIngressName(app), Namespace: app.Namespace,
				UID: "ing", OwnerReferences: []metav1.OwnerReference{owner},
			}
			var ing client.Object = &networkingv1.Ingress{ObjectMeta: meta}
			util.IngressCapabilities = util.Capabilities{"networking.k8s.io/v1": true}
			if tc.legacy {
				ing = &extensionsv1beta1.Ingress{ObjectMeta: meta}
				util.IngressCapabilities = util.Capabilities{"extensions/v1beta1": true}
			}

			c := fake.NewClientBuilder().WithScheme(s).WithObjects(app, svc, ing).WithStatusSubresource(app).Build()
			r := Reconciler{client: c}
			deleteErr := fmt.Errorf("UI delete failed")
			if tc.failDelete {
				r.client = interceptor.NewClient(c, interceptor.Funcs{
					Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error { return deleteErr },
				})
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(app)}
			ctx := t.Context()
			_, err := r.reconcileFailingSparkApplication(ctx, req)
			require.NoError(t, err)
			require.NoError(t, c.Get(ctx, req.NamespacedName, app))

			require.Equal(t, v1beta2.ApplicationStateFailed, app.Status.AppState.State)
			_, err = r.reconcileFailedSparkApplication(ctx, req)
			if tc.failDelete {
				require.ErrorIs(t, err, deleteErr)
				r.client = c
				_, err = r.reconcileFailedSparkApplication(ctx, req)
			}
			require.NoError(t, err)
			for _, obj := range []client.Object{svc, ing} {
				err := c.Get(t.Context(), client.ObjectKeyFromObject(obj), obj)
				if !tc.foreign {
					assert.True(t, errors.IsNotFound(err), "%T: %v", obj, err)
				} else {
					assert.NoError(t, err)
				}
			}
		})
	}
}

func webUIScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	previous := util.IngressCapabilities
	t.Cleanup(func() { util.IngressCapabilities = previous })
	s := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(s))
	require.NoError(t, networkingv1.AddToScheme(s))
	require.NoError(t, extensionsv1beta1.AddToScheme(s))
	require.NoError(t, v1beta2.AddToScheme(s))

	return s
}

type webUIManager struct {
	ctrl.Manager
	reader client.Reader
}

func (m webUIManager) GetAPIReader() client.Reader { return m.reader }

func TestFailingApplicationWaitsForUnrecordedWebUI(t *testing.T) {
	s := webUIScheme(t)
	require.NoError(t, policyv1.AddToScheme(s))
	for _, tc := range []struct {
		name       string
		obj        client.Object
		hidden     bool
		failLookup bool
		legacy     bool
	}{
		{name: "service outside the cache", obj: &corev1.Service{}, hidden: true},
		{name: "service lookup error", obj: &corev1.Service{}, failLookup: true},
		{name: "service finalizer", obj: &corev1.Service{}},
		{name: "ingress finalizer", obj: &networkingv1.Ingress{}},
		{name: "legacy ingress finalizer", obj: &extensionsv1beta1.Ingress{}, legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			app := &v1beta2.SparkApplication{ObjectMeta: metav1.ObjectMeta{
				Name: "example", Namespace: "default", UID: "current",
			}}
			app.Status.AppState.State = v1beta2.ApplicationStateFailing
			app.Spec.RestartPolicy.Type = v1beta2.RestartPolicyAlways
			app.Status.SubmissionAttempts = 1
			app.Status.LastSubmissionAttemptTime = metav1.NewTime(time.Now().Add(-time.Hour))
			obj := tc.obj
			obj.SetNamespace(app.Namespace)
			obj.SetUID("ui")
			obj.SetOwnerReferences([]metav1.OwnerReference{util.GetOwnerReference(app)})
			obj.SetName(util.GetDefaultUIIngressName(app))
			if _, ok := obj.(*corev1.Service); ok {
				obj.SetName(util.GetDefaultUIServiceName(app))
			}
			util.IngressCapabilities = util.Capabilities{"networking.k8s.io/v1": true}
			if tc.legacy {
				util.IngressCapabilities = util.Capabilities{"extensions/v1beta1": true}
			}
			if !tc.hidden {
				obj.SetFinalizers([]string{"example.com/hold"})
			}
			driver := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Name: util.GetDriverPodName(app), Namespace: app.Namespace,
				UID: "driver", OwnerReferences: []metav1.OwnerReference{util.GetOwnerReference(app)},
			}}
			pdb := &policyv1.PodDisruptionBudget{ObjectMeta: driver.ObjectMeta}
			pdb.UID = "budget"
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(app, obj, driver, pdb).WithStatusSubresource(app).Build()
			r := Reconciler{client: c, options: Options{EnableDriverPDB: true}}
			if tc.hidden {
				r.manager = webUIManager{reader: c}
				r.client = interceptor.NewClient(c, interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*corev1.Service); ok {
							return errors.NewNotFound(corev1.Resource("services"), key.Name)
						}
						return cl.Get(ctx, key, obj, opts...)
					},
				})
			}

			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(app)}
			reconcile := func(want v1beta2.ApplicationStateType) {
				t.Helper()
				result, err := r.reconcileFailingSparkApplication(ctx, req)
				require.NoError(t, err)
				require.NoError(t, c.Get(ctx, req.NamespacedName, app))
				require.Equal(t, want, app.Status.AppState.State)
				if want == v1beta2.ApplicationStateFailing {
					require.Positive(t, result.RequeueAfter)
				}
			}
			assertDriverDeleted := func() {
				t.Helper()
				require.True(t, errors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(driver), driver)), "driver still exists")
				require.True(t, errors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(pdb), pdb)), "PDB still exists")
			}
			if tc.failLookup {
				lookupErr := fmt.Errorf("service lookup failed")
				r.manager = webUIManager{reader: interceptor.NewClient(c, interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*corev1.Service); ok {
							return lookupErr
						}
						return cl.Get(ctx, key, obj, opts...)
					},
				})}
				_, err := r.reconcileFailingSparkApplication(ctx, req)
				require.ErrorIs(t, err, lookupErr)
				assertDriverDeleted()
				r.manager = nil
			}
			reconcile(v1beta2.ApplicationStateFailing)
			assertDriverDeleted()
			key := client.ObjectKeyFromObject(obj)
			if !tc.hidden {
				reconcile(v1beta2.ApplicationStateFailing)
				require.NoError(t, c.Get(ctx, key, obj))
				require.NotNil(t, obj.GetDeletionTimestamp())
				obj.SetFinalizers(nil)
				require.NoError(t, c.Update(ctx, obj))
			}
			require.True(t, errors.IsNotFound(c.Get(ctx, key, obj)))
			reconcile(v1beta2.ApplicationStatePendingRerun)
		})
	}
}

func TestRetryPreservesReplacementsWhileUIIsTerminating(t *testing.T) {
	s := webUIScheme(t)
	require.NoError(t, policyv1.AddToScheme(s))
	util.IngressCapabilities = util.Capabilities{"networking.k8s.io/v1": true}
	for _, holdService := range []bool{true, false} {
		t.Run(fmt.Sprintf("holdService=%t", holdService), func(t *testing.T) {
			ctx := t.Context()
			app := &v1beta2.SparkApplication{ObjectMeta: metav1.ObjectMeta{Name: "example", Namespace: "default", UID: "current"}}
			app.Spec.RestartPolicy.Type = v1beta2.RestartPolicyAlways
			app.Status.AppState.State = v1beta2.ApplicationStateFailing
			app.Status.SubmissionAttempts = 1
			app.Status.LastSubmissionAttemptTime = metav1.NewTime(time.Now().Add(-time.Hour))
			app.Status.DriverInfo.PodName = "recorded-driver"
			owned := func(name, uid string) metav1.ObjectMeta {
				return metav1.ObjectMeta{
					Name: name, Namespace: app.Namespace, UID: types.UID(uid),
					OwnerReferences: []metav1.OwnerReference{util.GetOwnerReference(app)},
				}
			}
			driver := &corev1.Pod{ObjectMeta: owned(app.Status.DriverInfo.PodName, "pod")}
			pdb := &policyv1.PodDisruptionBudget{ObjectMeta: owned(util.GetDriverPodName(app), "pdb")}
			svc := &corev1.Service{ObjectMeta: owned(util.GetDefaultUIServiceName(app), "service")}
			ing := &networkingv1.Ingress{ObjectMeta: owned(util.GetDefaultUIIngressName(app), "ingress")}
			var held, recorded client.Object = svc, ing
			if holdService {
				app.Status.DriverInfo.WebUIIngressName = ing.Name
			} else {
				held, recorded = ing, svc
				app.Status.DriverInfo.WebUIServiceName = svc.Name
			}
			held.SetFinalizers([]string{"example.com/hold"})
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(app, driver, pdb, svc, ing).WithStatusSubresource(app).Build()
			stale := fake.NewClientBuilder().WithScheme(s).WithObjects(driver, pdb, svc, ing).Build()
			cachedClient := interceptor.NewClient(c, interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*v1beta2.SparkApplication); ok {
						return cl.Get(ctx, key, obj, opts...)
					}
					return stale.Get(ctx, key, obj, opts...)
				},
				Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					options := (&client.DeleteOptions{}).ApplyOptions(opts)
					if assert.NotNil(t, options.Preconditions) {
						assert.Equal(t, ptr.To(obj.GetUID()), options.Preconditions.UID)
					}
					return cl.Delete(ctx, obj, opts...)
				},
			})
			r := Reconciler{client: cachedClient, manager: webUIManager{reader: c}, options: Options{EnableDriverPDB: true}}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(app)}
			waitForUI := func() {
				t.Helper()
				result, err := r.reconcileFailingSparkApplication(ctx, req)
				require.NoError(t, err)
				require.Positive(t, result.RequeueAfter)
			}
			waitForUI()
			objects := []client.Object{driver, pdb, recorded}
			for _, obj := range objects {
				require.True(t, errors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(obj), obj)))
				obj.SetResourceVersion("")
				obj.SetUID("replacement-" + obj.GetUID())
				obj.SetOwnerReferences(nil)
				require.NoError(t, c.Create(ctx, obj))
			}
			waitForUI()
			for _, obj := range objects {
				uid := obj.GetUID()
				if assert.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), obj)) {
					assert.Equal(t, uid, obj.GetUID())
				}
			}
		})
	}
}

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

package sparkapplication_test

import (
	"context"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/internal/controller/sparkapplication"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
	"github.com/kubeflow/spark-operator/v2/pkg/util"
)

// recordingSubmitter records the SparkApplication handed to Submit instead of
// invoking spark-submit, so tests can assert on what the reconciler submits.
type recordingSubmitter struct {
	submitted *v1beta2.SparkApplication
}

func (s *recordingSubmitter) Submit(_ context.Context, app *v1beta2.SparkApplication) error {
	s.submitted = app
	return nil
}

var _ = Describe("SparkApplication Controller", func() {
	Context("When reconciling a submitted SparkApplication", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}
		appConfig := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      appName,
				Namespace: appNamespace,
			},
			Spec: v1beta2.SparkApplicationSpec{
				MainApplicationFile: ptr.To("local:///dummy.jar"),
			},
		}
		ingressKey := types.NamespacedName{
			Name:      util.GetDefaultUIIngressName(appConfig),
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := appConfig.DeepCopy()
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				util.IngressCapabilities = util.Capabilities{"networking.k8s.io/v1": true}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())

				driverPod := createDriverPod(appName, appNamespace)
				Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())

				app.Status.DriverInfo.PodName = driverPod.Name
				app.Status.AppState.State = v1beta2.ApplicationStateSubmitted
				Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			By("Deleting the created test SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			ingress := &networkingv1.Ingress{}
			Expect(k8sClient.Get(ctx, ingressKey, ingress)).To(Succeed())
			By("Deleting the created test ingress")
			Expect(k8sClient.Delete(ctx, ingress)).To(Succeed())

			driverPod := &corev1.Pod{}
			By("Deleting the driver pod")
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())
		})

		It("Should create an ingress for the Spark UI with no TLS or annotations", func() {
			By("Reconciling the new test SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{EnableUIService: true, IngressURLFormat: "{{$appName}}.spark.test.com", Namespaces: []string{appNamespace}},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			ingress := &networkingv1.Ingress{}
			Expect(k8sClient.Get(ctx, ingressKey, ingress)).To(Succeed())
			Expect(ingress.Spec.TLS).To(HaveLen(0))
			Expect(ingress.ObjectMeta.Annotations).To(HaveLen(0))
		})

		It("Should create an ingress for the Spark UI with default TLS and annotations", func() {
			By("Reconciling the new test SparkApplication")
			defaultIngressTLS := []networkingv1.IngressTLS{
				{
					Hosts:      []string{"*.test.com", "*.test2.com"},
					SecretName: "example-tls-secret",
				},
				{
					Hosts:      []string{"another-test.com"},
					SecretName: "test-tls-secret",
				},
			}
			defaultIngressAnnotations := map[string]string{
				"cert-manager.io/cluster-issuer": "letsencrypt",
				"kubernetes.io/ingress.class":    "nginx",
			}
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{EnableUIService: true, IngressURLFormat: "{{$appName}}.spark.test.com", IngressTLS: defaultIngressTLS, IngressAnnotations: defaultIngressAnnotations, Namespaces: []string{appNamespace}},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			ingress := &networkingv1.Ingress{}
			Expect(k8sClient.Get(ctx, ingressKey, ingress)).To(Succeed())
			Expect(ingress.Spec.TLS).To(Equal(defaultIngressTLS))
			Expect(ingress.ObjectMeta.Annotations).To(Equal(defaultIngressAnnotations))
		})
	})

	Context("When reconciling a SparkApplication managed by an external controller", func() {
		ctx := context.Background()
		appName := "test-managedby"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			app := &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      appName,
					Namespace: appNamespace,
				},
				Spec: v1beta2.SparkApplicationSpec{
					MainApplicationFile: ptr.To("local:///dummy.jar"),
					ManagedBy:           ptr.To("kueue.x-k8s.io/multikueue"),
				},
			}
			v1beta2.SetSparkApplicationDefaults(app)
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err == nil {
				Expect(k8sClient.Delete(ctx, app)).To(Succeed())
			}
		})

		It("Should skip reconciliation without mutating status or creating child resources", func() {
			By("Reconciling the externally-managed SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{
					EnableUIService:  true,
					IngressURLFormat: "{{$appName}}.spark.test.com",
					Namespaces:       []string{appNamespace},
				},
			)

			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(Equal(reconcile.Result{}))

			By("Checking that no status mutation occurred")
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(app.Status.AppState.State).To(Or(BeEmpty(), Equal(v1beta2.ApplicationStateNew)))
			Expect(app.Status.DriverInfo.PodName).To(BeEmpty())
			Expect(app.Status.DriverInfo.WebUIServiceName).To(BeEmpty())
			Expect(app.Status.DriverInfo.WebUIIngressName).To(BeEmpty())

			By("Checking that no driver pod was created")
			driverPod := &corev1.Pod{}
			driverKey := getDriverNamespacedName(appName, appNamespace)
			Expect(errors.IsNotFound(k8sClient.Get(ctx, driverKey, driverPod))).To(BeTrue())
		})

		It("Should not delete pre-existing pods owned by the external controller", func() {
			By("Creating a driver pod as if an external controller did")
			externalDriver := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, externalDriver)).To(Succeed())
			defer func() {
				_ = client.IgnoreNotFound(k8sClient.Delete(ctx, externalDriver))
			}()

			By("Reconciling the externally-managed SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result).To(Equal(reconcile.Result{}))

			By("Checking that the external driver pod still exists")
			stillAlive := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(externalDriver), stillAlive)).To(Succeed())
		})
	})

	Context("When reconciling a submitted SparkApplication with spark UI ingress TLS and annotations", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}
		ingressTLS := []networkingv1.IngressTLS{
			{
				Hosts:      []string{"*.test.com"},
				SecretName: "test-tls-secret",
			},
		}
		ingressAnnotations := map[string]string{"cert-manager.io/cluster-issuer": "letsencrypt"}
		appConfig := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      appName,
				Namespace: appNamespace,
			},
			Spec: v1beta2.SparkApplicationSpec{
				MainApplicationFile: ptr.To("local:///dummy.jar"),
				SparkUIOptions: &v1beta2.SparkUIConfiguration{
					IngressTLS:         ingressTLS,
					IngressAnnotations: ingressAnnotations,
				},
			},
		}
		ingressKey := types.NamespacedName{
			Name:      util.GetDefaultUIIngressName(appConfig),
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := appConfig.DeepCopy()
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				util.IngressCapabilities = util.Capabilities{"networking.k8s.io/v1": true}

				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())

				driverPod := createDriverPod(appName, appNamespace)
				Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())

				app.Status.DriverInfo.PodName = driverPod.Name
				app.Status.AppState.State = v1beta2.ApplicationStateSubmitted
				Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			By("Deleting the created test SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			ingress := &networkingv1.Ingress{}
			Expect(k8sClient.Get(ctx, ingressKey, ingress)).To(Succeed())
			By("Deleting the created test ingress")
			Expect(k8sClient.Delete(ctx, ingress)).To(Succeed())

			driverPod := &corev1.Pod{}
			By("Deleting the driver pod")
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())
		})

		It("Should create an ingress for the Spark UI with TLS and annotations", func() {
			By("Reconciling the new test SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{EnableUIService: true, IngressURLFormat: "{{$appName}}.spark.test.com", Namespaces: []string{appNamespace}},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			ingress := &networkingv1.Ingress{}
			Expect(k8sClient.Get(ctx, ingressKey, ingress)).To(Succeed())
			Expect(ingress.Spec.TLS).To(Equal(ingressTLS))
			Expect(ingress.ObjectMeta.Annotations).To(Equal(ingressAnnotations))
		})

		It("Should create an ingress for the Spark UI with TLS and annotations overriding the defaults", func() {
			By("Reconciling the new test SparkApplication")
			defaultIngressTLS := []networkingv1.IngressTLS{
				{
					Hosts:      []string{"*.default.com"},
					SecretName: "default-tls-secret",
				},
			}
			defaultIngressAnnotations := map[string]string{
				"default-annotation-key": "default-annotation-value",
			}
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{EnableUIService: true, IngressURLFormat: "{{$appName}}.spark.test.com", IngressTLS: defaultIngressTLS, IngressAnnotations: defaultIngressAnnotations, Namespaces: []string{appNamespace}},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			ingress := &networkingv1.Ingress{}
			Expect(k8sClient.Get(ctx, ingressKey, ingress)).To(Succeed())
			Expect(ingress.Spec.TLS).To(Equal(ingressTLS))
			Expect(ingress.ObjectMeta.Annotations).To(Equal(ingressAnnotations))
		})
	})

	Context("When reconciling a submitted SparkApplication with the longest valid name and driver ingress options", func() {
		ctx := context.Background()
		appName := "a" + strings.Repeat("b", 62)
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}
		appConfig := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      appName,
				Namespace: appNamespace,
			},
			Spec: v1beta2.SparkApplicationSpec{
				MainApplicationFile: ptr.To("local:///dummy.jar"),
				DriverIngressOptions: []v1beta2.DriverIngressConfiguration{
					{
						ServicePort:     ptr.To[int32](4040),
						ServicePortName: ptr.To("driver-ui"),
					},
				},
			},
		}
		serviceKey := types.NamespacedName{
			Name:      util.GetDriverIngressServiceName(appConfig, 4040),
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := appConfig.DeepCopy()
			v1beta2.SetSparkApplicationDefaults(app)
			Expect(k8sClient.Create(ctx, app)).To(Succeed())

			driverPod := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())

			app.Status.DriverInfo.PodName = driverPod.Name
			app.Status.AppState.State = v1beta2.ApplicationStateSubmitted
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			By("Deleting the created test SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			service := &corev1.Service{}
			if err := k8sClient.Get(ctx, serviceKey, service); err == nil {
				By("Deleting the created driver ingress service")
				Expect(k8sClient.Delete(ctx, service)).To(Succeed())
			}

			driverPod := &corev1.Pod{}
			By("Deleting the driver pod")
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())
		})

		It("Should create the driver ingress service", func() {
			By("Reconciling the submitted SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			service := &corev1.Service{}
			Expect(k8sClient.Get(ctx, serviceKey, service)).To(Succeed())
		})
	})

	Context("When reconciling a submitted SparkApplication with no driver pod", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{
						Name:      appName,
						Namespace: appNamespace,
					},
					Spec: v1beta2.SparkApplicationSpec{
						MainApplicationFile: ptr.To("local:///dummy.jar"),
					},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())

				app.Status.AppState.State = v1beta2.ApplicationStateSubmitted
				app.Status.DriverInfo.PodName = "non-existent-driver"
				app.Status.LastSubmissionAttemptTime = metav1.NewTime(time.Now())
				Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting the created test SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("Should requeue submitted SparkApplication when driver pod not found inside the grace period", func() {
			By("Reconciling the created test SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				nil,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, DriverPodCreationGracePeriod: 10 * time.Second},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).To(MatchError(ContainSubstring("driver pod not found, while inside the grace period. Grace period of")))
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStateSubmitted))
		})

		It("Should fail a SparkApplication when driver pod not found outside the grace period", func() {
			By("Reconciling the created test SparkApplication")
			recorder := events.NewFakeRecorder(3)
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				recorder,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, DriverPodCreationGracePeriod: 0 * time.Second},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStateFailing))
			Expect(recorder.Events).To(Receive(Equal("Warning SparkDriverNotFound Driver pod non-existent-driver not found after grace period 0s, marking application as Failing")))
		})
	})

	Context("When reconciling a SparkApplication with driver pod", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{
						Name:      appName,
						Namespace: appNamespace,
					},
					Spec: v1beta2.SparkApplicationSpec{
						MainApplicationFile: ptr.To("local:///dummy.jar"),
					},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())

				app.Status.AppState.State = v1beta2.ApplicationStateSubmitted
				driverPod := createDriverPod(appName, appNamespace)
				Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
				app.Status.DriverInfo.PodName = driverPod.Name
				Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting the created test SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			By("Deleting the driver pod")
			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())
		})

		It("When reconciling a submitted SparkApplication when driver pod exists", func() {
			By("Reconciling the created test SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				nil,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, DriverPodCreationGracePeriod: 0 * time.Second},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStateSubmitted))
		})
	})

	Context("When reconciling a new SparkApplication with a default service account", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{
						Name:      appName,
						Namespace: appNamespace,
					},
					Spec: v1beta2.SparkApplicationSpec{
						MainApplicationFile: ptr.To("local:///dummy.jar"),
					},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())

				app.Status.AppState.State = v1beta2.ApplicationStateNew
				Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting the created test SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("Should submit with the default service account without mutating the SparkApplication", func() {
			By("Reconciling the created test SparkApplication")
			submitter := &recordingSubmitter{}
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				submitter,
				sparkapplication.Options{Namespaces: []string{appNamespace}, DefaultServiceAccount: "spark-operator-spark"},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			Expect(submitter.submitted).NotTo(BeNil())
			Expect(submitter.submitted.Spec.Driver.ServiceAccount).To(HaveValue(Equal("spark-operator-spark")))

			By("Checking the fallback is not written back to the SparkApplication")
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(app.Spec.Driver.ServiceAccount).To(BeNil())
		})

		It("Should not set a driver service account when no default is configured", func() {
			By("Reconciling the created test SparkApplication")
			submitter := &recordingSubmitter{}
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				submitter,
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			Expect(submitter.submitted).NotTo(BeNil())
			Expect(submitter.submitted.Spec.Driver.ServiceAccount).To(BeNil())
		})

		It("Should not apply the default service account when the driver pod template specifies one", func() {
			By("Setting a service account in the driver pod template")
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			app.Spec.Driver.Template = &corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					ServiceAccountName: "template-service-account",
				},
			}
			Expect(k8sClient.Update(ctx, app)).To(Succeed())

			By("Reconciling the created test SparkApplication")
			submitter := &recordingSubmitter{}
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				submitter,
				sparkapplication.Options{Namespaces: []string{appNamespace}, DefaultServiceAccount: "spark-operator-spark"},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(submitter.submitted).NotTo(BeNil())
			Expect(submitter.submitted.Spec.Driver.ServiceAccount).To(BeNil())
			Expect(submitter.submitted.Spec.Driver.Template.Spec.ServiceAccountName).To(Equal("template-service-account"))
		})
	})

	Context("When creating a SparkApplication in client mode", func() {
		ctx := context.Background()

		It("Should be rejected by the API server because only cluster mode is supported", func() {
			app := &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{Name: "test-client-mode", Namespace: "default"},
				Spec: v1beta2.SparkApplicationSpec{
					Mode:                v1beta2.DeployModeClient,
					MainApplicationFile: ptr.To("local:///dummy.jar"),
				},
			}
			v1beta2.SetSparkApplicationDefaults(app)

			err := k8sClient.Create(ctx, app)
			Expect(errors.IsInvalid(err)).To(BeTrue(), "expected an Invalid error, got %v", err)
			Expect(err.Error()).To(ContainSubstring("spec.mode"))
		})
	})

	Context("When reconciling a completed SparkApplication", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{
						Name:      appName,
						Namespace: appNamespace,
						Labels: map[string]string{
							common.LabelSparkAppName: app.Name,
						},
					},
					Spec: v1beta2.SparkApplicationSpec{
						MainApplicationFile: ptr.To("local:///dummy.jar"),
					},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())

				app.Status.AppState.State = v1beta2.ApplicationStateCompleted
				Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting the created test SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("Should successfully reconcile a completed SparkApplication", func() {
			By("Reconciling the created test SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				nil,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())
		})

		It("Should requeue without an error when the status update conflicts", func() {
			By("Taking the version that the informer cache still serves")
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			app.Status.ExecutorState = map[string]v1beta2.ExecutorState{"test-exec1": v1beta2.ExecutorStateRunning}
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
			stale := app.DeepCopy()

			By("Writing a newer version that the cache has not observed yet")
			app.Status.SparkApplicationID = "spark-test"
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

			base, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
			Expect(err).NotTo(HaveOccurred())
			staleClient := interceptor.NewClient(base, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if cached, ok := obj.(*v1beta2.SparkApplication); ok && k == key {
						stale.DeepCopyInto(cached)
						return nil
					}
					return c.Get(ctx, k, obj, opts...)
				},
			})
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				staleClient,
				nil,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(time.Second))

			By("Reconciling again once the cache has caught up")
			reconciler = sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				nil,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			result, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())

			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(app.Status.ExecutorState).To(HaveKeyWithValue("test-exec1", v1beta2.ExecutorStateCompleted))
			Expect(app.Status.SparkApplicationID).To(Equal("spark-test"))
		})
	})

	Context("When reconciling a completed expired SparkApplication", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{
						Name:      appName,
						Namespace: appNamespace,
					},
					Spec: v1beta2.SparkApplicationSpec{
						MainApplicationFile: ptr.To("local:///dummy.jar"),
					},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())

				app.Status.AppState.State = v1beta2.ApplicationStateCompleted
				Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(errors.IsNotFound(k8sClient.Get(ctx, key, app))).To(BeTrue())
		})

		It("Should delete expired SparkApplication", func() {
			By("Set TimeToLiveSeconds and make the SparkApplication expired")
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			app.Spec.TimeToLiveSeconds = ptr.To[int64](60)
			Expect(k8sClient.Update(ctx, app)).To(Succeed())
			app.Status.TerminationTime = metav1.NewTime(time.Now().Add(-2 * time.Minute))
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

			By("Reconciling the expired SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				nil,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())
		})
	})

	Context("When reconciling a terminated SparkApplication with the operator default TTL", func() {
		ctx := context.Background()
		appName := "test-default-ttl"
		appNamespace := "default"
		key := types.NamespacedName{Name: appName, Namespace: appNamespace}

		BeforeEach(func() {
			// Create the SparkApplication if it does not already exist.
			app := &v1beta2.SparkApplication{}
			err := k8sClient.Get(ctx, key, app)
			if errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{Name: appName, Namespace: appNamespace},
					Spec: v1beta2.SparkApplicationSpec{
						MainApplicationFile: ptr.To("local:///dummy.jar"),
					},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())
			} else {
				Expect(err).NotTo(HaveOccurred())
			}

			// Unconditionally drive the app into a terminated state whose TTL has already
			// elapsed, so the precondition holds regardless of any pre-existing object.
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			app.Status.AppState.State = v1beta2.ApplicationStateCompleted
			app.Status.TerminationTime = metav1.NewTime(time.Now().Add(-2 * time.Minute))
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(errors.IsNotFound(k8sClient.Get(ctx, key, app))).To(BeTrue())
		})

		It("Should delete a terminated app past the operator default TTL when it has no spec TTL", func() {
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				nil,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, DefaultTimeToLiveSeconds: 60},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())
		})
	})

	Context("When reconciling a terminated SparkApplication that has not yet outlived the operator default TTL", func() {
		ctx := context.Background()
		appName := "test-default-ttl-not-expired"
		appNamespace := "default"
		key := types.NamespacedName{Name: appName, Namespace: appNamespace}

		BeforeEach(func() {
			// Create the SparkApplication if it does not already exist.
			app := &v1beta2.SparkApplication{}
			err := k8sClient.Get(ctx, key, app)
			if errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{Name: appName, Namespace: appNamespace},
					Spec: v1beta2.SparkApplicationSpec{
						MainApplicationFile: ptr.To("local:///dummy.jar"),
					},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())
			} else {
				Expect(err).NotTo(HaveOccurred())
			}

			// Terminate the app only 30s ago so it has not yet outlived a 60s default TTL.
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			app.Status.AppState.State = v1beta2.ApplicationStateCompleted
			app.Status.TerminationTime = metav1.NewTime(time.Now().Add(-30 * time.Second))
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err == nil {
				Expect(k8sClient.Delete(ctx, app)).To(Succeed())
			}
		})

		It("Should not delete the app and should requeue it for later deletion using the effective TTL", func() {
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				nil,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, DefaultTimeToLiveSeconds: 60},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			// The app has not yet expired, so it must be requeued (not deleted immediately)
			// after roughly the remaining TTL (60s TTL - ~30s survived).
			Expect(result.RequeueAfter).To(BeNumerically(">", time.Duration(0)))
			Expect(result.RequeueAfter).To(BeNumerically("<=", 30*time.Second))

			// The app must still exist.
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
		})
	})

	Context("When reconciling a terminated SparkApplication with the operator default TTL disabled by a zero value", func() {
		ctx := context.Background()
		appName := "test-default-ttl-zero"
		appNamespace := "default"
		key := types.NamespacedName{Name: appName, Namespace: appNamespace}

		BeforeEach(func() {
			// Create the SparkApplication if it does not already exist.
			app := &v1beta2.SparkApplication{}
			err := k8sClient.Get(ctx, key, app)
			if errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{Name: appName, Namespace: appNamespace},
					Spec: v1beta2.SparkApplicationSpec{
						MainApplicationFile: ptr.To("local:///dummy.jar"),
					},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())
			} else {
				Expect(err).NotTo(HaveOccurred())
			}

			// Terminate the app well in the past; a zero default TTL must still leave it alone.
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			app.Status.AppState.State = v1beta2.ApplicationStateCompleted
			app.Status.TerminationTime = metav1.NewTime(time.Now().Add(-2 * time.Minute))
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err == nil {
				Expect(k8sClient.Delete(ctx, app)).To(Succeed())
			}
		})

		It("Should not delete or requeue the app when the normalized default TTL is zero", func() {
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				nil,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, DefaultTimeToLiveSeconds: 0},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			// A zero default TTL disables the feature: no default is applied, so the app is
			// neither deleted nor requeued for later deletion.
			Expect(result.RequeueAfter).To(Equal(time.Duration(0)))

			// The app must still exist.
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
		})
	})

	Context("When reconciling a failed SparkApplication", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{
						Name:      appName,
						Namespace: appNamespace,
					},
					Spec: v1beta2.SparkApplicationSpec{
						MainApplicationFile: ptr.To("local:///dummy.jar"),
					},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())

				app.Status.AppState.State = v1beta2.ApplicationStateFailed
				Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting the created test SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("Should successfully reconcile a failed SparkApplication", func() {
			By("Reconciling the created test SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				nil,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())
		})
	})

	Context("When reconciling a failed expired SparkApplication", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{
						Name:      appName,
						Namespace: appNamespace,
					},
					Spec: v1beta2.SparkApplicationSpec{
						MainApplicationFile: ptr.To("local:///dummy.jar"),
					},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())

				app.Status.AppState.State = v1beta2.ApplicationStateFailed
				Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(errors.IsNotFound(k8sClient.Get(ctx, key, app))).To(BeTrue())
		})

		It("Should delete expired SparkApplication", func() {
			By("Set TimeToLiveSeconds and make the SparkApplication expired")
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			app.Spec.TimeToLiveSeconds = ptr.To[int64](60)
			Expect(k8sClient.Update(ctx, app)).To(Succeed())
			app.Status.TerminationTime = metav1.NewTime(time.Now().Add(-2 * time.Minute))
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

			By("Reconciling the expired SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				nil,
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())
		})
	})

	Context("When reconciling a running SparkApplication", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{
						Name:      appName,
						Namespace: appNamespace,
					},
					Spec: v1beta2.SparkApplicationSpec{
						MainApplicationFile: ptr.To("local:///dummy.jar"),
					},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())
			}
			driverPod := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
			driverPod.Status.Phase = corev1.PodRunning
			Expect(k8sClient.Status().Update(ctx, driverPod)).To(Succeed())

			app.Status.DriverInfo.PodName = driverPod.Name
			app.Status.AppState.State = v1beta2.ApplicationStateRunning
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

			executorPod1 := createExecutorPod(appName, appNamespace, 1)
			Expect(k8sClient.Create(ctx, executorPod1)).To(Succeed())
			executorPod1.Status.Phase = corev1.PodRunning
			Expect(k8sClient.Status().Update(ctx, executorPod1)).To(Succeed())

			executorPod2 := createExecutorPod(appName, appNamespace, 2)
			Expect(k8sClient.Create(ctx, executorPod2)).To(Succeed())
			executorPod2.Status.Phase = corev1.PodRunning
			Expect(k8sClient.Status().Update(ctx, executorPod2)).To(Succeed())
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting the created test SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			By("Deleting the driver pod")
			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())

			By("Deleting the executor pods")
			executorPod1 := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, getExecutorNamespacedName(appName, appNamespace, 1), executorPod1)).To(Succeed())
			Expect(k8sClient.Delete(ctx, executorPod1)).To(Succeed())
			executorPod2 := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, getExecutorNamespacedName(appName, appNamespace, 2), executorPod2)).To(Succeed())
			Expect(k8sClient.Delete(ctx, executorPod2)).To(Succeed())
		})

		It("Should add the executors to the SparkApplication", func() {
			By("Reconciling the running SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 10},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
			Expect(app.Status.ExecutorState).To(HaveLen(2))
		})

		It("Should only add 1 executor to the SparkApplication", func() {
			By("Reconciling the running SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 1},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
			Expect(app.Status.ExecutorState).To(HaveLen(1))
		})

		It("Should not update the status when nothing has changed", func() {
			base, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
			Expect(err).NotTo(HaveOccurred())
			statusUpdates := 0
			countingClient := interceptor.NewClient(base, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					statusUpdates++
					return c.SubResource(subResourceName).Update(ctx, obj, opts...)
				},
			})
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				countingClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 10},
			)

			By("Recording the executors on the first reconcile")
			_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(statusUpdates).To(Equal(1))

			By("Reconciling again with no pod changes")
			_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(statusUpdates).To(Equal(1))
		})
	})

	Context("When reconciling a running SparkApplication whose driver completed after its executor pods were deleted", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}
		executorName := getExecutorNamespacedName(appName, appNamespace, 1).Name

		BeforeEach(func() {
			By("Creating a test SparkApplication")
			app := &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      appName,
					Namespace: appNamespace,
				},
				Spec: v1beta2.SparkApplicationSpec{
					MainApplicationFile: ptr.To("local:///dummy.jar"),
				},
			}
			v1beta2.SetSparkApplicationDefaults(app)
			Expect(k8sClient.Create(ctx, app)).To(Succeed())

			By("Creating a driver pod that completed successfully")
			driverPod := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
			driverPod.Status.Phase = corev1.PodSucceeded
			Expect(k8sClient.Status().Update(ctx, driverPod)).To(Succeed())

			// The executor was seen running, but its pod is already gone, as happens
			// when the driver deletes its executors on shutdown.
			app.Status.DriverInfo.PodName = driverPod.Name
			app.Status.AppState.State = v1beta2.ApplicationStateRunning
			app.Status.ExecutorState = map[string]v1beta2.ExecutorState{
				executorName: v1beta2.ExecutorStateRunning,
			}
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting the created test SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			By("Deleting the driver pod")
			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())
		})

		It("Should mark the missing executor as completed", func() {
			By("Reconciling the running SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 10},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStateSucceeding))
			Expect(app.Status.ExecutorState).To(HaveKeyWithValue(executorName, v1beta2.ExecutorStateCompleted))
		})
	})

	Context("When the live executor count is below the cap but executor IDs exceed it", func() {
		ctx := context.Background()
		appName := "test-high-id"
		appNamespace := "default"
		key := types.NamespacedName{Name: appName, Namespace: appNamespace}
		lowID := 1
		highID := 5

		BeforeEach(func() {
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{Name: appName, Namespace: appNamespace},
					Spec:       v1beta2.SparkApplicationSpec{MainApplicationFile: ptr.To("local:///dummy.jar")},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())
			}
			driverPod := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
			driverPod.Status.Phase = corev1.PodRunning
			Expect(k8sClient.Status().Update(ctx, driverPod)).To(Succeed())

			app.Status.DriverInfo.PodName = driverPod.Name
			app.Status.AppState.State = v1beta2.ApplicationStateRunning
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

			for _, id := range []int{lowID, highID} {
				pod := createExecutorPod(appName, appNamespace, id)
				Expect(k8sClient.Create(ctx, pod)).To(Succeed())
				pod.Status.Phase = corev1.PodRunning
				Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())

			for _, id := range []int{lowID, highID} {
				pod := &corev1.Pod{}
				Expect(k8sClient.Get(ctx, getExecutorNamespacedName(appName, appNamespace, id), pod)).To(Succeed())
				Expect(k8sClient.Delete(ctx, pod)).To(Succeed())
			}
		})

		It("Should track every live executor", func() {
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				record.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 3},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.Requeue).To(BeFalse())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
			Expect(app.Status.ExecutorState).To(HaveLen(2))
			Expect(app.Status.ExecutorState).To(HaveKey(getExecutorNamespacedName(appName, appNamespace, highID).Name))
			Expect(app.Status.ExecutorState[getExecutorNamespacedName(appName, appNamespace, highID).Name]).To(Equal(v1beta2.ExecutorStateRunning))
		})
	})

	Context("When executors churn and are replaced with higher IDs", func() {
		ctx := context.Background()
		appName := "test-churn"
		appNamespace := "default"
		key := types.NamespacedName{Name: appName, Namespace: appNamespace}
		initialIDs := []int{1, 2, 3, 4}
		replacementIDs := []int{5, 6, 7, 8}

		BeforeEach(func() {
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{Name: appName, Namespace: appNamespace},
					Spec:       v1beta2.SparkApplicationSpec{MainApplicationFile: ptr.To("local:///dummy.jar")},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())
			}
			driverPod := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
			driverPod.Status.Phase = corev1.PodRunning
			Expect(k8sClient.Status().Update(ctx, driverPod)).To(Succeed())

			app.Status.DriverInfo.PodName = driverPod.Name
			app.Status.AppState.State = v1beta2.ApplicationStateRunning
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())

			podList := &corev1.PodList{}
			Expect(k8sClient.List(ctx, podList, &client.ListOptions{Namespace: appNamespace})).To(Succeed())
			for i := range podList.Items {
				pod := &podList.Items[i]
				if util.IsExecutorPod(pod) && pod.Labels[common.LabelSparkAppName] == appName {
					Expect(k8sClient.Delete(ctx, pod)).To(Succeed())
				}
			}
		})

		It("Should report replacement executors as Running after the original executors are deleted", func() {
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				record.NewFakeRecorder(10),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 10},
			)

			By("Spawning the initial executor pods")
			for _, id := range initialIDs {
				pod := createExecutorPod(appName, appNamespace, id)
				Expect(k8sClient.Create(ctx, pod)).To(Succeed())
				pod.Status.Phase = corev1.PodRunning
				Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
			}

			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			By("Deleting the initial executor pods")
			for _, id := range initialIDs {
				pod := &corev1.Pod{}
				Expect(k8sClient.Get(ctx, getExecutorNamespacedName(appName, appNamespace, id), pod)).To(Succeed())
				Expect(k8sClient.Delete(ctx, pod)).To(Succeed())
			}

			By("Spawning replacement executor pods with higher IDs")
			for _, id := range replacementIDs {
				pod := createExecutorPod(appName, appNamespace, id)
				Expect(k8sClient.Create(ctx, pod)).To(Succeed())
				pod.Status.Phase = corev1.PodRunning
				Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
			}

			_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())

			runningCount := 0
			for _, state := range app.Status.ExecutorState {
				if state == v1beta2.ExecutorStateRunning {
					runningCount++
				}
			}
			Expect(runningCount).To(Equal(len(replacementIDs)))

			for _, id := range replacementIDs {
				name := getExecutorNamespacedName(appName, appNamespace, id).Name
				Expect(app.Status.ExecutorState).To(HaveKeyWithValue(name, v1beta2.ExecutorStateRunning))
			}
		})

		It("Should evict stale entries and track replacements up to the cap when churn exceeds it", func() {
			capacity := 3
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				record.NewFakeRecorder(20),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: capacity},
			)

			By("Spawning the initial executor pods")
			for _, id := range initialIDs {
				pod := createExecutorPod(appName, appNamespace, id)
				Expect(k8sClient.Create(ctx, pod)).To(Succeed())
				pod.Status.Phase = corev1.PodRunning
				Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
			}

			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			By("Deleting the initial executor pods")
			for _, id := range initialIDs {
				pod := &corev1.Pod{}
				Expect(k8sClient.Get(ctx, getExecutorNamespacedName(appName, appNamespace, id), pod)).To(Succeed())
				Expect(k8sClient.Delete(ctx, pod)).To(Succeed())
			}

			By("Spawning replacement executor pods with higher IDs")
			for _, id := range replacementIDs {
				pod := createExecutorPod(appName, appNamespace, id)
				Expect(k8sClient.Create(ctx, pod)).To(Succeed())
				pod.Status.Phase = corev1.PodRunning
				Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
			}

			_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())

			// Cap is exceeded by stale entries plus 4 live replacements. The
			// terminated pass evicts the 3 stale UNKNOWN entries (IDs 1, 2, 3)
			// first, freeing space for 3 of the 4 replacements. The drop-newest
			// live policy then drops the highest-ID live entry (ID 8), keeping
			// IDs 5, 6, 7.
			Expect(app.Status.ExecutorState).To(HaveLen(capacity))
			for _, id := range initialIDs {
				name := getExecutorNamespacedName(appName, appNamespace, id).Name
				Expect(app.Status.ExecutorState).NotTo(HaveKey(name))
			}
			for _, id := range replacementIDs[:capacity] {
				name := getExecutorNamespacedName(appName, appNamespace, id).Name
				Expect(app.Status.ExecutorState).To(HaveKeyWithValue(name, v1beta2.ExecutorStateRunning))
			}
			for _, id := range replacementIDs[capacity:] {
				name := getExecutorNamespacedName(appName, appNamespace, id).Name
				Expect(app.Status.ExecutorState).NotTo(HaveKey(name))
			}
		})
	})

	Context("When the live executor count exceeds the cap", func() {
		ctx := context.Background()
		appName := "test-all-live"
		appNamespace := "default"
		key := types.NamespacedName{Name: appName, Namespace: appNamespace}
		liveIDs := []int{1, 2, 3, 4, 5}
		capacity := 3

		BeforeEach(func() {
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{Name: appName, Namespace: appNamespace},
					Spec:       v1beta2.SparkApplicationSpec{MainApplicationFile: ptr.To("local:///dummy.jar")},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())
			}
			driverPod := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
			driverPod.Status.Phase = corev1.PodRunning
			Expect(k8sClient.Status().Update(ctx, driverPod)).To(Succeed())

			app.Status.DriverInfo.PodName = driverPod.Name
			app.Status.AppState.State = v1beta2.ApplicationStateRunning
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

			for _, id := range liveIDs {
				pod := createExecutorPod(appName, appNamespace, id)
				Expect(k8sClient.Create(ctx, pod)).To(Succeed())
				pod.Status.Phase = corev1.PodRunning
				Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())

			for _, id := range liveIDs {
				pod := &corev1.Pod{}
				Expect(k8sClient.Get(ctx, getExecutorNamespacedName(appName, appNamespace, id), pod)).To(Succeed())
				Expect(k8sClient.Delete(ctx, pod)).To(Succeed())
			}
		})

		It("Should drop the newest live executors and keep the oldest within the cap", func() {
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				record.NewFakeRecorder(10),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: capacity},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())

			Expect(app.Status.ExecutorState).To(HaveLen(capacity))
			for _, id := range liveIDs[:capacity] {
				name := getExecutorNamespacedName(appName, appNamespace, id).Name
				Expect(app.Status.ExecutorState).To(HaveKeyWithValue(name, v1beta2.ExecutorStateRunning))
			}
			for _, id := range liveIDs[capacity:] {
				name := getExecutorNamespacedName(appName, appNamespace, id).Name
				Expect(app.Status.ExecutorState).NotTo(HaveKey(name))
			}
		})
	})

	Context("When MaxTrackedExecutorPerApp is zero (no cap)", func() {
		ctx := context.Background()
		appName := "test-no-cap"
		appNamespace := "default"
		key := types.NamespacedName{Name: appName, Namespace: appNamespace}
		liveIDs := []int{1, 2, 3, 4, 5}

		BeforeEach(func() {
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{Name: appName, Namespace: appNamespace},
					Spec:       v1beta2.SparkApplicationSpec{MainApplicationFile: ptr.To("local:///dummy.jar")},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())
			}
			driverPod := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
			driverPod.Status.Phase = corev1.PodRunning
			Expect(k8sClient.Status().Update(ctx, driverPod)).To(Succeed())

			app.Status.DriverInfo.PodName = driverPod.Name
			app.Status.AppState.State = v1beta2.ApplicationStateRunning
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

			for _, id := range liveIDs {
				pod := createExecutorPod(appName, appNamespace, id)
				Expect(k8sClient.Create(ctx, pod)).To(Succeed())
				pod.Status.Phase = corev1.PodRunning
				Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())

			for _, id := range liveIDs {
				pod := &corev1.Pod{}
				Expect(k8sClient.Get(ctx, getExecutorNamespacedName(appName, appNamespace, id), pod)).To(Succeed())
				Expect(k8sClient.Delete(ctx, pod)).To(Succeed())
			}
		})

		It("Should not evict any executor when the cap is non-positive", func() {
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				record.NewFakeRecorder(10),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 0},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
			Expect(app.Status.ExecutorState).To(HaveLen(len(liveIDs)))
			for _, id := range liveIDs {
				name := getExecutorNamespacedName(appName, appNamespace, id).Name
				Expect(app.Status.ExecutorState).To(HaveKeyWithValue(name, v1beta2.ExecutorStateRunning))
			}
		})
	})

	Context("When the executor state map mixes COMPLETED, FAILED, UNKNOWN, and live entries", func() {
		ctx := context.Background()
		appName := "test-mixed"
		appNamespace := "default"
		key := types.NamespacedName{Name: appName, Namespace: appNamespace}
		seededStates := map[int]v1beta2.ExecutorState{
			1: v1beta2.ExecutorStateCompleted,
			2: v1beta2.ExecutorStateFailed,
			3: v1beta2.ExecutorStateUnknown,
			4: v1beta2.ExecutorStateCompleted,
		}
		liveIDs := []int{100, 101, 102}
		capacity := 5

		BeforeEach(func() {
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{Name: appName, Namespace: appNamespace},
					Spec:       v1beta2.SparkApplicationSpec{MainApplicationFile: ptr.To("local:///dummy.jar")},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())
			}
			driverPod := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
			driverPod.Status.Phase = corev1.PodRunning
			Expect(k8sClient.Status().Update(ctx, driverPod)).To(Succeed())

			app.Status.DriverInfo.PodName = driverPod.Name
			app.Status.AppState.State = v1beta2.ApplicationStateRunning
			app.Status.ExecutorState = map[string]v1beta2.ExecutorState{}
			for id, state := range seededStates {
				app.Status.ExecutorState[getExecutorNamespacedName(appName, appNamespace, id).Name] = state
			}
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

			for _, id := range liveIDs {
				pod := createExecutorPod(appName, appNamespace, id)
				Expect(k8sClient.Create(ctx, pod)).To(Succeed())
				pod.Status.Phase = corev1.PodRunning
				Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
			}
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())

			for _, id := range liveIDs {
				pod := &corev1.Pod{}
				Expect(k8sClient.Get(ctx, getExecutorNamespacedName(appName, appNamespace, id), pod)).To(Succeed())
				Expect(k8sClient.Delete(ctx, pod)).To(Succeed())
			}
		})

		It("Should evict the oldest non-live entries first regardless of which terminal state they hold", func() {
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				record.NewFakeRecorder(10),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: capacity},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())

			Expect(app.Status.ExecutorState).To(HaveLen(capacity))
			for _, id := range liveIDs {
				name := getExecutorNamespacedName(appName, appNamespace, id).Name
				Expect(app.Status.ExecutorState).To(HaveKeyWithValue(name, v1beta2.ExecutorStateRunning))
			}
			Expect(app.Status.ExecutorState).NotTo(HaveKey(getExecutorNamespacedName(appName, appNamespace, 1).Name))
			Expect(app.Status.ExecutorState).NotTo(HaveKey(getExecutorNamespacedName(appName, appNamespace, 2).Name))
			Expect(app.Status.ExecutorState).To(HaveKeyWithValue(getExecutorNamespacedName(appName, appNamespace, 3).Name, v1beta2.ExecutorStateUnknown))
			Expect(app.Status.ExecutorState).To(HaveKeyWithValue(getExecutorNamespacedName(appName, appNamespace, 4).Name, v1beta2.ExecutorStateCompleted))
		})
	})

	Context("When evicted executors share the same parsed ID", func() {
		ctx := context.Background()
		appName := "test-tie"
		appNamespace := "default"
		key := types.NamespacedName{Name: appName, Namespace: appNamespace}
		// All three names parse to the same executor ID (7) but differ by
		// prefix, so eviction order is decided solely by the name tie-breaker.
		tiedNames := []string{"test-tie-a-exec7", "test-tie-m-exec7", "test-tie-z-exec7"}

		BeforeEach(func() {
			app := &v1beta2.SparkApplication{}
			if err := k8sClient.Get(ctx, key, app); err != nil && errors.IsNotFound(err) {
				app = &v1beta2.SparkApplication{
					ObjectMeta: metav1.ObjectMeta{Name: appName, Namespace: appNamespace},
					Spec:       v1beta2.SparkApplicationSpec{MainApplicationFile: ptr.To("local:///dummy.jar")},
				}
				v1beta2.SetSparkApplicationDefaults(app)
				Expect(k8sClient.Create(ctx, app)).To(Succeed())
			}
			driverPod := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
			driverPod.Status.Phase = corev1.PodRunning
			Expect(k8sClient.Status().Update(ctx, driverPod)).To(Succeed())

			app.Status.DriverInfo.PodName = driverPod.Name
			app.Status.AppState.State = v1beta2.ApplicationStateRunning
			app.Status.ExecutorState = map[string]v1beta2.ExecutorState{}
			for _, name := range tiedNames {
				app.Status.ExecutorState[name] = v1beta2.ExecutorStateCompleted
			}
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
			Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())
		})

		It("Should break ID ties deterministically by name when evicting", func() {
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				record.NewFakeRecorder(10),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 2},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())

			// Terminated entries sort ascending by (id, name) and are evicted
			// from the front, so the lexicographically smallest name is dropped
			// and the larger two are retained. Without the name tie-breaker this
			// outcome would depend on random map iteration order.
			Expect(app.Status.ExecutorState).To(HaveLen(2))
			Expect(app.Status.ExecutorState).NotTo(HaveKey("test-tie-a-exec7"))
			Expect(app.Status.ExecutorState).To(HaveKey("test-tie-m-exec7"))
			Expect(app.Status.ExecutorState).To(HaveKey("test-tie-z-exec7"))
		})
	})

	Context("When reconciling a succeeding SparkApplication with Always retry policy", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a SparkApplication with Always restart policy")
			app := &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      appName,
					Namespace: appNamespace,
				},
				Spec: v1beta2.SparkApplicationSpec{
					MainApplicationFile: ptr.To("local:///dummy.jar"),
					RestartPolicy: v1beta2.RestartPolicy{
						Type: v1beta2.RestartPolicyAlways,
					},
				},
			}
			v1beta2.SetSparkApplicationDefaults(app)
			Expect(k8sClient.Create(ctx, app)).Should(Succeed())

			By("Creating a driver pod with Succeeded phase")
			driver := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, driver)).Should(Succeed())
			driver.Status.Phase = corev1.PodSucceeded
			Expect(k8sClient.Status().Update(ctx, driver)).Should(Succeed())

			By("Creating a executor pod with Succeeded phase")
			executor := createExecutorPod(appName, appNamespace, 1)
			Expect(k8sClient.Create(ctx, executor)).To(Succeed())
			executor.Status.Phase = corev1.PodSucceeded
			Expect(k8sClient.Status().Update(ctx, executor)).To(Succeed())

			By("Updating the SparkApplication state to Succeeding")
			now := time.Now()
			app.Status.SparkApplicationID = "test-app-id"
			app.Status.SubmissionAttempts = 1
			app.Status.LastSubmissionAttemptTime = metav1.NewTime(now.Add(-5 * time.Minute))
			app.Status.ExecutionAttempts = 1
			app.Status.TerminationTime = metav1.NewTime(now.Add(-30 * time.Second))
			app.Status.AppState.State = v1beta2.ApplicationStateSucceeding
			app.Status.DriverInfo.PodName = driver.Name
			app.Status.ExecutorState = map[string]v1beta2.ExecutorState{
				executor.Name: util.GetExecutorState(executor),
			}
			Expect(k8sClient.Status().Update(ctx, app)).Should(Succeed())
		})

		AfterEach(func() {
			By("Deleting the test SparkApplication")
			app := &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      appName,
					Namespace: appNamespace,
				},
			}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, app))).Should(Succeed())

			By("Deleting the driver pod")
			driverKey := getDriverNamespacedName(appName, appNamespace)
			driver := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      driverKey.Name,
					Namespace: driverKey.Namespace,
				},
			}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, driver))).Should(Succeed())

			By("Deleting the executor pods")
			executorKey := getExecutorNamespacedName(appName, appNamespace, 1)
			executor := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      executorKey.Name,
					Namespace: executorKey.Namespace,
				},
			}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, executor))).Should(Succeed())
		})

		It("Should reset SparkApplication status when transitioning to PendingRerun", func() {
			By("Reconciling the failing SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			By("Checking whether the SparkApplication status has been reset")
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
			Expect(app.Status.SparkApplicationID).To(BeEmpty())
			Expect(app.Status.TerminationTime).To(BeZero())
			Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStatePendingRerun))
			Expect(app.Status.AppState.ErrorMessage).To(BeEmpty())
			Expect(app.Status.DriverInfo).To(BeZero())
			Expect(app.Status.ExecutorState).To(BeEmpty())
		})

		It("Should delete existing driver and executor pods when transitioning to PendingRerun", func() {
			By("Reconciling the failing SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			By("Checking whether the driver pod has been deleted")
			driverKey := getDriverNamespacedName(appName, appNamespace)
			driverPod := &corev1.Pod{}
			Expect(errors.IsNotFound(k8sClient.Get(ctx, driverKey, driverPod))).To(BeTrue())

			By("Checking whether the executor pods has been deleted")
			executorKey := getDriverNamespacedName(appName, appNamespace)
			executorPod := &corev1.Pod{}
			Expect(errors.IsNotFound(k8sClient.Get(ctx, executorKey, executorPod))).To(BeTrue())
		})
	})

	Context("When reconciling a failing SparkApplication which should retry", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		BeforeEach(func() {
			By("Creating a SparkApplication with OnFailure restart policy")
			app := &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      appName,
					Namespace: appNamespace,
				},
				Spec: v1beta2.SparkApplicationSpec{
					MainApplicationFile: ptr.To("local:///dummy.jar"),
					RestartPolicy: v1beta2.RestartPolicy{
						Type:                   v1beta2.RestartPolicyOnFailure,
						OnFailureRetries:       ptr.To[int32](3),
						OnFailureRetryInterval: ptr.To[int64](10),
					},
				},
			}
			v1beta2.SetSparkApplicationDefaults(app)
			Expect(k8sClient.Create(ctx, app)).Should(Succeed())

			By("Creating a driver pod with Failed phase")
			driver := createDriverPod(appName, appNamespace)
			Expect(k8sClient.Create(ctx, driver)).Should(Succeed())
			driver.Status.Phase = corev1.PodFailed
			Expect(k8sClient.Status().Update(ctx, driver)).Should(Succeed())

			By("Creating a executor pod with Failed phase")
			executor := createExecutorPod(appName, appNamespace, 1)
			Expect(k8sClient.Create(ctx, executor)).To(Succeed())
			executor.Status.Phase = corev1.PodFailed
			Expect(k8sClient.Status().Update(ctx, executor)).To(Succeed())

			By("Updating the SparkApplication state to Failing")
			now := time.Now()
			app.Status.SparkApplicationID = "test-app-id"
			app.Status.SubmissionAttempts = 1
			app.Status.LastSubmissionAttemptTime = metav1.NewTime(now.Add(-5 * time.Minute))
			app.Status.ExecutionAttempts = 1
			app.Status.TerminationTime = metav1.NewTime(now.Add(-30 * time.Second))
			app.Status.AppState.State = v1beta2.ApplicationStateFailing
			app.Status.AppState.ErrorMessage = "Driver pod failed"
			app.Status.DriverInfo.PodName = driver.Name
			app.Status.ExecutorState = map[string]v1beta2.ExecutorState{
				executor.Name: util.GetExecutorState(executor),
			}
			Expect(k8sClient.Status().Update(ctx, app)).Should(Succeed())
		})

		AfterEach(func() {
			By("Deleting the test SparkApplication")
			app := &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      appName,
					Namespace: appNamespace,
				},
			}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, app))).Should(Succeed())

			By("Deleting the driver pod")
			driverKey := getDriverNamespacedName(appName, appNamespace)
			driver := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      driverKey.Name,
					Namespace: driverKey.Namespace,
				},
			}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, driver))).Should(Succeed())

			By("Deleting the executor pods")
			executorKey := getExecutorNamespacedName(appName, appNamespace, 1)
			executor := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      executorKey.Name,
					Namespace: executorKey.Namespace,
				},
			}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, executor))).Should(Succeed())
		})

		It("Should reset SparkApplication status when transitioning to PendingRerun", func() {
			By("Reconciling the failing SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			By("Checking whether the SparkApplication status has been reset")
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
			Expect(app.Status.SparkApplicationID).To(BeEmpty())
			Expect(app.Status.TerminationTime).To(BeZero())
			Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStatePendingRerun))
			Expect(app.Status.AppState.ErrorMessage).To(BeEmpty())
			Expect(app.Status.DriverInfo).To(BeZero())
			Expect(app.Status.ExecutorState).To(BeEmpty())
		})

		It("Should stay in Failing until the retry interval has passed since the end of the run", func() {
			By("Setting the termination time to now")
			app := &v1beta2.SparkApplication{}
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
			app.Status.TerminationTime = metav1.Now()
			Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

			By("Reconciling the failing SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeNumerically("~", 10*time.Second, 2*time.Second))

			By("Checking whether the SparkApplication is still Failing")
			Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
			Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStateFailing))
		})

		It("Should delete existing driver and executor pods when transitioning to PendingRerun", func() {
			By("Reconciling the failing SparkApplication")
			reconciler := sparkapplication.NewReconciler(
				nil,
				k8sClient.Scheme(),
				k8sClient,
				events.NewFakeRecorder(3),
				nil,
				&sparkapplication.SparkSubmitter{},
				sparkapplication.Options{Namespaces: []string{appNamespace}},
			)
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())

			By("Checking whether the driver pod has been deleted")
			driverKey := getDriverNamespacedName(appName, appNamespace)
			driverPod := &corev1.Pod{}
			Expect(errors.IsNotFound(k8sClient.Get(ctx, driverKey, driverPod))).To(BeTrue())

			By("Checking whether the executor pods has been deleted")
			executorKey := getDriverNamespacedName(appName, appNamespace)
			executorPod := &corev1.Pod{}
			Expect(errors.IsNotFound(k8sClient.Get(ctx, executorKey, executorPod))).To(BeTrue())
		})
	})

	Context("Suspend and Resume", func() {
		ctx := context.Background()
		appName := "test"
		appNamespace := "default"
		key := types.NamespacedName{
			Name:      appName,
			Namespace: appNamespace,
		}

		var app *v1beta2.SparkApplication
		BeforeEach(func() {
			app = &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      appName,
					Namespace: appNamespace,
				},
				Spec: v1beta2.SparkApplicationSpec{
					MainApplicationFile: ptr.To("local:///dummy.jar"),
				},
			}
			v1beta2.SetSparkApplicationDefaults(app)
		})

		Context("Suspend", func() {
			When("reconciling a new SparkApplication with Suspend=True", func() {
				BeforeEach(func() {
					app.Spec.Suspend = ptr.To(true)
					Expect(k8sClient.Create(ctx, app)).To(Succeed())
				})
				AfterEach(func() {
					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

					By("Deleting the created test SparkApplication")
					Expect(k8sClient.Delete(ctx, app)).To(Succeed())
				})
				It("should transition to Suspending state", func() {
					By("Reconciling the new SparkApplication with Suspend=true")
					reconciler := sparkapplication.NewReconciler(
						nil,
						k8sClient.Scheme(),
						k8sClient,
						events.NewFakeRecorder(3),
						nil,
						&sparkapplication.SparkSubmitter{},
						sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 10},
					)
					result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(BeZero())

					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
					Expect(app.Status.AppState).To(BeEquivalentTo(v1beta2.ApplicationState{State: v1beta2.ApplicationStateSuspending}))
				})
			})
			When("reconciling a Non-Terminated(e.g. Running) SparkApplication with Suspend=true", func() {
				BeforeEach(func() {
					Expect(k8sClient.Create(ctx, app)).To(Succeed())

					driverPod := createDriverPod(appName, appNamespace)
					Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
					driverPod.Status.Phase = corev1.PodRunning
					Expect(k8sClient.Status().Update(ctx, driverPod)).To(Succeed())

					app.Status.DriverInfo.PodName = driverPod.Name
					app.Status.AppState.State = v1beta2.ApplicationStateRunning
					Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

					executorPod1 := createExecutorPod(appName, appNamespace, 1)
					Expect(k8sClient.Create(ctx, executorPod1)).To(Succeed())
					executorPod1.Status.Phase = corev1.PodRunning
					Expect(k8sClient.Status().Update(ctx, executorPod1)).To(Succeed())

					executorPod2 := createExecutorPod(appName, appNamespace, 2)
					Expect(k8sClient.Create(ctx, executorPod2)).To(Succeed())
					executorPod2.Status.Phase = corev1.PodRunning
					Expect(k8sClient.Status().Update(ctx, executorPod2)).To(Succeed())

					app.Spec.Suspend = ptr.To(true)
					Expect(k8sClient.Update(ctx, app)).To(Succeed())
				})
				AfterEach(func() {
					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

					By("Deleting the created test SparkApplication")
					Expect(k8sClient.Delete(ctx, app)).To(Succeed())

					By("Deleting the driver pod")
					driverPod := &corev1.Pod{}
					Expect(k8sClient.Get(ctx, getDriverNamespacedName(appName, appNamespace), driverPod)).To(Succeed())
					Expect(k8sClient.Delete(ctx, driverPod)).To(Succeed())

					By("Deleting the executor pods")
					executorPod1 := &corev1.Pod{}
					Expect(k8sClient.Get(ctx, getExecutorNamespacedName(appName, appNamespace, 1), executorPod1)).To(Succeed())
					Expect(k8sClient.Delete(ctx, executorPod1)).To(Succeed())
					executorPod2 := &corev1.Pod{}
					Expect(k8sClient.Get(ctx, getExecutorNamespacedName(appName, appNamespace, 2), executorPod2)).To(Succeed())
					Expect(k8sClient.Delete(ctx, executorPod2)).To(Succeed())
				})
				It("should transition to Suspending state", func() {
					By("Reconciling the Running SparkApplication with Suspend=true")
					reconciler := sparkapplication.NewReconciler(
						nil,
						k8sClient.Scheme(),
						k8sClient,
						events.NewFakeRecorder(3),
						nil,
						&sparkapplication.SparkSubmitter{},
						sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 10},
					)
					result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(BeZero())

					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
					Expect(app.Status.AppState).To(BeEquivalentTo(v1beta2.ApplicationState{State: v1beta2.ApplicationStateSuspending}))
				})
			})
			When("reconciling a Terminated(Failed or Completed) SparkApplication with Suspend=true", func() {
				BeforeEach(func() {
					app.Spec.Suspend = ptr.To(true)
					Expect(k8sClient.Create(ctx, app)).To(Succeed())
					app.Status.AppState.State = v1beta2.ApplicationStateFailed
					Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
				})
				AfterEach(func() {
					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

					By("Deleting the created test SparkApplication")
					Expect(k8sClient.Delete(ctx, app)).To(Succeed())
				})
				It("should not change its application state", func() {
					By("Reconciling the terminated SparkApplication with Suspend=true")
					reconciler := sparkapplication.NewReconciler(
						nil,
						k8sClient.Scheme(),
						k8sClient,
						events.NewFakeRecorder(3),
						nil,
						&sparkapplication.SparkSubmitter{},
						sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 10},
					)
					result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(BeZero())

					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
					Expect(app.Status.AppState).To(BeEquivalentTo(v1beta2.ApplicationState{State: v1beta2.ApplicationStateFailed}))
				})
			})
			When("reconciling Resuming SparkApplication with Suspend=true", func() {
				BeforeEach(func() {
					app.Spec.Suspend = ptr.To(true)
					Expect(k8sClient.Create(ctx, app)).To(Succeed())
					app.Status.AppState.State = v1beta2.ApplicationStateResuming
					Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
				})
				AfterEach(func() {
					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

					By("Deleting the created test SparkApplication")
					Expect(k8sClient.Delete(ctx, app)).To(Succeed())
				})
				It("should transition to Suspending state", func() {
					By("Reconciling the Resuming SparkApplication with Suspend=true")
					reconciler := sparkapplication.NewReconciler(
						nil,
						k8sClient.Scheme(),
						k8sClient,
						events.NewFakeRecorder(3),
						nil,
						&sparkapplication.SparkSubmitter{},
						sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 10},
					)
					result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(BeZero())

					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
					Expect(app.Status.AppState).To(BeEquivalentTo(v1beta2.ApplicationState{State: v1beta2.ApplicationStateSuspending}))
				})
			})
			When("reconciling a Suspending SparkApplication with Suspend=true", func() {
				var driverPod *corev1.Pod
				BeforeEach(func() {
					app.Spec.Suspend = ptr.To(true)
					Expect(k8sClient.Create(ctx, app)).To(Succeed())

					driverPod = createDriverPod(appName, appNamespace)
					Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
					driverPod.Status.Phase = corev1.PodRunning
					Expect(k8sClient.Status().Update(ctx, driverPod)).To(Succeed())

					app.Status.DriverInfo.PodName = driverPod.Name
					Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

					app.Status.AppState.State = v1beta2.ApplicationStateSuspending
					app.Status.TerminationTime = metav1.Now()
					Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
				})
				AfterEach(func() {
					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

					By("Deleting the created test SparkApplication")
					Expect(k8sClient.Delete(ctx, app)).To(Succeed())
				})
				It("should delete dependent spark resources and transition to Suspended app state", func() {
					By("Reconciling the Suspending SparkApplication with Suspend=true")
					reconciler := sparkapplication.NewReconciler(
						nil,
						k8sClient.Scheme(),
						k8sClient,
						events.NewFakeRecorder(3),
						nil,
						&sparkapplication.SparkSubmitter{},
						sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 10},
					)
					result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(BeZero())

					Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(driverPod), &corev1.Pod{})).To(Satisfy(errors.IsNotFound))
					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
					Expect(app.Status.AppState).To(BeEquivalentTo(v1beta2.ApplicationState{State: v1beta2.ApplicationStateSuspended}))
					Expect(app.Status.TerminationTime).To(BeZero())
				})
			})
		})
		Context("Resume", func() {
			When("reconciling Suspended SparkApplication with Suspend=false(resuming)", func() {
				BeforeEach(func() {
					app.Spec.Suspend = ptr.To(false)
					Expect(k8sClient.Create(ctx, app)).To(Succeed())
					app.Status.AppState.State = v1beta2.ApplicationStateSuspended
					Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
				})
				AfterEach(func() {
					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

					By("Deleting the created test SparkApplication")
					Expect(k8sClient.Delete(ctx, app)).To(Succeed())
				})
				It("should transition to Resuming state", func() {
					By("Reconciling the Suspended SparkApplication with Suspend=false")
					reconciler := sparkapplication.NewReconciler(
						nil,
						k8sClient.Scheme(),
						k8sClient,
						events.NewFakeRecorder(3),
						nil,
						&sparkapplication.SparkSubmitter{},
						sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 10},
					)
					result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(BeZero())

					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
					Expect(app.Status.AppState).To(BeEquivalentTo(v1beta2.ApplicationState{State: v1beta2.ApplicationStateResuming}))
				})
			})
			When("reconciling Suspending SparkApplication with Suspend=false(resuming)", func() {
				var driverPod *corev1.Pod
				BeforeEach(func() {
					app.Spec.Suspend = ptr.To(false)
					Expect(k8sClient.Create(ctx, app)).To(Succeed())

					driverPod = createDriverPod(appName, appNamespace)
					Expect(k8sClient.Create(ctx, driverPod)).To(Succeed())
					driverPod.Status.Phase = corev1.PodRunning
					Expect(k8sClient.Status().Update(ctx, driverPod)).To(Succeed())

					app.Status.DriverInfo.PodName = driverPod.Name
					Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())

					app.Status.AppState.State = v1beta2.ApplicationStateSuspending
					Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
				})
				AfterEach(func() {
					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

					By("Deleting the created test SparkApplication")
					Expect(k8sClient.Delete(ctx, app)).To(Succeed())
				})
				It("should transition to Suspended -> Resuming state", func() {
					By("Reconciling the Suspending SparkApplication with Suspend=false")
					reconciler := sparkapplication.NewReconciler(
						nil,
						k8sClient.Scheme(),
						k8sClient,
						events.NewFakeRecorder(3),
						nil,
						&sparkapplication.SparkSubmitter{},
						sparkapplication.Options{Namespaces: []string{appNamespace}, MaxTrackedExecutorPerApp: 10},
					)
					result, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(BeZero())

					Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(driverPod), &corev1.Pod{})).To(Satisfy(errors.IsNotFound))
					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
					Expect(app.Status.AppState).To(BeEquivalentTo(v1beta2.ApplicationState{State: v1beta2.ApplicationStateSuspended}))

					By("Reconciling the Suspended SparkApplication with Suspend=false")
					result, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(BeZero())
					app = &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).NotTo(HaveOccurred())
					Expect(app.Status.AppState).To(BeEquivalentTo(v1beta2.ApplicationState{State: v1beta2.ApplicationStateResuming}))
				})
			})
			When("reconciling Resuming SparkApplication with Suspend=false(resuming)", func() {
				BeforeEach(func() {
					app.Spec.Suspend = ptr.To(false)
					Expect(k8sClient.Create(ctx, app)).To(Succeed())
					app.Status.AppState.State = v1beta2.ApplicationStateResuming
					Expect(k8sClient.Status().Update(ctx, app)).To(Succeed())
				})
				AfterEach(func() {
					app := &v1beta2.SparkApplication{}
					Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

					By("Deleting the created test SparkApplication")
					Expect(k8sClient.Delete(ctx, app)).To(Succeed())
				})
				It("should submit pods and transition to Submitted", func() {
					Skip("This transition can not test because there is no spark-submit")
				})
			})
		})
	})
})

func getDriverNamespacedName(appName string, appNamespace string) types.NamespacedName {
	return types.NamespacedName{
		Name:      fmt.Sprintf("%s-driver", appName),
		Namespace: appNamespace,
	}
}

func createDriverPod(appName string, appNamespace string) *corev1.Pod {
	namespacedName := getDriverNamespacedName(appName, appNamespace)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      namespacedName.Name,
			Namespace: namespacedName.Namespace,
			Labels: map[string]string{
				common.LabelSparkAppName:            appName,
				common.LabelLaunchedBySparkOperator: "true",
				common.LabelSparkRole:               common.SparkRoleDriver,
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  common.SparkDriverContainerName,
					Image: "spark-executor:latest",
				},
			},
		},
	}
	return pod
}

func getExecutorNamespacedName(appName string, appNamespace string, id int) types.NamespacedName {
	return types.NamespacedName{
		Name:      fmt.Sprintf("%s-exec%d", appName, id),
		Namespace: appNamespace,
	}
}

func createExecutorPod(appName string, appNamespace string, id int) *corev1.Pod {
	namespacedName := getExecutorNamespacedName(appName, appNamespace, id)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      namespacedName.Name,
			Namespace: namespacedName.Namespace,
			Labels: map[string]string{
				common.LabelSparkAppName:            appName,
				common.LabelLaunchedBySparkOperator: "true",
				common.LabelSparkRole:               common.SparkRoleExecutor,
				common.LabelSparkExecutorID:         fmt.Sprintf("%d", id),
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  common.SparkExecutorContainerName,
					Image: "spark-executor:latest",
				},
			},
		},
	}
	return pod
}

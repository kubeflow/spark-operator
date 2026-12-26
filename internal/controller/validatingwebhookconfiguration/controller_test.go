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

package validatingwebhookconfiguration_test

import (
	"context"
	"errors"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kubeflow/spark-operator/v2/internal/controller/validatingwebhookconfiguration"
	"github.com/kubeflow/spark-operator/v2/pkg/certificate"
)

var _ = Describe("ValidatingWebhookConfiguration Reconciler", func() {
	const (
		webhookName      = "spark-operator-webhook"
		webhookNamespace = "spark-operator"
	)

	var (
		ctx          context.Context
		req          ctrl.Request
		certProvider *certificate.Provider
		caBundle     []byte
	)

	newWebhookConfiguration := func(caBundles ...[]byte) *admissionregistrationv1.ValidatingWebhookConfiguration {
		webhook := &admissionregistrationv1.ValidatingWebhookConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: webhookName},
		}
		for i, bundle := range caBundles {
			webhook.Webhooks = append(webhook.Webhooks, admissionregistrationv1.ValidatingWebhook{
				Name:         fmt.Sprintf("webhook-%d.sparkoperator.k8s.io", i),
				ClientConfig: admissionregistrationv1.WebhookClientConfig{CABundle: bundle},
			})
		}
		return webhook
	}

	newClient := func(funcs interceptor.Funcs, objs ...client.Object) client.Client {
		base := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(objs...).Build()
		return interceptor.NewClient(base, funcs)
	}

	getCABundles := func(c client.Client) [][]byte {
		webhook := &admissionregistrationv1.ValidatingWebhookConfiguration{}
		Expect(c.Get(ctx, types.NamespacedName{Name: webhookName}, webhook)).To(Succeed())
		bundles := make([][]byte, 0, len(webhook.Webhooks))
		for _, w := range webhook.Webhooks {
			bundles = append(bundles, w.ClientConfig.CABundle)
		}
		return bundles
	}

	BeforeEach(func() {
		ctx = context.Background()
		req = ctrl.Request{NamespacedName: types.NamespacedName{Name: webhookName}}

		certProvider = certificate.NewProvider(nil, webhookName, webhookNamespace, false)
		Expect(certProvider.Generate()).To(Succeed())

		var err error
		caBundle, err = certProvider.CACert()
		Expect(err).NotTo(HaveOccurred())
		Expect(caBundle).NotTo(BeEmpty())
	})

	It("sets the CA bundle on every webhook", func() {
		c := newClient(interceptor.Funcs{}, newWebhookConfiguration(nil, nil))
		reconciler := validatingwebhookconfiguration.NewReconciler(c, certProvider, webhookName)

		result, err := reconciler.Reconcile(ctx, req)

		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(ctrl.Result{}))
		Expect(getCABundles(c)).To(Equal([][]byte{caBundle, caBundle}))
	})

	It("replaces a stale CA bundle", func() {
		c := newClient(interceptor.Funcs{}, newWebhookConfiguration([]byte("stale"), []byte("stale")))
		reconciler := validatingwebhookconfiguration.NewReconciler(c, certProvider, webhookName)

		_, err := reconciler.Reconcile(ctx, req)

		Expect(err).NotTo(HaveOccurred())
		Expect(getCABundles(c)).To(Equal([][]byte{caBundle, caBundle}))
	})

	It("returns an error and requeues when the configuration does not exist", func() {
		c := newClient(interceptor.Funcs{})
		reconciler := validatingwebhookconfiguration.NewReconciler(c, certProvider, webhookName)

		result, err := reconciler.Reconcile(ctx, req)

		Expect(err).To(MatchError(ContainSubstring("failed to get validating webhook configuration")))
		Expect(result).To(Equal(ctrl.Result{}))
	})

	It("returns an error and leaves the configuration unchanged when the CA certificate is not set", func() {
		c := newClient(interceptor.Funcs{}, newWebhookConfiguration(nil))
		emptyProvider := certificate.NewProvider(nil, webhookName, webhookNamespace, false)
		reconciler := validatingwebhookconfiguration.NewReconciler(c, emptyProvider, webhookName)

		result, err := reconciler.Reconcile(ctx, req)

		Expect(err).To(MatchError(ContainSubstring("failed to get CA certificate")))
		Expect(result).To(Equal(ctrl.Result{}))
		Expect(getCABundles(c)).To(ConsistOf(BeEmpty()))
	})

	It("returns an error and requeues when the update fails", func() {
		updateCalls := 0
		c := newClient(interceptor.Funcs{
			Update: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.UpdateOption) error {
				updateCalls++
				return errors.New("update rejected")
			},
		}, newWebhookConfiguration(nil))
		reconciler := validatingwebhookconfiguration.NewReconciler(c, certProvider, webhookName)

		result, err := reconciler.Reconcile(ctx, req)

		Expect(updateCalls).To(Equal(1))
		Expect(err).To(MatchError(ContainSubstring("update rejected")))
		Expect(result).To(Equal(ctrl.Result{}))
		Expect(getCABundles(c)).To(ConsistOf(BeEmpty()))
	})
})

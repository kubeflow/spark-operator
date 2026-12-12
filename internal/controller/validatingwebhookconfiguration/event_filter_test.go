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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/kubeflow/spark-operator/v2/internal/controller/validatingwebhookconfiguration"
)

var _ = Describe("ValidatingWebhookConfiguration EventFilter", func() {
	const webhookName = "spark-operator-webhook"

	var filter *validatingwebhookconfiguration.EventFilter

	newWebhook := func(name string) *admissionregistrationv1.ValidatingWebhookConfiguration {
		return &admissionregistrationv1.ValidatingWebhookConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: name},
		}
	}

	BeforeEach(func() {
		filter = validatingwebhookconfiguration.NewEventFilter(webhookName)
	})

	DescribeTable("Create",
		func(name string, want bool) {
			Expect(filter.Create(event.CreateEvent{Object: newWebhook(name)})).To(Equal(want))
		},
		Entry("passes the operator webhook configuration", webhookName, true),
		Entry("drops other webhook configurations", "other-webhook", false),
	)

	DescribeTable("Update",
		func(name string, want bool) {
			Expect(filter.Update(event.UpdateEvent{
				ObjectOld: newWebhook(name),
				ObjectNew: newWebhook(name),
			})).To(Equal(want))
		},
		Entry("passes the operator webhook configuration", webhookName, true),
		Entry("drops other webhook configurations", "other-webhook", false),
	)

	It("drops delete events", func() {
		Expect(filter.Delete(event.DeleteEvent{Object: newWebhook(webhookName)})).To(BeFalse())
	})

	It("drops generic events", func() {
		Expect(filter.Generic(event.GenericEvent{Object: newWebhook(webhookName)})).To(BeFalse())
	})
})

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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/kubeflow/spark-operator/v2/internal/controller/validatingwebhookconfiguration"
)

var _ = Describe("ValidatingWebhookConfiguration EventHandler", func() {
	var (
		ctx        context.Context
		handler    *validatingwebhookconfiguration.EventHandler
		queue      workqueue.TypedRateLimitingInterface[ctrl.Request]
		oldWebhook *admissionregistrationv1.ValidatingWebhookConfiguration
		newWebhook *admissionregistrationv1.ValidatingWebhookConfiguration
		otherKind  *admissionregistrationv1.MutatingWebhookConfiguration
		want       ctrl.Request
	)

	// A burst of events must queue the request once, without raising its rate limiter backoff.
	expectQueuedOnce := func() {
		Expect(queue.NumRequeues(want)).To(BeZero())
		Expect(queue.Len()).To(Equal(1))
		got, _ := queue.Get()
		Expect(got).To(Equal(want))
	}

	BeforeEach(func() {
		ctx = context.TODO()
		handler = validatingwebhookconfiguration.NewEventHandler()
		queue = workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[ctrl.Request]())

		oldWebhook = &admissionregistrationv1.ValidatingWebhookConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: "spark-operator-webhook", ResourceVersion: "1"},
		}
		newWebhook = oldWebhook.DeepCopy()
		newWebhook.ResourceVersion = "2"

		// Same name, other kind: the handler must ignore it.
		otherKind = &admissionregistrationv1.MutatingWebhookConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: "spark-operator-webhook", ResourceVersion: "2"},
		}

		want = ctrl.Request{NamespacedName: types.NamespacedName{Name: "spark-operator-webhook"}}
	})

	AfterEach(func() {
		queue.ShutDown()
	})

	Context("Create", func() {
		It("enqueues the configuration", func() {
			for range 20 {
				handler.Create(ctx, event.CreateEvent{Object: newWebhook}, queue)
			}
			expectQueuedOnce()
		})

		It("ignores other kinds", func() {
			handler.Create(ctx, event.CreateEvent{Object: otherKind}, queue)
			Expect(queue.Len()).To(BeZero())
		})
	})

	Context("Update", func() {
		It("enqueues the configuration when the resource version changes", func() {
			for range 20 {
				handler.Update(ctx, event.UpdateEvent{ObjectOld: oldWebhook, ObjectNew: newWebhook}, queue)
			}
			expectQueuedOnce()
		})

		It("ignores an update with the same resource version", func() {
			handler.Update(ctx, event.UpdateEvent{ObjectOld: newWebhook, ObjectNew: newWebhook}, queue)
			Expect(queue.Len()).To(BeZero())
		})

		It("ignores an old object of another kind", func() {
			handler.Update(ctx, event.UpdateEvent{ObjectOld: otherKind, ObjectNew: newWebhook}, queue)
			Expect(queue.Len()).To(BeZero())
		})

		It("ignores a new object of another kind", func() {
			handler.Update(ctx, event.UpdateEvent{ObjectOld: oldWebhook, ObjectNew: otherKind}, queue)
			Expect(queue.Len()).To(BeZero())
		})
	})

	Context("Delete", func() {
		It("enqueues the configuration", func() {
			for range 20 {
				handler.Delete(ctx, event.DeleteEvent{Object: newWebhook}, queue)
			}
			expectQueuedOnce()
		})

		It("ignores other kinds", func() {
			handler.Delete(ctx, event.DeleteEvent{Object: otherKind}, queue)
			Expect(queue.Len()).To(BeZero())
		})
	})

	Context("Generic", func() {
		It("enqueues the configuration", func() {
			for range 20 {
				handler.Generic(ctx, event.GenericEvent{Object: newWebhook}, queue)
			}
			expectQueuedOnce()
		})

		It("ignores other kinds", func() {
			handler.Generic(ctx, event.GenericEvent{Object: otherKind}, queue)
			Expect(queue.Len()).To(BeZero())
		})
	})
})

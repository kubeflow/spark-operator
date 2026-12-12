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
	"time"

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

// recordingQueue records every request the handler enqueues, so the specs do not
// depend on rate limiter delays. Methods the handler does not call are left nil.
type recordingQueue struct {
	workqueue.TypedRateLimitingInterface[ctrl.Request]
	requests []ctrl.Request
}

func (q *recordingQueue) Add(req ctrl.Request) {
	q.requests = append(q.requests, req)
}

func (q *recordingQueue) AddAfter(req ctrl.Request, _ time.Duration) {
	q.requests = append(q.requests, req)
}

func (q *recordingQueue) AddRateLimited(req ctrl.Request) {
	q.requests = append(q.requests, req)
}

var _ = Describe("ValidatingWebhookConfiguration EventHandler", func() {
	var (
		ctx        context.Context
		handler    *validatingwebhookconfiguration.EventHandler
		queue      *recordingQueue
		oldWebhook *admissionregistrationv1.ValidatingWebhookConfiguration
		newWebhook *admissionregistrationv1.ValidatingWebhookConfiguration
		otherKind  *admissionregistrationv1.MutatingWebhookConfiguration
		want       ctrl.Request
	)

	BeforeEach(func() {
		ctx = context.TODO()
		handler = validatingwebhookconfiguration.NewEventHandler()
		queue = &recordingQueue{}

		oldWebhook = &admissionregistrationv1.ValidatingWebhookConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: "spark-operator-webhook", ResourceVersion: "1"},
		}
		newWebhook = oldWebhook.DeepCopy()
		newWebhook.ResourceVersion = "2"

		// A mutating webhook configuration with the same name must be ignored by this handler.
		otherKind = &admissionregistrationv1.MutatingWebhookConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: "spark-operator-webhook", ResourceVersion: "2"},
		}

		want = ctrl.Request{NamespacedName: types.NamespacedName{Name: "spark-operator-webhook"}}
	})

	Context("Create", func() {
		It("enqueues the configuration", func() {
			handler.Create(ctx, event.CreateEvent{Object: newWebhook}, queue)
			Expect(queue.requests).To(Equal([]ctrl.Request{want}))
		})

		It("ignores other kinds", func() {
			handler.Create(ctx, event.CreateEvent{Object: otherKind}, queue)
			Expect(queue.requests).To(BeEmpty())
		})
	})

	Context("Update", func() {
		It("enqueues the configuration when the resource version changes", func() {
			handler.Update(ctx, event.UpdateEvent{ObjectOld: oldWebhook, ObjectNew: newWebhook}, queue)
			Expect(queue.requests).To(Equal([]ctrl.Request{want}))
		})

		It("ignores an update with the same resource version", func() {
			handler.Update(ctx, event.UpdateEvent{ObjectOld: newWebhook, ObjectNew: newWebhook}, queue)
			Expect(queue.requests).To(BeEmpty())
		})

		It("ignores an old object of another kind", func() {
			handler.Update(ctx, event.UpdateEvent{ObjectOld: otherKind, ObjectNew: newWebhook}, queue)
			Expect(queue.requests).To(BeEmpty())
		})

		It("ignores a new object of another kind", func() {
			handler.Update(ctx, event.UpdateEvent{ObjectOld: oldWebhook, ObjectNew: otherKind}, queue)
			Expect(queue.requests).To(BeEmpty())
		})
	})

	Context("Delete", func() {
		It("enqueues the configuration", func() {
			handler.Delete(ctx, event.DeleteEvent{Object: newWebhook}, queue)
			Expect(queue.requests).To(Equal([]ctrl.Request{want}))
		})

		It("ignores other kinds", func() {
			handler.Delete(ctx, event.DeleteEvent{Object: otherKind}, queue)
			Expect(queue.requests).To(BeEmpty())
		})
	})

	Context("Generic", func() {
		It("enqueues the configuration", func() {
			handler.Generic(ctx, event.GenericEvent{Object: newWebhook}, queue)
			Expect(queue.requests).To(Equal([]ctrl.Request{want}))
		})

		It("ignores other kinds", func() {
			handler.Generic(ctx, event.GenericEvent{Object: otherKind}, queue)
			Expect(queue.requests).To(BeEmpty())
		})
	})
})

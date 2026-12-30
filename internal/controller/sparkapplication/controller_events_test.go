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

package sparkapplication

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
)

func newEventTestApp(state v1beta2.ApplicationStateType) *v1beta2.SparkApplication {
	return &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{Name: "spark-pi", Namespace: "default"},
		Status: v1beta2.SparkApplicationStatus{
			AppState: v1beta2.ApplicationState{State: state, ErrorMessage: "boom"},
		},
	}
}

// FakeRecorder renders "<type> <reason> " + fmt.Sprintf(note, args...), the same note formatting as the real recorder.
func recordedEvent(t *testing.T, rec *events.FakeRecorder) string {
	t.Helper()
	select {
	case e := <-rec.Events:
		return e
	default:
		t.Fatal("no event recorded")
		return ""
	}
}

// reconcileForEvents reconciles app once and returns its new state and the recorded events.
func reconcileForEvents(t *testing.T, app *v1beta2.SparkApplication) (v1beta2.ApplicationStateType, *events.FakeRecorder) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, v1beta2.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(app).WithObjects(app).Build()

	rec := events.NewFakeRecorder(5)
	r := &Reconciler{client: c, recorder: rec}
	key := client.ObjectKeyFromObject(app)
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)

	got := &v1beta2.SparkApplication{}
	require.NoError(t, c.Get(context.Background(), key, got))
	return got.Status.AppState.State, rec
}

func TestReconcileSucceedingSparkApplication_Events(t *testing.T) {
	t.Run("completed", func(t *testing.T) {
		app := newEventTestApp(v1beta2.ApplicationStateSucceeding)
		app.Spec.RestartPolicy.Type = v1beta2.RestartPolicyNever

		state, rec := reconcileForEvents(t, app)
		assert.Equal(t, v1beta2.ApplicationStateCompleted, state)
		assert.Equal(t, "Normal SparkApplicationCompleted SparkApplication spark-pi completed", recordedEvent(t, rec))
		assert.Empty(t, rec.Events)
	})

	t.Run("rerun", func(t *testing.T) {
		app := newEventTestApp(v1beta2.ApplicationStateSucceeding)
		app.Spec.RestartPolicy.Type = v1beta2.RestartPolicyAlways

		state, rec := reconcileForEvents(t, app)
		assert.Equal(t, v1beta2.ApplicationStatePendingRerun, state)
		assert.Empty(t, rec.Events)
	})
}

func TestReconcileFailingSparkApplication_Events(t *testing.T) {
	t.Run("failed", func(t *testing.T) {
		app := newEventTestApp(v1beta2.ApplicationStateFailing)
		app.Spec.RestartPolicy.Type = v1beta2.RestartPolicyNever

		state, rec := reconcileForEvents(t, app)
		assert.Equal(t, v1beta2.ApplicationStateFailed, state)
		assert.Equal(t, "Warning SparkApplicationFailed SparkApplication spark-pi failed: boom", recordedEvent(t, rec))
		assert.Empty(t, rec.Events)
	})

	retryTests := []struct {
		name          string
		retryInterval int64
		wantState     v1beta2.ApplicationStateType
	}{
		{"waiting for the retry interval", 3600, v1beta2.ApplicationStateFailing},
		{"rerun", 1, v1beta2.ApplicationStatePendingRerun},
	}
	for _, tt := range retryTests {
		t.Run(tt.name, func(t *testing.T) {
			app := newEventTestApp(v1beta2.ApplicationStateFailing)
			app.Spec.RestartPolicy = v1beta2.RestartPolicy{
				Type:                   v1beta2.RestartPolicyOnFailure,
				OnFailureRetries:       ptr.To[int32](1),
				OnFailureRetryInterval: ptr.To(tt.retryInterval),
			}
			app.Status.SubmissionAttempts = 1
			app.Status.ExecutionAttempts = 1
			app.Status.LastSubmissionAttemptTime = metav1.NewTime(time.Now().Add(-time.Minute))

			state, rec := reconcileForEvents(t, app)
			assert.Equal(t, tt.wantState, state)
			assert.Empty(t, rec.Events)
		})
	}
}

// A terminal event is recorded only after the status update has succeeded.
func TestReconcileTerminalEvents_StatusUpdateFails(t *testing.T) {
	conflict := apierrors.NewConflict(schema.GroupResource{Resource: "sparkapplications"}, "spark-pi", errors.New("changed"))
	transitions := []struct {
		from, to v1beta2.ApplicationStateType
	}{
		{v1beta2.ApplicationStateSucceeding, v1beta2.ApplicationStateCompleted},
		{v1beta2.ApplicationStateFailing, v1beta2.ApplicationStateFailed},
	}
	failures := []struct {
		name       string
		err        error
		wantErr    bool
		wantEvents int
	}{
		{"conflict, then success", conflict, false, 1},
		{"other error", errors.New("boom"), true, 0},
	}
	for _, tr := range transitions {
		for _, f := range failures {
			t.Run(string(tr.to)+"/"+f.name, func(t *testing.T) {
				app := newEventTestApp(tr.from)
				app.Spec.RestartPolicy.Type = v1beta2.RestartPolicyNever
				scheme := runtime.NewScheme()
				require.NoError(t, v1beta2.AddToScheme(scheme))

				rec := events.NewFakeRecorder(5)
				updates := 0
				c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(app).WithObjects(app).
					WithInterceptorFuncs(interceptor.Funcs{
						SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
							updates++
							assert.Empty(t, rec.Events, "event recorded before the status update")
							if updates == 1 {
								return f.err
							}
							return c.SubResource(sub).Update(ctx, obj, opts...)
						},
					}).Build()

				r := &Reconciler{client: c, recorder: rec}
				_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(app)})
				if f.wantErr {
					require.ErrorIs(t, err, f.err)
				} else {
					require.NoError(t, err)
					assert.Equal(t, 2, updates)
				}
				assert.Len(t, rec.Events, f.wantEvents)
			})
		}
	}
}

func TestRecordSparkApplicationEvent(t *testing.T) {
	tests := []struct {
		state v1beta2.ApplicationStateType
		want  string
	}{
		{v1beta2.ApplicationStateNew, "Normal SparkApplicationAdded SparkApplication spark-pi was added, enqueuing it for submission"},
		{v1beta2.ApplicationStateSubmitted, "Normal SparkApplicationSubmitted SparkApplication spark-pi was submitted successfully"},
		{v1beta2.ApplicationStateFailedSubmission, "Warning SparkApplicationSubmissionFailed failed to submit SparkApplication spark-pi: boom"},
		{v1beta2.ApplicationStateCompleted, "Normal SparkApplicationCompleted SparkApplication spark-pi completed"},
		{v1beta2.ApplicationStateFailed, "Warning SparkApplicationFailed SparkApplication spark-pi failed: boom"},
		{v1beta2.ApplicationStatePendingRerun, "Warning SparkApplicationPendingRerun SparkApplication spark-pi is pending rerun"},
		{v1beta2.ApplicationStateSuspending, "Warning SparkApplicationSuspending SparkApplication spark-pi is suspending"},
		{v1beta2.ApplicationStateSuspended, "Warning SparkApplicationSuspended SparkApplication spark-pi is suspended"},
		{v1beta2.ApplicationStateResuming, "Warning SparkApplicationResuming SparkApplication spark-pi is resuming"},
	}
	for _, tt := range tests {
		t.Run(string(tt.state), func(t *testing.T) {
			rec := events.NewFakeRecorder(1)
			r := &Reconciler{recorder: rec}
			r.recordSparkApplicationEvent(newEventTestApp(tt.state))
			assert.Equal(t, tt.want, recordedEvent(t, rec))
		})
	}
}

func TestRecordDriverEvent(t *testing.T) {
	tests := []struct {
		state v1beta2.DriverState
		want  string
	}{
		{v1beta2.DriverStatePending, "Normal SparkDriverPending Driver spark-pi-driver is pending"},
		{v1beta2.DriverStateRunning, "Normal SparkDriverRunning Driver spark-pi-driver is running"},
		{v1beta2.DriverStateCompleted, "Normal SparkDriverCompleted Driver spark-pi-driver completed"},
		{v1beta2.DriverStateFailed, "Warning SparkDriverFailed Driver spark-pi-driver failed"},
		{v1beta2.DriverStateUnknown, "Warning SparkDriverUnknown Driver spark-pi-driver in unknown state"},
	}
	for _, tt := range tests {
		t.Run(string(tt.state), func(t *testing.T) {
			rec := events.NewFakeRecorder(1)
			r := &Reconciler{recorder: rec}
			r.recordDriverEvent(newEventTestApp(v1beta2.ApplicationStateRunning), tt.state, "spark-pi-driver")
			assert.Equal(t, tt.want, recordedEvent(t, rec))
		})
	}
}

func TestRecordExecutorEvent(t *testing.T) {
	tests := []struct {
		state v1beta2.ExecutorState
		args  []any
		want  string
	}{
		{v1beta2.ExecutorStatePending, []any{"spark-pi-exec-1"}, "Normal SparkExecutorPending Executor spark-pi-exec-1 is pending"},
		{v1beta2.ExecutorStateRunning, []any{"spark-pi-exec-1"}, "Normal SparkExecutorRunning Executor spark-pi-exec-1 is running"},
		{v1beta2.ExecutorStateCompleted, []any{"spark-pi-exec-1"}, "Normal SparkExecutorCompleted Executor spark-pi-exec-1 completed"},
		{
			v1beta2.ExecutorStateFailed,
			[]any{"spark-pi-exec-1", int32(137), "OOMKilled", "evicted"},
			"Warning SparkExecutorFailed Executor spark-pi-exec-1 failed with ExitCode: 137, Reason: OOMKilled, Pod Message: evicted",
		},
		{v1beta2.ExecutorStateUnknown, []any{"spark-pi-exec-1"}, "Warning SparkExecutorUnknown Executor spark-pi-exec-1 in unknown state"},
	}
	for _, tt := range tests {
		t.Run(string(tt.state), func(t *testing.T) {
			rec := events.NewFakeRecorder(1)
			r := &Reconciler{recorder: rec}
			r.recordExecutorEvent(newEventTestApp(v1beta2.ApplicationStateRunning), tt.state, tt.args...)
			assert.Equal(t, tt.want, recordedEvent(t, rec))
		})
	}
}

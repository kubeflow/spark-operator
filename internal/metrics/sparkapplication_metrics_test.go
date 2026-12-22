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

package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
)

// A vec whose label names differ from the ones getMetricLabels returns makes
// GetMetricWith fail, so the helpers have no observer to record on.
func TestObserveExecutionTimeSecondsWithoutObserver(t *testing.T) {
	m := NewSparkApplicationMetrics("", []string{"app_type"}, nil, nil)
	m.successExecutionTimeSeconds = prometheus.NewSummaryVec(
		prometheus.SummaryOpts{Name: "success_execution_time_seconds"},
		[]string{"other"},
	)
	m.failureExecutionTimeSeconds = prometheus.NewSummaryVec(
		prometheus.SummaryOpts{Name: "failure_execution_time_seconds"},
		[]string{"other"},
	)

	now := metav1.Now()
	app := &v1beta2.SparkApplication{
		Status: v1beta2.SparkApplicationStatus{
			LastSubmissionAttemptTime: now,
			TerminationTime:           now,
		},
	}

	assert.NotPanics(t, func() { m.observeSuccessExecutionTimeSeconds(app) })
	assert.NotPanics(t, func() { m.observeFailureExecutionTimeSeconds(app) })
}

func TestObserveSubmitLatencySecondsOnlyForFirstSubmission(t *testing.T) {
	tests := []struct {
		name               string
		submissionAttempts int32
		executionAttempts  int32
		observed           bool
	}{
		{name: "first submission", submissionAttempts: 1, executionAttempts: 1, observed: true},
		{name: "submission retry", submissionAttempts: 2, executionAttempts: 1, observed: false},
		{name: "rerun", submissionAttempts: 1, executionAttempts: 2, observed: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewSparkApplicationMetrics("", nil, []float64{1}, []float64{1})
			registry := prometheus.NewRegistry()
			registry.MustRegister(m.submitLatencySeconds, m.submitLatencySecondsHistogram)

			m.observeSubmitLatencySeconds(&v1beta2.SparkApplication{
				Status: v1beta2.SparkApplicationStatus{
					SubmissionAttempts: tt.submissionAttempts,
					ExecutionAttempts:  tt.executionAttempts,
				},
			})

			families, err := registry.Gather()
			assert.NoError(t, err)
			if tt.observed {
				assert.Len(t, families, 2)
			} else {
				assert.Empty(t, families)
			}
		})
	}
}

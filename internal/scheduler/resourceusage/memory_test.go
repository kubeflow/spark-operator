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

package resourceusage

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
)

func TestBytesToMi(t *testing.T) {
	testCases := []struct {
		input    int64
		expected string
	}{
		{(2 * 1024 * 1024) - 1, "1Mi"},
		{2 * 1024 * 1024, "2Mi"},
		{(1024 * 1024 * 1024) - 1, "1023Mi"},
		{1024 * 1024 * 1024, "1024Mi"},
	}

	for _, tc := range testCases {
		assert.Equal(t, tc.expected, bytesToMi(tc.input))
	}
}

func TestSparkOffHeapMemoryBytes(t *testing.T) {
	testCases := []struct {
		name      string
		sparkConf map[string]string
		wantBytes int64
		wantErr   bool
	}{
		{
			name:      "key absent returns zero",
			sparkConf: map[string]string{},
			wantBytes: 0,
		},
		{
			name:      "enabled=false returns zero",
			sparkConf: map[string]string{"spark.memory.offHeap.enabled": "false"},
			wantBytes: 0,
		},
		{
			name:      "enabled=FALSE returns zero",
			sparkConf: map[string]string{"spark.memory.offHeap.enabled": "FALSE"},
			wantBytes: 0,
		},
		{
			name:      "invalid boolean returns error",
			sparkConf: map[string]string{"spark.memory.offHeap.enabled": "yes"},
			wantErr:   true,
		},
		{
			name:      "enabled=true size absent returns zero",
			sparkConf: map[string]string{"spark.memory.offHeap.enabled": "true"},
			wantBytes: 0,
		},
		{
			name: "enabled=true size in bytes",
			sparkConf: map[string]string{
				"spark.memory.offHeap.enabled": "true",
				"spark.memory.offHeap.size":    "536870912",
			},
			wantBytes: 536870912,
		},
		{
			name: "enabled=TRUE size with suffix",
			sparkConf: map[string]string{
				"spark.memory.offHeap.enabled": "TRUE",
				"spark.memory.offHeap.size":    "512m",
			},
			wantBytes: 512 * 1024 * 1024,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					SparkConf: tc.sparkConf,
				},
			}
			got, err := sparkOffHeapMemoryBytes(app)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tc.wantBytes, got)
			}
		})
	}
}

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

func TestFormatMi(t *testing.T) {
	testCases := []struct {
		input    int64
		expected string
	}{
		{0, "0Mi"},
		{1, "1Mi"},
		{512, "512Mi"},
		{1408, "1408Mi"},
		{1024 * 1024, "1048576Mi"},
	}

	for _, tc := range testCases {
		assert.Equal(t, tc.expected, formatMi(tc.input))
	}
}

func TestExecutorPysparkMemoryMiB(t *testing.T) {
	testCases := []struct {
		name      string
		appType   v1beta2.SparkApplicationType
		sparkConf map[string]string
		wantMiB   int64
		wantErr   bool
	}{
		{
			name:    "non-python type returns zero",
			appType: v1beta2.SparkApplicationTypeJava,
			sparkConf: map[string]string{
				"spark.executor.pyspark.memory": "256m",
			},
			wantMiB: 0,
		},
		{
			name:      "key absent returns zero",
			appType:   v1beta2.SparkApplicationTypePython,
			sparkConf: map[string]string{},
			wantMiB:   0,
		},
		{
			name:    "whole MiB value",
			appType: v1beta2.SparkApplicationTypePython,
			sparkConf: map[string]string{
				"spark.executor.pyspark.memory": "256m",
			},
			wantMiB: 256,
		},
		{
			// 1049088k = 1024 MiB + 522240 bytes: floored to 1024 MiB on its own,
			// matching Spark's MiB read of the conf.
			name:    "non-whole MiB value floored to whole MiB",
			appType: v1beta2.SparkApplicationTypePython,
			sparkConf: map[string]string{
				"spark.executor.pyspark.memory": "1049088k",
			},
			wantMiB: 1024,
		},
		{
			name:    "bare number means MiB",
			appType: v1beta2.SparkApplicationTypePython,
			sparkConf: map[string]string{
				"spark.executor.pyspark.memory": "512",
			},
			wantMiB: 512,
		},
		{
			name:    "invalid value returns error",
			appType: v1beta2.SparkApplicationTypePython,
			sparkConf: map[string]string{
				"spark.executor.pyspark.memory": "not-a-number",
			},
			wantErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type:      tc.appType,
					SparkConf: tc.sparkConf,
				},
			}
			got, err := executorPysparkMemoryMiB(app)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tc.wantMiB, got)
			}
		})
	}
}

func TestSparkOffHeapMemoryMiB(t *testing.T) {
	testCases := []struct {
		name      string
		sparkConf map[string]string
		wantMiB   int64
		wantErr   bool
	}{
		{
			name:      "key absent returns zero",
			sparkConf: map[string]string{},
			wantMiB:   0,
		},
		{
			name:      "enabled=false returns zero",
			sparkConf: map[string]string{"spark.memory.offHeap.enabled": "false"},
			wantMiB:   0,
		},
		{
			name:      "enabled=FALSE returns zero",
			sparkConf: map[string]string{"spark.memory.offHeap.enabled": "FALSE"},
			wantMiB:   0,
		},
		{
			name:      "invalid boolean returns error",
			sparkConf: map[string]string{"spark.memory.offHeap.enabled": "yes"},
			wantErr:   true,
		},
		{
			name:      "enabled=true size absent returns zero",
			sparkConf: map[string]string{"spark.memory.offHeap.enabled": "true"},
			wantMiB:   0,
		},
		{
			name: "enabled=true size in bytes",
			sparkConf: map[string]string{
				"spark.memory.offHeap.enabled": "true",
				"spark.memory.offHeap.size":    "536870912",
			},
			wantMiB: 512,
		},
		{
			name: "enabled=TRUE size with suffix",
			sparkConf: map[string]string{
				"spark.memory.offHeap.enabled": "TRUE",
				"spark.memory.offHeap.size":    "512m",
			},
			wantMiB: 512,
		},
		{
			// 1049088k = 1024 MiB + 522240 bytes: floored to 1024 MiB on its own.
			name: "non-whole MiB size floored to whole MiB",
			sparkConf: map[string]string{
				"spark.memory.offHeap.enabled": "true",
				"spark.memory.offHeap.size":    "1049088k",
			},
			wantMiB: 1024,
		},
		{
			name:      "enabled=False with a size set returns zero",
			sparkConf: map[string]string{"spark.memory.offHeap.enabled": "False", "spark.memory.offHeap.size": "1g"},
			wantMiB:   0,
		},
		{
			name: "enabled with surrounding whitespace parses as true",
			sparkConf: map[string]string{
				"spark.memory.offHeap.enabled": " TRUE ",
				"spark.memory.offHeap.size":    "1g",
			},
			wantMiB: 1024,
		},
		{
			name: "size below one MiB floors to zero",
			sparkConf: map[string]string{
				"spark.memory.offHeap.enabled": "true",
				"spark.memory.offHeap.size":    "1024", // 1024 bytes
			},
			wantMiB: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					SparkConf: tc.sparkConf,
				},
			}
			got, err := sparkOffHeapMemoryMiB(app)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tc.wantMiB, got)
			}
		})
	}
}

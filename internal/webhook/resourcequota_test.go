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

package webhook

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
)

func assertMemory(memoryString string, expectedBytes int64, t *testing.T) {
	m, err := parseJavaMemoryString(memoryString)
	if err != nil {
		t.Error(err)
		return
	}
	if m != expectedBytes {
		t.Errorf("%s: expected %v bytes, got %v bytes", memoryString, expectedBytes, m)
		return
	}
}

func TestJavaMemoryString(t *testing.T) {
	assertMemory("1b", 1, t)
	assertMemory("100k", 100*1024, t)
	assertMemory("1gb", 1024*1024*1024, t)
	assertMemory("10TB", 10*1024*1024*1024*1024, t)
	assertMemory("10PB", 10*1024*1024*1024*1024*1024, t)
	// No suffix means MiB, as for spark.{driver,executor}.memory and memoryOverhead.
	assertMemory("384", 384*1024*1024, t)
	assertMemory(" 2048 ", 2048*1024*1024, t)
}

func TestJavaMemoryStringInvalid(t *testing.T) {
	for _, s := range []string{"", "g", "1.5g", "0.5", "1g1", "10gx", "-1g", "1 g"} {
		if m, err := parseJavaMemoryString(s); err == nil {
			t.Errorf("%q: expected an error, got %v bytes", s, m)
		}
	}
}

func TestGetResourceListExecutorCount(t *testing.T) {
	testCases := []struct {
		name              string
		instances         *int32
		dynamicAllocation *v1beta2.DynamicAllocation
		sparkConf         map[string]string
		expectedExecutors int64
	}{
		{name: "instances set", instances: ptr.To[int32](3), expectedExecutors: 3},
		{name: "instances unset", expectedExecutors: 2},
		{
			name:              "instances set only in sparkConf",
			sparkConf:         map[string]string{common.SparkExecutorInstances: "5"},
			expectedExecutors: 5,
		},
		{
			name:              "spec instances take precedence over sparkConf",
			instances:         ptr.To[int32](3),
			sparkConf:         map[string]string{common.SparkExecutorInstances: "5"},
			expectedExecutors: 3,
		},
		{
			name:              "dynamic allocation with minExecutors",
			dynamicAllocation: &v1beta2.DynamicAllocation{Enabled: true, MinExecutors: ptr.To[int32](10)},
			expectedExecutors: 10,
		},
		{
			name:              "dynamic allocation with initialExecutors above instances",
			instances:         ptr.To[int32](1),
			dynamicAllocation: &v1beta2.DynamicAllocation{Enabled: true, InitialExecutors: ptr.To[int32](4)},
			expectedExecutors: 4,
		},
		{
			name:              "dynamic allocation with sparkConf instances above minExecutors",
			dynamicAllocation: &v1beta2.DynamicAllocation{Enabled: true, MinExecutors: ptr.To[int32](2)},
			sparkConf:         map[string]string{common.SparkExecutorInstances: "6"},
			expectedExecutors: 6,
		},
		{
			name:              "dynamic allocation with minExecutors set only in sparkConf",
			dynamicAllocation: &v1beta2.DynamicAllocation{Enabled: true},
			sparkConf:         map[string]string{common.SparkDynamicAllocationMinExecutors: "10"},
			expectedExecutors: 10,
		},
		{
			name:              "dynamic allocation with initialExecutors set only in sparkConf",
			dynamicAllocation: &v1beta2.DynamicAllocation{Enabled: true},
			sparkConf:         map[string]string{common.SparkDynamicAllocationInitialExecutors: "7"},
			expectedExecutors: 7,
		},
		{
			name:              "spec minExecutors takes precedence over sparkConf",
			dynamicAllocation: &v1beta2.DynamicAllocation{Enabled: true, MinExecutors: ptr.To[int32](3)},
			sparkConf:         map[string]string{common.SparkDynamicAllocationMinExecutors: "10"},
			expectedExecutors: 3,
		},
		{
			name: "dynamic allocation enabled only in sparkConf",
			sparkConf: map[string]string{
				common.SparkDynamicAllocationEnabled:      "true",
				common.SparkDynamicAllocationMinExecutors: "8",
			},
			expectedExecutors: 8,
		},
		{
			name:              "dynamic allocation enabled in sparkConf although the spec disables it",
			dynamicAllocation: &v1beta2.DynamicAllocation{Enabled: false},
			sparkConf: map[string]string{
				common.SparkDynamicAllocationEnabled:      "true",
				common.SparkDynamicAllocationMinExecutors: "8",
			},
			expectedExecutors: 8,
		},
		{
			name:              "disabled spec minExecutors does not hide a larger sparkConf value",
			dynamicAllocation: &v1beta2.DynamicAllocation{Enabled: false, MinExecutors: ptr.To[int32](0)},
			sparkConf: map[string]string{
				common.SparkDynamicAllocationEnabled:      "true",
				common.SparkDynamicAllocationMinExecutors: "10",
			},
			expectedExecutors: 10,
		},
		{
			name:              "disabled spec counts are ignored in favor of sparkConf",
			dynamicAllocation: &v1beta2.DynamicAllocation{Enabled: false, InitialExecutors: ptr.To[int32](10), MinExecutors: ptr.To[int32](10)},
			sparkConf: map[string]string{
				common.SparkDynamicAllocationEnabled:          "true",
				common.SparkDynamicAllocationInitialExecutors: "1",
				common.SparkDynamicAllocationMinExecutors:     "1",
			},
			expectedExecutors: 1,
		},
		{
			name:              "sparkConf values with surrounding whitespace",
			dynamicAllocation: &v1beta2.DynamicAllocation{Enabled: true},
			sparkConf:         map[string]string{common.SparkDynamicAllocationMinExecutors: " 6 "},
			expectedExecutors: 6,
		},
		{
			name:              "dynamic allocation starting with no executors",
			dynamicAllocation: &v1beta2.DynamicAllocation{Enabled: true},
			expectedExecutors: 0,
		},
	}

	newApp := func(instances *int32) *v1beta2.SparkApplication {
		return &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{Cores: ptr.To[int32](1), Memory: ptr.To("1g")},
				},
				Executor: v1beta2.ExecutorSpec{
					Instances:    instances,
					SparkPodSpec: v1beta2.SparkPodSpec{Cores: ptr.To[int32](4), Memory: ptr.To("10g")},
				},
			},
		}
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			app := newApp(tc.instances)
			app.Spec.SparkConf = tc.sparkConf
			app.Spec.DynamicAllocation = tc.dynamicAllocation

			resourceList, err := getResourceList(app)
			if err != nil {
				t.Fatal(err)
			}

			// The driver requests 1 CPU and each executor 4 CPUs.
			expectedMilliCPU := (1 + 4*tc.expectedExecutors) * 1000
			for _, name := range []corev1.ResourceName{corev1.ResourceRequestsCPU, corev1.ResourceLimitsCPU} {
				quantity := resourceList[name]
				if quantity.MilliValue() != expectedMilliCPU {
					t.Errorf("%s: expected %dm, got %dm", name, expectedMilliCPU, quantity.MilliValue())
				}
			}

			// Memory must match an application that requests the same number of executors explicitly.
			expected, err := getResourceList(newApp(ptr.To(int32(tc.expectedExecutors))))
			if err != nil {
				t.Fatal(err)
			}
			got, want := resourceList[corev1.ResourceRequestsMemory], expected[corev1.ResourceRequestsMemory]
			if got.Cmp(want) != 0 {
				t.Errorf("requests.memory: expected %d, got %d", want.Value(), got.Value())
			}
		})
	}
}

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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
)

// expectPodMemoryMi asserts the pod's total memory request in whole MiB. It is
// shared with effective_config_test.go, which asserts the same resolved value
// through the precedence path.
func expectPodMemoryMi(app *v1beta2.SparkApplication, wantMi int64, role string) {
	var (
		rl  corev1.ResourceList
		err error
	)
	if role == "driver" {
		rl, err = DriverPodResourceList(app)
	} else {
		rl, err = ExecutorPodResourceList(app)
	}
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	want := resource.MustParse(fmt.Sprintf("%dMi", wantMi))
	got := rl[corev1.ResourceMemory]
	ExpectWithOffset(1, got.Value()).To(Equal(want.Value()))
}

var _ = Describe("cpuRequest", func() {
	DescribeTable("should return the expected CPU request",
		func(cores *int32, coreRequest *string, expected string) {
			actual, err := cpuRequest(cores, coreRequest)
			Expect(err).NotTo(HaveOccurred())
			Expect(actual).To(Equal(expected))
		},
		Entry("no cores and no coreRequest", nil, nil, "1"),
		Entry("cores only", ptr.To[int32](1), nil, "1"),
		Entry("coreRequest only", nil, ptr.To("1"), "1"),
		Entry("coreRequest wins over cores", ptr.To[int32](1), ptr.To("500m"), "500m"),
	)

	DescribeTable("should reject the invalid coreRequest",
		func(coreRequest string) {
			_, err := cpuRequest(nil, &coreRequest)
			Expect(err).To(HaveOccurred())
		},
		Entry("empty string", ""),
		Entry("not a quantity", "asd"),
		Entry("random text", "Random 500m"),
	)
})

var _ = Describe("ToResourceList", func() {
	It("should parse a valid CPU quantity", func() {
		rl, err := ToResourceList(map[string]string{"cpu": "2"})
		Expect(err).NotTo(HaveOccurred())
		Expect(rl).NotTo(BeNil())
		expected := resource.MustParse("2")
		actual := rl[corev1.ResourceCPU]
		Expect(actual.Value()).To(Equal(expected.Value()))
	})

	It("should parse a valid memory quantity", func() {
		rl, err := ToResourceList(map[string]string{"memory": "1408Mi"})
		Expect(err).NotTo(HaveOccurred())
		Expect(rl).NotTo(BeNil())
		expected := resource.MustParse("1408Mi")
		actual := rl[corev1.ResourceMemory]
		Expect(actual.Value()).To(Equal(expected.Value()))
	})

	It("should parse valid CPU and memory quantities together", func() {
		rl, err := ToResourceList(map[string]string{"cpu": "500m", "memory": "2Gi"})
		Expect(err).NotTo(HaveOccurred())
		expCPU := resource.MustParse("500m")
		gotCPU := rl[corev1.ResourceCPU]
		expMem := resource.MustParse("2Gi")
		gotMem := rl[corev1.ResourceMemory]
		Expect(gotCPU.MilliValue()).To(Equal(expCPU.MilliValue()))
		Expect(gotMem.Value()).To(Equal(expMem.Value()))
	})

	It("should return an error and a nil list for an invalid quantity", func() {
		rl, err := ToResourceList(map[string]string{"cpu": "not-a-number"})
		Expect(err).To(HaveOccurred())
		Expect(rl).To(BeNil())
	})

	It("should return an empty list for an empty map", func() {
		rl, err := ToResourceList(map[string]string{})
		Expect(err).NotTo(HaveOccurred())
		Expect(rl).To(BeEmpty())
	})
})

var _ = Describe("DriverPodResourceList", func() {
	DescribeTable("should return the driver CPU and memory requests",
		func(app *v1beta2.SparkApplication, expectMemoryMi int64, expectCPU string) {
			rl, err := DriverPodResourceList(app)
			Expect(err).NotTo(HaveOccurred())
			Expect(rl).NotTo(BeNil())

			expectedMem := resource.MustParse(fmt.Sprintf("%dMi", expectMemoryMi))
			gotMem := rl[corev1.ResourceMemory]
			Expect(gotMem.Value()).To(Equal(expectedMem.Value()))

			expectedCPU := resource.MustParse(expectCPU)
			gotCPU := rl[corev1.ResourceCPU]
			Expect(gotCPU.Value()).To(Equal(expectedCPU.Value()))
		},
		// heap = 1g; JVM factor 0.1; overhead = max(102, 384) = 384 MiB; total = 1408 MiB.
		Entry("JVM default overhead factor with the floor kicking in", &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](2),
					},
				},
			},
		}, int64(1408), "2"),
		// heap = 4g; JVM factor 0.1; overhead = int(4096*0.1) = 409 MiB; total = 4505 MiB.
		Entry("JVM default overhead factor above the floor", &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("4g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}, int64(4505), "1"),
		// heap = 2g; explicit overhead = 512m used as-is, factor not applied.
		Entry("explicit memoryOverhead with the factor not applied", &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory:         ptr.To("2g"),
						MemoryOverhead: ptr.To("512m"),
						Cores:          ptr.To[int32](1),
					},
				},
			},
		}, int64(2560), "1"),
		// heap = 1g; Python factor 0.4; overhead = int(1024*0.4) = 409 MiB (truncated).
		Entry("Python default overhead factor truncated", &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypePython,
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}, int64(1433), "1"),
		// heap = 1g; factor 0.2; overhead = max(204, 384) = 384 MiB.
		Entry("custom overhead factor below the floor", &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type:                 v1beta2.SparkApplicationTypeJava,
				MemoryOverheadFactor: ptr.To("0.2"),
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}, int64(1408), "1"),
		// heap = 4g; factor 0.5; overhead = 2048 MiB.
		Entry("custom overhead factor above the floor", &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type:                 v1beta2.SparkApplicationTypeJava,
				MemoryOverheadFactor: ptr.To("0.5"),
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("4g"),
						Cores:  ptr.To[int32](4),
					},
				},
			},
		}, int64(6144), "4"),
	)
})

var _ = Describe("ExecutorPodResourceList", func() {
	DescribeTable("should return the executor memory request",
		func(app *v1beta2.SparkApplication, expectMemoryMi int64) {
			rl, err := ExecutorPodResourceList(app)
			Expect(err).NotTo(HaveOccurred())
			Expect(rl).NotTo(BeNil())

			expectedMem := resource.MustParse(fmt.Sprintf("%dMi", expectMemoryMi))
			gotMem := rl[corev1.ResourceMemory]
			Expect(gotMem.Value()).To(Equal(expectedMem.Value()))
		},
		// heap = 1g; JVM factor 0.1; overhead = 384 MiB floor.
		Entry("JVM executor default overhead", &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}, int64(1408)),
		// heap = 1g; Python factor 0.4 -> 409 MiB overhead; pyspark = 256m -> 256 MiB.
		Entry("Python executor with pyspark memory", &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypePython,
				SparkConf: map[string]string{
					"spark.executor.pyspark.memory": "256m",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}, int64(1689)),
		// heap = 2g; explicit overhead = 256m; off-heap = 512m, each floored to MiB.
		Entry("JVM executor with explicit overhead and off-heap", &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					"spark.memory.offHeap.enabled": "true",
					"spark.memory.offHeap.size":    "512m",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory:         ptr.To("2g"),
						MemoryOverhead: ptr.To("256m"),
						Cores:          ptr.To[int32](2),
					},
				},
			},
		}, int64(2816)),
	)
})

var _ = Describe("Unitless memory values", func() {
	It("should treat a bare driver.memory number as MiB", func() {
		// "1024" means 1024 MiB; JVM factor 0.1 -> 384 MiB overhead.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1024"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 1408, "driver")
	})

	It("should treat a bare executor.memoryOverhead number as MiB", func() {
		// heap = 2g; explicit overhead = "512" = 512 MiB.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory:         ptr.To("2g"),
						MemoryOverhead: ptr.To("512"),
						Cores:          ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 2560, "executor")
	})

	It("should treat a bare offHeap.size number as bytes", func() {
		// 1024 bytes floors to 0 MiB, so the total stays 1408 MiB.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					"spark.memory.offHeap.enabled": "true",
					"spark.memory.offHeap.size":    "1024",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 1408, "executor")
	})

	It("should keep a large bare offHeap.size number in bytes", func() {
		// 536870912 bytes = 512 MiB added on top of the 1408 MiB total.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					"spark.memory.offHeap.enabled": "true",
					"spark.memory.offHeap.size":    "536870912",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 1920, "executor")
	})
})

var _ = Describe("Default heap when memory is omitted", func() {
	It("should default the driver heap to 1 GiB for a JVM app", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Cores: ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 1408, "driver")
	})

	It("should default the executor heap to 1 GiB for a JVM app", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Cores: ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 1408, "executor")
	})

	It("should default the executor heap to 1 GiB with the Python factor", func() {
		// 1024 MiB heap + max(int(1024*0.4), 384) = 409 MiB overhead.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypePython,
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Cores: ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 1433, "executor")
	})

	It("should prefer explicit memory over the default", func() {
		// heap = 2g -> 2048 MiB + 384 MiB overhead.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("2g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 2432, "driver")
	})
})

var _ = Describe("Rounding matching Spark", func() {
	// Spark computes overhead as max((heapMiB * factor).toInt, 384); Scala's
	// toInt truncates toward zero, like Go's int64 conversion.
	DescribeTable("should truncate the factor product like Spark",
		func(memory string, appType v1beta2.SparkApplicationType, factor string, wantTotalMi int64) {
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: appType,
					Driver: v1beta2.DriverSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Memory: ptr.To(memory),
							Cores:  ptr.To[int32](1),
						},
					},
				},
			}
			if factor != "" {
				app.Spec.MemoryOverheadFactor = ptr.To(factor)
			}
			expectPodMemoryMi(app, wantTotalMi, "driver")
		},
		// 4096*0.1=409.6 -> 409 MiB.
		Entry("JVM factor non-integer product", "4g", v1beta2.SparkApplicationTypeJava, "", int64(4505)),
		// 1024*0.4=409.6 -> 409 MiB.
		Entry("Python factor non-integer product", "1g", v1beta2.SparkApplicationTypePython, "", int64(1433)),
		// 3072*0.1=307.2 -> 307 MiB, below the 384 MiB floor.
		Entry("JVM factor below the floor", "3g", v1beta2.SparkApplicationTypeJava, "", int64(3456)),
		// 5120*0.15=768.0, an exact integer product.
		Entry("custom factor exact integer product", "5g", v1beta2.SparkApplicationTypeJava, "0.15", int64(5888)),
	)
})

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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/utils/ptr"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
)

// The specs below verify the resolver honours the real spark-submit
// arg-builder precedence (see effectivePodConfig for the full rationale):
// CRD memory fields > sparkConf memory fields > default 1 GiB heap;
// CRD overhead fields > sparkConf overhead fields > factor calculation;
// sparkConf factor > CRD MemoryOverheadFactor > language default.
var _ = Describe("EffectiveConfigPrecedence", func() {
	Describe("heap", func() {
		It("should use the raw sparkConf executor memory when the CRD memory is nil", func() {
			// heap = 2g = 2048 MiB; JVM factor 0.1; 384 MiB floor.
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: v1beta2.SparkApplicationTypeJava,
					SparkConf: map[string]string{
						common.SparkExecutorMemory: "2g",
					},
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Cores: ptr.To[int32](1),
						},
					},
				},
			}
			expectPodMemoryMi(app, 2432, "executor")
		})

		It("should use the raw sparkConf driver memory when the CRD memory is nil", func() {
			// heap = 4g; overhead = int(4096*0.1) = 409 MiB.
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: v1beta2.SparkApplicationTypeJava,
					SparkConf: map[string]string{
						common.SparkDriverMemory: "4g",
					},
					Driver: v1beta2.DriverSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Cores: ptr.To[int32](1),
						},
					},
				},
			}
			expectPodMemoryMi(app, 4505, "driver")
		})

		It("should let the CRD memory win over the sparkConf key", func() {
			// CRD = 1g wins over sparkConf = 4g; total = 1024 + 384 = 1408 MiB.
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: v1beta2.SparkApplicationTypeJava,
					SparkConf: map[string]string{
						common.SparkExecutorMemory: "4g",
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

		It("should ignore whitespace around sparkConf memory values", func() {
			// "\t2g\n" is still 2 GiB, as in Spark's conf parsing.
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: v1beta2.SparkApplicationTypeJava,
					SparkConf: map[string]string{
						common.SparkExecutorMemory: "\t2g\n",
					},
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Cores: ptr.To[int32](1),
						},
					},
				},
			}
			expectPodMemoryMi(app, 2432, "executor")
		})
	})

	Describe("overhead", func() {
		It("should use the sparkConf overhead when the CRD overhead is nil", func() {
			// heap = 1g; explicit sparkConf overhead = 512m; factor not applied.
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: v1beta2.SparkApplicationTypeJava,
					SparkConf: map[string]string{
						common.SparkExecutorMemoryOverhead: "512m",
					},
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Memory: ptr.To("1g"),
							Cores:  ptr.To[int32](1),
						},
					},
				},
			}
			expectPodMemoryMi(app, 1536, "executor")
		})

		It("should let the CRD overhead win over the sparkConf overhead", func() {
			// CRD overhead = 256m wins over sparkConf overhead = 512m.
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: v1beta2.SparkApplicationTypeJava,
					SparkConf: map[string]string{
						common.SparkExecutorMemoryOverhead: "512m",
					},
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Memory:         ptr.To("1g"),
							MemoryOverhead: ptr.To("256m"),
							Cores:          ptr.To[int32](1),
						},
					},
				},
			}
			expectPodMemoryMi(app, 1280, "executor")
		})

		It("should ignore whitespace around sparkConf overhead values", func() {
			// " 512m " is still 512 MiB.
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: v1beta2.SparkApplicationTypeJava,
					SparkConf: map[string]string{
						common.SparkExecutorMemoryOverhead: " 512m ",
					},
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Memory: ptr.To("1g"),
							Cores:  ptr.To[int32](1),
						},
					},
				},
			}
			expectPodMemoryMi(app, 1536, "executor")
		})
	})

	Describe("overhead factor", func() {
		It("should let the sparkConf factor win over the CRD MemoryOverheadFactor", func() {
			// heap = 4g; factor 0.5 -> 2048 MiB overhead.
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type:                 v1beta2.SparkApplicationTypeJava,
					MemoryOverheadFactor: ptr.To("0.1"),
					SparkConf: map[string]string{
						common.SparkKubernetesMemoryOverheadFactor: "0.5",
					},
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Memory: ptr.To("4g"),
							Cores:  ptr.To[int32](1),
						},
					},
				},
			}
			expectPodMemoryMi(app, 6144, "executor")
		})

		It("should use the CRD MemoryOverheadFactor when the sparkConf factor is absent", func() {
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type:                 v1beta2.SparkApplicationTypeJava,
					MemoryOverheadFactor: ptr.To("0.5"),
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Memory: ptr.To("4g"),
							Cores:  ptr.To[int32](1),
						},
					},
				},
			}
			expectPodMemoryMi(app, 6144, "executor")
		})

		It("should apply the Python default factor when no factor key is set", func() {
			// heap = 1g; factor 0.4 -> 409 MiB overhead.
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: v1beta2.SparkApplicationTypePython,
					Driver: v1beta2.DriverSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Memory: ptr.To("1g"),
							Cores:  ptr.To[int32](1),
						},
					},
				},
			}
			expectPodMemoryMi(app, 1433, "driver")
		})

		It("should use a raw sparkConf factor of 0.5 with a 4g executor, not the JVM default", func() {
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: v1beta2.SparkApplicationTypeJava,
					SparkConf: map[string]string{
						common.SparkKubernetesMemoryOverheadFactor: "0.5",
					},
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Memory: ptr.To("4g"),
							Cores:  ptr.To[int32](1),
						},
					},
				},
			}
			expectPodMemoryMi(app, 6144, "executor")
		})
	})

	Describe("invalid values", func() {
		It("should return an error for an invalid sparkConf memory value", func() {
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: v1beta2.SparkApplicationTypeJava,
					SparkConf: map[string]string{
						common.SparkExecutorMemory: "not-a-number",
					},
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Cores: ptr.To[int32](1),
						},
					},
				},
			}
			_, err := ExecutorPodResourceList(app)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(common.SparkExecutorMemory))
		})

		It("should return an error for an invalid sparkConf factor value", func() {
			app := &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type: v1beta2.SparkApplicationTypeJava,
					SparkConf: map[string]string{
						common.SparkKubernetesMemoryOverheadFactor: "not-a-float",
					},
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Memory: ptr.To("1g"),
							Cores:  ptr.To[int32](1),
						},
					},
				},
			}
			_, err := ExecutorPodResourceList(app)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(common.SparkKubernetesMemoryOverheadFactor))
		})
	})
})

// Per-role sparkConf factor keys introduced in Spark 3.3,
// spark.{driver,executor}.memoryOverheadFactor, take precedence over the
// cluster-wide spark.kubernetes.memoryOverheadFactor key.
var _ = Describe("PerRoleOverheadFactor", func() {
	It("should let the executor per-role key beat the kubernetes-wide key", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkExecutorMemoryOverheadFactor:   "0.5",
					common.SparkKubernetesMemoryOverheadFactor: "0.1",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("4g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 6144, "executor")
	})

	It("should let the driver per-role key beat the kubernetes-wide key", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkDriverMemoryOverheadFactor:     "0.5",
					common.SparkKubernetesMemoryOverheadFactor: "0.1",
				},
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("4g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 6144, "driver")
	})

	It("should apply the executor per-role key only to the executor", func() {
		// executor: 4096 + 2048 = 6144 MiB; driver keeps the JVM default:
		// 4096 + max(409, 384) = 4505 MiB.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkExecutorMemoryOverheadFactor: "0.5",
				},
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("4g"),
						Cores:  ptr.To[int32](1),
					},
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("4g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 6144, "executor")
		expectPodMemoryMi(app, 4505, "driver")
	})

	It("should apply the driver per-role key only to the driver", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkDriverMemoryOverheadFactor: "0.5",
				},
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("4g"),
						Cores:  ptr.To[int32](1),
					},
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("4g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 6144, "driver")
		expectPodMemoryMi(app, 4505, "executor")
	})

	It("should let the per-role key beat the CRD MemoryOverheadFactor", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type:                 v1beta2.SparkApplicationTypeJava,
				MemoryOverheadFactor: ptr.To("0.1"),
				SparkConf: map[string]string{
					common.SparkExecutorMemoryOverheadFactor: "0.5",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("4g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 6144, "executor")
	})

	It("should return an error naming the key for an invalid executor per-role factor", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkExecutorMemoryOverheadFactor: "not-a-float",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		_, err := ExecutorPodResourceList(app)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(common.SparkExecutorMemoryOverheadFactor))
	})

	It("should return an error naming the key for an invalid driver per-role factor", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkDriverMemoryOverheadFactor: "bad",
				},
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		_, err := DriverPodResourceList(app)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(common.SparkDriverMemoryOverheadFactor))
	})
})

var _ = Describe("OverheadFactorValidation", func() {
	factorApp := func(value string, key string) *v1beta2.SparkApplication {
		if key == "spec.MemoryOverheadFactor" {
			return &v1beta2.SparkApplication{
				Spec: v1beta2.SparkApplicationSpec{
					Type:                 v1beta2.SparkApplicationTypeJava,
					MemoryOverheadFactor: ptr.To(value),
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Memory: ptr.To("1g"),
							Cores:  ptr.To[int32](1),
						},
					},
				},
			}
		}
		return &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type:      v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{key: value},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
	}

	DescribeTable("should reject the invalid overhead factor",
		func(value string, key string, wantInError string) {
			_, err := ExecutorPodResourceList(factorApp(value, key))
			Expect(err).To(HaveOccurred(), "expected an error for factor %q", value)
			Expect(err.Error()).To(ContainSubstring(wantInError))
		},
		Entry("NaN via per-role key", "NaN", common.SparkExecutorMemoryOverheadFactor, common.SparkExecutorMemoryOverheadFactor),
		Entry("Inf via per-role key", "Inf", common.SparkExecutorMemoryOverheadFactor, common.SparkExecutorMemoryOverheadFactor),
		Entry("+Inf via per-role key", "+Inf", common.SparkExecutorMemoryOverheadFactor, common.SparkExecutorMemoryOverheadFactor),
		Entry("-Inf via cluster-wide key", "-Inf", common.SparkKubernetesMemoryOverheadFactor, common.SparkKubernetesMemoryOverheadFactor),
		Entry("negative via per-role key", "-0.1", common.SparkExecutorMemoryOverheadFactor, common.SparkExecutorMemoryOverheadFactor),
		Entry("negative via cluster-wide key", "-1", common.SparkKubernetesMemoryOverheadFactor, common.SparkKubernetesMemoryOverheadFactor),
		Entry("too large via per-role key", "1e300", common.SparkExecutorMemoryOverheadFactor, common.SparkExecutorMemoryOverheadFactor),
		Entry("too large via cluster-wide key", "1000.5", common.SparkKubernetesMemoryOverheadFactor, common.SparkKubernetesMemoryOverheadFactor),
		Entry("negative via CRD field", "-0.5", "spec.MemoryOverheadFactor", "spec.memoryOverheadFactor"),
	)
})

// Heap and overhead are each floored to whole MiB before being summed, matching
// Spark, which reads every memory conf as MiB via bytesConf(ByteUnit.MiB).
var _ = Describe("PerComponentMiBRounding", func() {
	It("should floor a non-whole-MiB heap and overhead separately to 1408Mi", func() {
		// 1049088k and 393728k are each 1024/384 MiB plus 522240 bytes;
		// flooring the byte sum instead would give 1409 MiB.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory:         ptr.To("1049088k"),
						MemoryOverhead: ptr.To("393728k"),
						Cores:          ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 1408, "executor")
	})

	It("should floor a non-whole-MiB heap before applying the JVM factor", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1049088k"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 1408, "executor")
	})

	It("should floor a non-whole-MiB heap before applying the Python factor", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypePython,
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1049088k"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 1433, "executor")
	})

	It("should floor a non-whole-MiB sparkConf overhead on its own", func() {
		// heap = 2g; sparkConf overhead 1049088k floors to 1024 MiB.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkExecutorMemoryOverhead: "1049088k",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("2g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 3072, "executor")
	})
})

// spark.{driver,executor}.minMemoryOverhead (Spark 4+, SPARK-47208) only apply
// when no explicit overhead is set.
var _ = Describe("MinMemoryOverhead", func() {
	It("should let the executor minMemoryOverhead raise the overhead floor", func() {
		// heap = 1g; spark.executor.minMemoryOverhead=1g -> 2048 MiB total.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkExecutorMinMemoryOverhead: "1g",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 2048, "executor")
	})

	It("should let the driver minMemoryOverhead raise the overhead floor", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkDriverMinMemoryOverhead: "1g",
				},
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 2048, "driver")
	})

	It("should not leak the executor minMemoryOverhead into the driver", func() {
		// executor = 2048 MiB; driver keeps the 384 MiB default floor.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkExecutorMinMemoryOverhead: "1g",
				},
				Driver: v1beta2.DriverSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 2048, "executor")
		expectPodMemoryMi(app, 1408, "driver")
	})

	It("should treat a bare-number minMemoryOverhead as MiB", func() {
		// "512" means 512 MiB, above the JVM factor product of 102 MiB.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkExecutorMinMemoryOverhead: "512",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 1536, "executor")
	})

	It("should let an explicit overhead ignore the minimum", func() {
		// Explicit overhead = 256m is used as-is; the 1g minimum is not applied.
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkExecutorMinMemoryOverhead: "1g",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory:         ptr.To("1g"),
						MemoryOverhead: ptr.To("256m"),
						Cores:          ptr.To[int32](1),
					},
				},
			},
		}
		expectPodMemoryMi(app, 1280, "executor")
	})

	It("should return an error naming the key for an invalid minMemoryOverhead", func() {
		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Type: v1beta2.SparkApplicationTypeJava,
				SparkConf: map[string]string{
					common.SparkExecutorMinMemoryOverhead: "not-a-number",
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Memory: ptr.To("1g"),
						Cores:  ptr.To[int32](1),
					},
				},
			},
		}
		_, err := ExecutorPodResourceList(app)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(common.SparkExecutorMinMemoryOverhead))
	})
})

// Memory omitted in both the CRD and sparkConf: the resolver must fall back to
// Spark's own default 1 GiB heap, per role and language default factor.
var _ = Describe("DefaultHeapWhenMemoryOmitted", func() {
	It("should default a JVM driver with no memory set to 1408Mi", func() {
		// 1024 MiB heap + max(102, 384) = 384 MiB overhead.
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

	It("should default a JVM executor with no memory set to 1408Mi", func() {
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

	It("should default a Python executor with no memory set to 1433Mi", func() {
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
})

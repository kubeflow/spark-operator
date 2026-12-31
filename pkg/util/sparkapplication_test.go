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

package util_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
	"github.com/kubeflow/spark-operator/v2/pkg/util"
)

var _ = Describe("GetDriverPodName", func() {
	Context("SparkApplication without driver pod name field and driver pod name conf", func() {
		app := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
		}

		It("Should return the default driver pod name", func() {
			Expect(util.GetDriverPodName(app)).To(Equal("test-app-driver"))
		})
	})

	Context("SparkApplication with only driver pod name field", func() {
		driverPodName := "test-app-driver-pod"
		app := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
			Spec: v1beta2.SparkApplicationSpec{
				Driver: v1beta2.DriverSpec{
					PodName: &driverPodName,
				},
			},
		}

		It("Should return the driver pod name from driver spec", func() {
			Expect(util.GetDriverPodName(app)).To(Equal(driverPodName))
		})
	})

	Context("SparkApplication with only driver pod name conf", func() {
		driverPodName := "test-app-driver-pod"
		app := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
			Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					common.SparkKubernetesDriverPodName: driverPodName,
				},
			},
		}

		It("Should return the driver name from spark conf", func() {
			Expect(util.GetDriverPodName(app)).To(Equal(driverPodName))
		})
	})

	Context("SparkApplication with both driver pod name field and driver pod name conf", func() {
		driverPodName1 := "test-app-driver-1"
		driverPodName2 := "test-app-driver-2"
		app := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
			Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					common.SparkKubernetesDriverPodName: driverPodName1,
				},
				Driver: v1beta2.DriverSpec{
					PodName: &driverPodName2,
				},
			},
		}

		It("Should return the driver pod name from driver spec", func() {
			Expect(util.GetDriverPodName(app)).To(Equal(driverPodName2))
		})
	})
})

var _ = Describe("GetApplicationState", func() {
	Context("SparkApplication with completed state", func() {
		app := &v1beta2.SparkApplication{
			Status: v1beta2.SparkApplicationStatus{
				AppState: v1beta2.ApplicationState{
					State: v1beta2.ApplicationStateCompleted,
				},
			},
		}

		It("Should return completed state", func() {
			Expect(util.GetApplicationState(app)).To(Equal(v1beta2.ApplicationStateCompleted))
		})
	})
})

var _ = Describe("IsExpired", func() {
	terminatedApp := func(sinceTermination time.Duration) *v1beta2.SparkApplication {
		return &v1beta2.SparkApplication{
			Status: v1beta2.SparkApplicationStatus{
				TerminationTime: metav1.NewTime(time.Now().Add(-sinceTermination)),
			},
		}
	}

	Context("with a nil TTL", func() {
		It("never expires", func() {
			Expect(util.IsExpired(terminatedApp(time.Hour), nil)).To(BeFalse())
		})
	})

	Context("with a positive TTL", func() {
		It("returns false before the TTL elapses", func() {
			Expect(util.IsExpired(terminatedApp(30*time.Minute), ptr.To[int64](3600))).To(BeFalse())
		})

		It("returns true after the TTL elapses", func() {
			Expect(util.IsExpired(terminatedApp(2*time.Hour), ptr.To[int64](3600))).To(BeTrue())
		})
	})

	Context("with a non-positive TTL on a terminated app", func() {
		It("expires immediately for a zero TTL", func() {
			Expect(util.IsExpired(terminatedApp(time.Second), ptr.To[int64](0))).To(BeTrue())
		})

		It("expires immediately for a negative TTL", func() {
			Expect(util.IsExpired(terminatedApp(time.Second), ptr.To[int64](-5))).To(BeTrue())
		})
	})

	Context("with no termination time", func() {
		It("does not expire even for a zero TTL", func() {
			app := &v1beta2.SparkApplication{}
			Expect(util.IsExpired(app, ptr.To[int64](0))).To(BeFalse())
		})
	})
})

var _ = Describe("EffectiveTimeToLiveSeconds", func() {
	appWithTTL := func(ttl *int64) *v1beta2.SparkApplication {
		return &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{TimeToLiveSeconds: ttl},
		}
	}

	Context("when the user sets spec.timeToLiveSeconds > 0", func() {
		It("returns the user value regardless of the default", func() {
			ttl, usedDefault := util.EffectiveTimeToLiveSeconds(appWithTTL(ptr.To[int64](3600)), 60)
			Expect(ttl).NotTo(BeNil())
			Expect(*ttl).To(Equal(int64(3600)))
			Expect(usedDefault).To(BeFalse())
		})
	})

	Context("when the user sets a non-positive spec.timeToLiveSeconds", func() {
		It("returns the user value as-is (explicit immediate expiry wins over the default)", func() {
			ttl, usedDefault := util.EffectiveTimeToLiveSeconds(appWithTTL(ptr.To[int64](0)), 60)
			Expect(ttl).NotTo(BeNil())
			Expect(*ttl).To(Equal(int64(0)))
			Expect(usedDefault).To(BeFalse())

			ttl, usedDefault = util.EffectiveTimeToLiveSeconds(appWithTTL(ptr.To[int64](-5)), 60)
			Expect(ttl).NotTo(BeNil())
			Expect(*ttl).To(Equal(int64(-5)))
			Expect(usedDefault).To(BeFalse())
		})
	})

	Context("when no user TTL is set", func() {
		It("returns the default and reports usedDefault=true", func() {
			ttl, usedDefault := util.EffectiveTimeToLiveSeconds(appWithTTL(nil), 60)
			Expect(ttl).NotTo(BeNil())
			Expect(*ttl).To(Equal(int64(60)))
			Expect(usedDefault).To(BeTrue())
		})

		It("returns nil when the default is not positive", func() {
			ttl, usedDefault := util.EffectiveTimeToLiveSeconds(appWithTTL(nil), 0)
			Expect(ttl).To(BeNil())
			Expect(usedDefault).To(BeFalse())
		})
	})
})

var _ = Describe("IsDriverRunning", func() {
	Context("SparkApplication with completed state", func() {
		app := &v1beta2.SparkApplication{
			Status: v1beta2.SparkApplicationStatus{
				AppState: v1beta2.ApplicationState{
					State: v1beta2.ApplicationStateCompleted,
				},
			},
		}

		It("Should return false", func() {
			Expect(util.IsDriverRunning(app)).To(BeFalse())
		})
	})

	Context("SparkApplication with running state", func() {
		app := &v1beta2.SparkApplication{
			Status: v1beta2.SparkApplicationStatus{
				AppState: v1beta2.ApplicationState{
					State: v1beta2.ApplicationStateRunning,
				},
			},
		}

		It("Should return true", func() {
			Expect(util.IsDriverRunning(app)).To(BeTrue())
		})
	})
})

var _ = Describe("GetLocalVolumes", func() {
	Context("SparkApplication with local volumes", func() {
		volume1 := corev1.Volume{
			Name: "local-volume",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: "/tmp",
				},
			},
		}

		volume2 := corev1.Volume{
			Name: "spark-local-dir-1",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: "/mnt/spark-local-dir-1",
				},
			},
		}

		volume3 := corev1.Volume{
			Name: "spark-local-dir-2",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: "/mnt/spark-local-dir-2",
				},
			},
		}

		app := &v1beta2.SparkApplication{
			Spec: v1beta2.SparkApplicationSpec{
				Volumes: []corev1.Volume{
					volume1,
					volume2,
					volume3,
				},
			},
		}

		It("Should return volumes with the correct prefix", func() {
			volumes := util.GetLocalVolumes(app)
			expected := map[string]corev1.Volume{
				volume2.Name: volume2,
				volume3.Name: volume3,
			}
			Expect(volumes).To(Equal(expected))
		})
	})
})

var _ = Describe("GetDefaultUIServiceName", func() {
	app := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "test-namespace",
		},
	}

	It("Should return the default UI service name", func() {
		Expect(util.GetDefaultUIServiceName(app)).To(Equal("test-app-ui-svc"))
	})

	appWithLongName := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app-with-a-long-name-that-would-be-over-63-characters",
			Namespace: "test-namespace",
		},
	}

	It("Should truncate the app name so the service name is below 63 characters", func() {
		serviceName := util.GetDefaultUIServiceName(appWithLongName)
		Expect(len(serviceName)).To(BeNumerically("<=", 63))
		Expect(serviceName).To(HavePrefix(appWithLongName.Name[:47]))
		Expect(serviceName).To(HaveSuffix("-ui-svc"))
	})
})

var _ = Describe("GetDefaultUIIngressName", func() {
	app := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "test-namespace",
		},
	}

	It("Should return the default UI ingress name", func() {
		Expect(util.GetDefaultUIIngressName(app)).To(Equal("test-app-ui-ingress"))
	})

	appWithLongName := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app-with-a-long-name-that-would-be-over-63-characters",
			Namespace: "test-namespace",
		},
	}

	It("Should truncate the app name so the ingress name is below 63 characters", func() {
		serviceName := util.GetDefaultUIIngressName(appWithLongName)
		Expect(len(serviceName)).To(BeNumerically("<=", 63))
		Expect(serviceName).To(HavePrefix(appWithLongName.Name[:42]))
		Expect(serviceName).To(HaveSuffix("-ui-ingress"))
	})
})

var _ = Describe("IsDriverTerminated", func() {
	It("Should check whether driver is terminated", func() {
		Expect(util.IsDriverTerminated(v1beta2.DriverStatePending)).To(BeFalse())
		Expect(util.IsDriverTerminated(v1beta2.DriverStateRunning)).To(BeFalse())
		Expect(util.IsDriverTerminated(v1beta2.DriverStateCompleted)).To(BeTrue())
		Expect(util.IsDriverTerminated(v1beta2.DriverStateFailed)).To(BeTrue())
		Expect(util.IsDriverTerminated(v1beta2.DriverStateUnknown)).To(BeFalse())
	})
})

var _ = Describe("IsExecutorTerminated", func() {
	It("Should check whether executor is terminated", func() {
		Expect(util.IsExecutorTerminated(v1beta2.ExecutorStatePending)).To(BeFalse())
		Expect(util.IsExecutorTerminated(v1beta2.ExecutorStateRunning)).To(BeFalse())
		Expect(util.IsExecutorTerminated(v1beta2.ExecutorStateCompleted)).To(BeTrue())
		Expect(util.IsExecutorTerminated(v1beta2.ExecutorStateFailed)).To(BeTrue())
		Expect(util.IsExecutorTerminated(v1beta2.ExecutorStateUnknown)).To(BeFalse())
	})
})

var _ = Describe("DriverStateToApplicationState", func() {
	It("Should convert driver state to application state correctly", func() {
		Expect(util.DriverStateToApplicationState(v1beta2.DriverStatePending)).To(Equal(v1beta2.ApplicationStateSubmitted))
		Expect(util.DriverStateToApplicationState(v1beta2.DriverStateRunning)).To(Equal(v1beta2.ApplicationStateRunning))
		Expect(util.DriverStateToApplicationState(v1beta2.DriverStateCompleted)).To(Equal(v1beta2.ApplicationStateSucceeding))
		Expect(util.DriverStateToApplicationState(v1beta2.DriverStateFailed)).To(Equal(v1beta2.ApplicationStateFailing))
		Expect(util.DriverStateToApplicationState(v1beta2.DriverStateUnknown)).To(Equal(v1beta2.ApplicationStateUnknown))
	})
})

var _ = Describe("Check if IsDynamicAllocationEnabled", func() {
	Context("when app.Spec.DynamicAllocation is True", func() {
		app := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
			Spec: v1beta2.SparkApplicationSpec{
				DynamicAllocation: &v1beta2.DynamicAllocation{
					Enabled: true,
				},
			},
		}
		It("Should return true", func() {
			Expect(util.IsDynamicAllocationEnabled(app)).To(BeTrue())
		})
	})
	Context("when app.Spec.DynamicAllocation is nil but True in app.Spec.SparkConf", func() {
		app := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
			Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					"spark.dynamicAllocation.enabled": "true",
				},
			},
		}
		It("Should return true", func() {
			Expect(util.IsDynamicAllocationEnabled(app)).To(BeTrue())
		})
	})
	Context("when app.Spec.DynamicAllocation is nil and not set in app.Spec.SparkConf", func() {
		app := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
		}
		It("Should return false", func() {
			Expect(util.IsDynamicAllocationEnabled(app)).To(BeFalse())
		})
	})
	Context("when app.Spec.DynamicAllocation is True but false in app.Spec.SparkConf", func() {
		app := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
			Spec: v1beta2.SparkApplicationSpec{
				DynamicAllocation: &v1beta2.DynamicAllocation{
					Enabled: true,
				},
				SparkConf: map[string]string{
					"spark.dynamicAllocation.enabled": "false",
				},
			},
		}
		It("Should return true because app.Spec.DynamicAllocation configs will take precedence over "+
			"app.Spec.SparkConf configs", func() {
			Expect(util.IsDynamicAllocationEnabled(app)).To(BeTrue())
		})
	})
})

var _ = Describe("GetExecutorRequestResource", func() {
	Context("when Executor.Instances is nil (dynamic allocation enabled)", func() {
		app := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
			Spec: v1beta2.SparkApplicationSpec{
				DynamicAllocation: &v1beta2.DynamicAllocation{
					Enabled:      true,
					MinExecutors: ptr.To[int32](1),
					MaxExecutors: ptr.To[int32](10),
				},
				Executor: v1beta2.ExecutorSpec{
					SparkPodSpec: v1beta2.SparkPodSpec{
						Cores:  ptr.To[int32](1),
						Memory: ptr.To("1g"),
					},
				},
			},
		}

		It("Should return resource list based on initial executor count without panicking", func() {
			v1beta2.SetSparkApplicationDefaults(app)
			Expect(app.Spec.Executor.Instances).To(BeNil())
			Expect(func() { util.GetExecutorRequestResource(app) }).NotTo(Panic())
			resources := util.GetExecutorRequestResource(app)
			Expect(resources).NotTo(BeEmpty())
		})
	})

	Context("when Executor.Instances is set", func() {
		app := &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
			Spec: v1beta2.SparkApplicationSpec{
				Executor: v1beta2.ExecutorSpec{
					Instances: ptr.To[int32](2),
					SparkPodSpec: v1beta2.SparkPodSpec{
						Cores:  ptr.To[int32](1),
						Memory: ptr.To("1g"),
					},
				},
			},
		}

		It("Should return aggregated resources for all instances", func() {
			resources := util.GetExecutorRequestResource(app)
			Expect(resources).NotTo(BeEmpty())
		})
	})
})

var _ = Describe("ApplyDefaultDriverServiceAccount", func() {
	newApp := func() *v1beta2.SparkApplication {
		return &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
		}
	}

	Context("No default service account configured", func() {
		It("Should return the application unchanged", func() {
			app := newApp()
			Expect(util.ApplyDefaultDriverServiceAccount(app, "")).To(BeIdenticalTo(app))
			Expect(app.Spec.Driver.ServiceAccount).To(BeNil())
		})
	})

	Context("SparkApplication without a driver service account", func() {
		It("Should apply the default service account", func() {
			app := newApp()
			got := util.ApplyDefaultDriverServiceAccount(app, "spark-operator-spark")
			Expect(got).NotTo(BeIdenticalTo(app))
			Expect(*got.Spec.Driver.ServiceAccount).To(Equal("spark-operator-spark"))
			Expect(app.Spec.Driver.ServiceAccount).To(BeNil(), "the original application must not be mutated")
		})
	})

	Context("SparkApplication with an empty driver service account", func() {
		It("Should apply the default service account", func() {
			app := newApp()
			app.Spec.Driver.ServiceAccount = ptr.To("")
			got := util.ApplyDefaultDriverServiceAccount(app, "spark-operator-spark")
			Expect(*got.Spec.Driver.ServiceAccount).To(Equal("spark-operator-spark"))
		})
	})

	Context("SparkApplication with a driver service account", func() {
		It("Should return the application unchanged", func() {
			app := newApp()
			app.Spec.Driver.ServiceAccount = ptr.To("custom-sa")
			Expect(util.ApplyDefaultDriverServiceAccount(app, "spark-operator-spark")).To(BeIdenticalTo(app))
		})
	})

	Context("SparkApplication with a service account in the driver pod template", func() {
		It("Should return the application unchanged", func() {
			app := newApp()
			app.Spec.Driver.Template = &corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					ServiceAccountName: "template-sa",
				},
			}
			got := util.ApplyDefaultDriverServiceAccount(app, "spark-operator-spark")
			Expect(got).To(BeIdenticalTo(app))
			Expect(got.Spec.Driver.ServiceAccount).To(BeNil())
		})
	})

	Context("SparkApplication with both a driver service account and a pod template service account", func() {
		It("Should prefer the driver service account", func() {
			app := newApp()
			app.Spec.Driver.ServiceAccount = ptr.To("custom-sa")
			app.Spec.Driver.Template = &corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					ServiceAccountName: "template-sa",
				},
			}
			got := util.ApplyDefaultDriverServiceAccount(app, "spark-operator-spark")
			Expect(*got.Spec.Driver.ServiceAccount).To(Equal("custom-sa"))
		})
	})
})

var _ = Describe("TimeUntilNextRetryDue", func() {
	newApp := func(state v1beta2.ApplicationStateType, attempts int32, lastAttempt time.Time) *v1beta2.SparkApplication {
		return &v1beta2.SparkApplication{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-app",
				Namespace: "test-namespace",
			},
			Status: v1beta2.SparkApplicationStatus{
				AppState:                  v1beta2.ApplicationState{State: state},
				SubmissionAttempts:        attempts,
				LastSubmissionAttemptTime: metav1.NewTime(lastAttempt),
			},
		}
	}

	defaultInterval := time.Duration(v1beta2.DefaultRestartPolicyRetryIntervalSeconds) * time.Second

	Context("retry interval is not set", func() {
		It("Should fall back to the default interval for a failing application", func() {
			app := newApp(v1beta2.ApplicationStateFailing, 1, time.Now())

			got, err := util.TimeUntilNextRetryDue(app)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNumerically("~", defaultInterval, time.Second))
		})

		It("Should fall back to the default interval for a failed submission", func() {
			app := newApp(v1beta2.ApplicationStateFailedSubmission, 2, time.Now())

			got, err := util.TimeUntilNextRetryDue(app)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNumerically("~", 2*defaultInterval, time.Second))
		})
	})

	Context("retry interval is set", func() {
		It("Should use OnFailureRetryInterval with linear backoff for a failing application", func() {
			app := newApp(v1beta2.ApplicationStateFailing, 3, time.Now().Add(-5*time.Second))
			app.Spec.RestartPolicy.OnFailureRetryInterval = ptr.To[int64](10)
			app.Spec.RestartPolicy.OnSubmissionFailureRetryInterval = ptr.To[int64](100)

			got, err := util.TimeUntilNextRetryDue(app)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNumerically("~", 25*time.Second, time.Second))
		})

		It("Should use OnSubmissionFailureRetryInterval for a failed submission", func() {
			app := newApp(v1beta2.ApplicationStateFailedSubmission, 1, time.Now())
			app.Spec.RestartPolicy.OnFailureRetryInterval = ptr.To[int64](100)
			app.Spec.RestartPolicy.OnSubmissionFailureRetryInterval = ptr.To[int64](2)

			got, err := util.TimeUntilNextRetryDue(app)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNumerically("~", 2*time.Second, time.Second))
		})

		It("Should return a non-positive duration once the retry is due", func() {
			app := newApp(v1beta2.ApplicationStateFailing, 1, time.Now().Add(-time.Minute))
			app.Spec.RestartPolicy.OnFailureRetryInterval = ptr.To[int64](5)

			got, err := util.TimeUntilNextRetryDue(app)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNumerically("<=", 0))
		})
	})

	Context("termination time is set", func() {
		It("Should wait from the end of the run when it ran longer than the interval", func() {
			app := newApp(v1beta2.ApplicationStateFailing, 2, time.Now().Add(-time.Hour))
			app.Status.TerminationTime = metav1.NewTime(time.Now().Add(-5 * time.Second))
			app.Spec.RestartPolicy.OnFailureRetryInterval = ptr.To[int64](10)

			got, err := util.TimeUntilNextRetryDue(app)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNumerically("~", 15*time.Second, time.Second))
		})

		It("Should ignore a termination time left over from an earlier run", func() {
			app := newApp(v1beta2.ApplicationStateFailing, 1, time.Now())
			app.Status.TerminationTime = metav1.NewTime(time.Now().Add(-time.Hour))
			app.Spec.RestartPolicy.OnFailureRetryInterval = ptr.To[int64](10)

			got, err := util.TimeUntilNextRetryDue(app)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNumerically("~", 10*time.Second, time.Second))
		})

		It("Should still wait from the last attempt for a failed submission", func() {
			app := newApp(v1beta2.ApplicationStateFailedSubmission, 1, time.Now().Add(-5*time.Second))
			app.Status.TerminationTime = metav1.Now()
			app.Spec.RestartPolicy.OnSubmissionFailureRetryInterval = ptr.To[int64](10)

			got, err := util.TimeUntilNextRetryDue(app)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(BeNumerically("~", 5*time.Second, time.Second))
		})
	})

	Context("status is incomplete", func() {
		It("Should return an error when there is no last submission attempt time", func() {
			app := newApp(v1beta2.ApplicationStateFailing, 1, time.Time{})

			_, err := util.TimeUntilNextRetryDue(app)
			Expect(err).To(HaveOccurred())
		})

		It("Should return an error when no submission attempt was made", func() {
			app := newApp(v1beta2.ApplicationStateFailing, 0, time.Now())

			_, err := util.TimeUntilNextRetryDue(app)
			Expect(err).To(HaveOccurred())
		})
	})
})

var _ = Describe("GetInitialExecutorNumber", func() {
	DescribeTable("Should return the correct initial executor count",
		func(app *v1beta2.SparkApplication, expected int32) {
			Expect(util.GetInitialExecutorNumber(app)).To(Equal(expected))
		},

		// --- Dynamic allocation disabled ---

		Entry("disabled, no instances set: default 2",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{}},
			int32(2),
		),
		Entry("disabled, instances set via CRD",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				Executor: v1beta2.ExecutorSpec{Instances: ptr.To[int32](5)},
			}},
			int32(5),
		),
		Entry("disabled, instances set via sparkConf only",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{common.SparkExecutorInstances: "7"},
			}},
			int32(7),
		),
		Entry("disabled, both CRD and sparkConf set: CRD wins",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				Executor:  v1beta2.ExecutorSpec{Instances: ptr.To[int32](3)},
				SparkConf: map[string]string{common.SparkExecutorInstances: "99"},
			}},
			int32(3),
		),
		Entry("disabled, sparkConf instances value is non-integer: ignored, default 2",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{common.SparkExecutorInstances: "not-a-number"},
			}},
			int32(2),
		),

		// --- Dynamic allocation enabled via CRD ---

		Entry("dynamic via CRD, nothing else set: 0",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				DynamicAllocation: &v1beta2.DynamicAllocation{Enabled: true},
			}},
			int32(0),
		),
		Entry("dynamic via CRD, minExecutors=3, no initialExecutors: initialExecutors=minExecutors=3",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				DynamicAllocation: &v1beta2.DynamicAllocation{
					Enabled:      true,
					MinExecutors: ptr.To[int32](3),
				},
			}},
			int32(3),
		),
		Entry("dynamic via CRD, initialExecutors=4 > minExecutors=2: returns 4",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				DynamicAllocation: &v1beta2.DynamicAllocation{
					Enabled:          true,
					MinExecutors:     ptr.To[int32](2),
					InitialExecutors: ptr.To[int32](4),
				},
			}},
			int32(4),
		),
		Entry("dynamic via CRD, instances=5 > initialExecutors=4 > minExecutors=2: returns 5",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				Executor: v1beta2.ExecutorSpec{Instances: ptr.To[int32](5)},
				DynamicAllocation: &v1beta2.DynamicAllocation{
					Enabled:          true,
					MinExecutors:     ptr.To[int32](2),
					InitialExecutors: ptr.To[int32](4),
				},
			}},
			int32(5),
		),

		// --- Dynamic allocation enabled via sparkConf only ---

		Entry("dynamic via sparkConf only, nothing else set: 0",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					common.SparkDynamicAllocationEnabled: "true",
				},
			}},
			int32(0),
		),
		Entry("dynamic via sparkConf, minExecutors from sparkConf",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					common.SparkDynamicAllocationEnabled:      "true",
					common.SparkDynamicAllocationMinExecutors: "3",
				},
			}},
			int32(3),
		),
		Entry("dynamic via sparkConf, initialExecutors=6 > minExecutors=3 from sparkConf",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					common.SparkDynamicAllocationEnabled:          "true",
					common.SparkDynamicAllocationMinExecutors:     "3",
					common.SparkDynamicAllocationInitialExecutors: "6",
				},
			}},
			int32(6),
		),
		Entry("dynamic via sparkConf, CRD instances=8 is the max over sparkConf initial=6",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				Executor: v1beta2.ExecutorSpec{Instances: ptr.To[int32](8)},
				SparkConf: map[string]string{
					common.SparkDynamicAllocationEnabled:          "true",
					common.SparkDynamicAllocationMinExecutors:     "3",
					common.SparkDynamicAllocationInitialExecutors: "6",
				},
			}},
			int32(8),
		),

		// --- Mixed CRD and sparkConf: CRD wins ---

		Entry("dynamic enabled via CRD, minExecutors from CRD overrides sparkConf",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				DynamicAllocation: &v1beta2.DynamicAllocation{
					Enabled:      true,
					MinExecutors: ptr.To[int32](2),
				},
				SparkConf: map[string]string{
					common.SparkDynamicAllocationMinExecutors: "99",
				},
			}},
			int32(2),
		),
		Entry("dynamic enabled via CRD, initialExecutors from CRD overrides sparkConf",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				DynamicAllocation: &v1beta2.DynamicAllocation{
					Enabled:          true,
					InitialExecutors: ptr.To[int32](4),
				},
				SparkConf: map[string]string{
					common.SparkDynamicAllocationInitialExecutors: "99",
				},
			}},
			int32(4),
		),

		// --- Invalid sparkConf values are ignored ---

		Entry("dynamic via sparkConf, invalid minExecutors ignored: 0",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					common.SparkDynamicAllocationEnabled:      "true",
					common.SparkDynamicAllocationMinExecutors: "bad",
				},
			}},
			int32(0),
		),

		// --- Negative values ---

		// Negative sparkConf instances with dynamic allocation disabled: sparkConfInt32
		// rejects negatives (returns (0, false)), so instancesSet stays false -> default 2.
		Entry("disabled, sparkConf instances=-1: negative rejected, default 2",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					common.SparkExecutorInstances: "-1",
				},
			}},
			int32(2),
		),
		// Negative CRD instances (bypasses webhook min=1 validation) with dynamic
		// allocation disabled: clamped to 0.
		Entry("disabled, negative CRD instances: clamped to 0",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				Executor: v1beta2.ExecutorSpec{Instances: ptr.To[int32](-3)},
			}},
			int32(0),
		),

		// --- Dynamic allocation on, instances only in sparkConf, larger than min/initial ---

		// Dynamic allocation via sparkConf, spark.executor.instances in sparkConf only,
		// value larger than min and initial: max should win.
		Entry("dynamic via sparkConf, sparkConf instances=10 > initial=6 > min=3",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					common.SparkDynamicAllocationEnabled:          "true",
					common.SparkExecutorInstances:                 "10",
					common.SparkDynamicAllocationMinExecutors:     "3",
					common.SparkDynamicAllocationInitialExecutors: "6",
				},
			}},
			int32(10),
		),

		// --- effectiveDynamicAllocationEnabled: spec disabled + sparkConf true ---

		// spec.DynamicAllocation.Enabled=false + sparkConf true: sparkConf wins (CRD does not
		// emit spark.dynamicAllocation.enabled, so the sparkConf value reaches Spark).
		Entry("spec disabled + sparkConf true: sparkConf enables dynamic allocation",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				DynamicAllocation: &v1beta2.DynamicAllocation{
					Enabled:      false,
					MinExecutors: ptr.To[int32](2),
				},
				SparkConf: map[string]string{
					common.SparkDynamicAllocationEnabled:      "true",
					common.SparkDynamicAllocationMinExecutors: "2",
				},
			}},
			int32(2),
		),

		// spec enabled + sparkConf false: CRD wins, dynamic allocation is active.
		Entry("spec enabled + sparkConf false: CRD wins, dynamic allocation active",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				DynamicAllocation: &v1beta2.DynamicAllocation{
					Enabled:          true,
					MinExecutors:     ptr.To[int32](1),
					InitialExecutors: ptr.To[int32](3),
				},
				SparkConf: map[string]string{
					common.SparkDynamicAllocationEnabled: "false",
				},
			}},
			int32(3),
		),

		// spec nil + sparkConf "False": "False" parses to false, dynamic allocation off.
		Entry("spec nil + sparkConf False: dynamic allocation disabled, default 2",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					common.SparkDynamicAllocationEnabled: "False",
				},
			}},
			int32(2),
		),

		// Neither spec nor sparkConf: dynamic allocation disabled, default 2.
		Entry("neither spec nor sparkConf: dynamic allocation disabled, default 2",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{}},
			int32(2),
		),

		// --- Whitespace trimming in sparkConfInt32 ---

		// Padded sparkConf values must be trimmed before parsing.
		Entry("padded sparkConf instances \" 5 \": trimmed and parsed correctly",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					common.SparkExecutorInstances: " 5 ",
				},
			}},
			int32(5),
		),
		Entry("padded sparkConf dynamic allocation \" true \" enables dynamic allocation",
			&v1beta2.SparkApplication{Spec: v1beta2.SparkApplicationSpec{
				SparkConf: map[string]string{
					common.SparkDynamicAllocationEnabled:      " true ",
					common.SparkDynamicAllocationMinExecutors: " 4 ",
				},
			}},
			int32(4),
		),
	)
})

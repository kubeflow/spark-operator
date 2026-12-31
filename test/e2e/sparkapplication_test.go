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

package e2e_test

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/yaml"
	clientretry "k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
	"github.com/kubeflow/spark-operator/v2/pkg/util"
)

var _ = Describe("Example SparkApplication", func() {
	Context("spark-pi", func() {
		ctx := context.Background()
		path := filepath.Join("..", "..", "examples", "spark-pi.yaml")
		app := &v1beta2.SparkApplication{}

		BeforeEach(func() {
			By("Parsing SparkApplication from file")
			file, err := os.Open(path)
			Expect(err).NotTo(HaveOccurred())
			Expect(file).NotTo(BeNil())

			decoder := yaml.NewYAMLOrJSONDecoder(file, 100)
			Expect(decoder).NotTo(BeNil())
			Expect(decoder.Decode(app)).NotTo(HaveOccurred())

			By("Creating SparkApplication")
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("should complete successfully", func() {
			By("Waiting for SparkApplication to complete")
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(waitForSparkApplicationCompleted(ctx, key)).NotTo(HaveOccurred())

			By("Checking out driver logs")
			driverPodName := util.GetDriverPodName(app)
			bytes, err := clientset.CoreV1().Pods(app.Namespace).GetLogs(driverPodName, &corev1.PodLogOptions{}).Do(ctx).Raw()
			Expect(err).NotTo(HaveOccurred())
			Expect(bytes).NotTo(BeEmpty())
			Expect(strings.Contains(string(bytes), "Pi is roughly 3")).To(BeTrue())
		})
	})

	Context("spark-pi-configmap", func() {
		ctx := context.Background()
		path := filepath.Join("..", "..", "examples", "spark-pi-configmap.yaml")
		app := &v1beta2.SparkApplication{}

		BeforeEach(func() {
			By("Parsing SparkApplication from file")
			file, err := os.Open(path)
			Expect(err).NotTo(HaveOccurred())
			Expect(file).NotTo(BeNil())

			decoder := yaml.NewYAMLOrJSONDecoder(file, 100)
			Expect(decoder).NotTo(BeNil())
			Expect(decoder.Decode(app)).NotTo(HaveOccurred())

			By("Creating ConfigMap")
			for _, volume := range app.Spec.Volumes {
				if volume.ConfigMap != nil {
					configMap := &corev1.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{
							Name:      volume.ConfigMap.Name,
							Namespace: app.Namespace,
						},
					}
					Expect(k8sClient.Create(ctx, configMap)).To(Succeed())
				}
			}

			By("Creating SparkApplication")
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			volumes := app.Spec.Volumes
			By("Deleting SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())

			By("Deleting ConfigMap")
			for _, volume := range volumes {
				if volume.ConfigMap != nil {
					configMap := &corev1.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{
							Name:      volume.ConfigMap.Name,
							Namespace: app.Namespace,
						},
					}
					Expect(k8sClient.Delete(ctx, configMap)).To(Succeed())
				}
			}
		})

		It("Should complete successfully with configmap mounted", func() {
			By("Waiting for SparkApplication to complete")
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(waitForSparkApplicationCompleted(ctx, key)).NotTo(HaveOccurred())

			By("Checking out whether volumes are mounted to driver pod")
			driverPodName := util.GetDriverPodName(app)
			driverPodKey := types.NamespacedName{Namespace: app.Namespace, Name: driverPodName}
			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, driverPodKey, driverPod)).NotTo(HaveOccurred())
			hasVolumes := false
			hasVolumeMounts := false
			for _, volume := range app.Spec.Volumes {
				for _, podVolume := range driverPod.Spec.Volumes {
					if volume.Name == podVolume.Name {
						hasVolumes = true
						break
					}
				}
			}
			for _, volumeMount := range app.Spec.Driver.VolumeMounts {
				for _, container := range driverPod.Spec.Containers {
					if container.Name != common.SparkDriverContainerName {
						continue
					}
					for _, podVolumeMount := range container.VolumeMounts {
						if equality.Semantic.DeepEqual(volumeMount, podVolumeMount) {
							hasVolumeMounts = true
							break
						}
					}
				}
			}
			Expect(hasVolumes).To(BeTrue())
			Expect(hasVolumeMounts).To(BeTrue())

			By("Checking out driver logs")
			bytes, err := clientset.CoreV1().Pods(app.Namespace).GetLogs(driverPodName, &corev1.PodLogOptions{}).Do(ctx).Raw()
			Expect(err).NotTo(HaveOccurred())
			Expect(bytes).NotTo(BeEmpty())
			Expect(strings.Contains(string(bytes), "Pi is roughly 3")).To(BeTrue())
		})
	})

	Context("spark-pi-custom-resource", func() {
		ctx := context.Background()
		path := filepath.Join("..", "..", "examples", "spark-pi-custom-resource.yaml")
		app := &v1beta2.SparkApplication{}

		BeforeEach(func() {
			By("Parsing SparkApplication from file")
			file, err := os.Open(path)
			Expect(err).NotTo(HaveOccurred())
			Expect(file).NotTo(BeNil())

			decoder := yaml.NewYAMLOrJSONDecoder(file, 100)
			Expect(decoder).NotTo(BeNil())
			Expect(decoder.Decode(app)).NotTo(HaveOccurred())

			By("Creating SparkApplication")
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("Should complete successfully", func() {
			By("Waiting for SparkApplication to complete")
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(waitForSparkApplicationCompleted(ctx, key)).NotTo(HaveOccurred())

			By("Checking out whether resource requests and limits of driver pod are set")
			driverPodName := util.GetDriverPodName(app)
			driverPodKey := types.NamespacedName{Namespace: app.Namespace, Name: driverPodName}
			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, driverPodKey, driverPod)).NotTo(HaveOccurred())
			for _, container := range driverPod.Spec.Containers {
				if container.Name != common.SparkDriverContainerName {
					continue
				}
				if app.Spec.Driver.CoreRequest != nil {
					Expect(container.Resources.Requests.Cpu().Equal(resource.MustParse(*app.Spec.Driver.CoreRequest))).To(BeTrue())
				}
				if app.Spec.Driver.CoreLimit != nil {
					Expect(container.Resources.Limits.Cpu().Equal(resource.MustParse(*app.Spec.Driver.CoreLimit))).To(BeTrue())
				}
				Expect(container.Resources.Requests.Memory).NotTo(BeNil())
				Expect(container.Resources.Limits.Memory).NotTo(BeNil())
			}

			By("Checking out driver logs")
			bytes, err := clientset.CoreV1().Pods(app.Namespace).GetLogs(driverPodName, &corev1.PodLogOptions{}).Do(ctx).Raw()
			Expect(err).NotTo(HaveOccurred())
			Expect(bytes).NotTo(BeEmpty())
			Expect(strings.Contains(string(bytes), "Pi is roughly 3")).To(BeTrue())
		})
	})

	Context("spark-pi-pod-template", func() {
		ctx := context.Background()
		path := filepath.Join("..", "..", "examples", "spark-pi-pod-template.yaml")
		var app *v1beta2.SparkApplication
		var others []*unstructured.Unstructured

		BeforeEach(func() {
			By("Parsing objects from file")
			app, others = nil, nil
			file, err := os.Open(path)
			Expect(err).NotTo(HaveOccurred())
			defer func() {
				_ = file.Close()
			}()
			decoder := yaml.NewYAMLOrJSONDecoder(file, 4096)
			for {
				obj := &unstructured.Unstructured{}
				err := decoder.Decode(&obj.Object)
				if err == io.EOF {
					break
				}
				Expect(err).NotTo(HaveOccurred())
				if len(obj.Object) == 0 {
					continue
				}
				if obj.GetKind() == "SparkApplication" {
					app = &v1beta2.SparkApplication{}
					Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, app)).To(Succeed())
					continue
				}
				others = append(others, obj)
			}
			Expect(app).NotTo(BeNil())

			By("Creating ConfigMaps and Secrets")
			for _, obj := range others {
				Expect(k8sClient.Create(ctx, obj)).To(Succeed())
				DeferCleanup(k8sClient.Delete, ctx, obj)
			}

			By("Creating SparkApplication")
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, app)
		})

		It("should apply the pod templates to the driver and executor pods", func() {
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}

			By("Checking an executor pod while the application runs")
			var executorPod *corev1.Pod
			Eventually(func(g Gomega) {
				podList := &corev1.PodList{}
				g.Expect(k8sClient.List(ctx, podList, client.InNamespace(app.Namespace), client.MatchingLabels{
					common.LabelSparkAppName: app.Name,
					common.LabelSparkRole:    common.SparkRoleExecutor,
				})).To(Succeed())
				g.Expect(podList.Items).NotTo(BeEmpty())
				executorPod = &podList.Items[0]
			}).WithTimeout(3 * time.Minute).Should(Succeed())
			expectPodTemplateApplied(executorPod, app.Spec.Executor.Template)
			executor := containerByName(executorPod, app.Spec.Executor.Template.Spec.Containers[0].Name)
			Expect(executor.VolumeMounts).To(ContainElement(HaveField("MountPath", "/mnt/disk1")))

			By("Waiting for SparkApplication to complete")
			Expect(waitForSparkApplicationCompleted(ctx, key)).NotTo(HaveOccurred())

			By("Checking the driver pod")
			driverPodName := util.GetDriverPodName(app)
			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: app.Namespace, Name: driverPodName}, driverPod)).To(Succeed())
			expectPodTemplateApplied(driverPod, app.Spec.Driver.Template)
			driver := containerByName(driverPod, app.Spec.Driver.Template.Spec.Containers[0].Name)
			Expect(driver.Ports).To(ContainElement(HaveField("ContainerPort", int32(12345))))

			By("Checking out driver logs")
			bytes, err := clientset.CoreV1().Pods(app.Namespace).GetLogs(driverPodName, &corev1.PodLogOptions{}).Do(ctx).Raw()
			Expect(err).NotTo(HaveOccurred())
			Expect(string(bytes)).To(ContainSubstring("Pi is roughly 3"))
		})
	})

	Context("spark-pi-dynamic-allocation", func() {
		ctx := context.Background()
		var app *v1beta2.SparkApplication

		BeforeEach(func() {
			app = loadSparkApplication(filepath.Join("..", "..", "examples", "spark-pi-dynamic-allocation.yaml"), "spark-pi-dynamic-allocation")
			Expect(app.Spec.DynamicAllocation).NotTo(BeNil())
			Expect(app.Spec.DynamicAllocation.InitialExecutors).NotTo(BeNil())
			Expect(app.Spec.DynamicAllocation.MinExecutors).NotTo(BeNil())
			Expect(app.Spec.DynamicAllocation.MaxExecutors).NotTo(BeNil())

			By("Creating SparkApplication")
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			By("Deleting SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("should complete with executors within the dynamic allocation bounds", func() {
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			maxExecutors := int(*app.Spec.DynamicAllocation.MaxExecutors)

			By("Counting executor pods until the application completes")
			maxSeen := 0
			Eventually(func(g Gomega) {
				podList := &corev1.PodList{}
				g.Expect(k8sClient.List(ctx, podList, client.InNamespace(app.Namespace), client.MatchingLabels{
					common.LabelSparkAppName: app.Name,
					common.LabelSparkRole:    common.SparkRoleExecutor,
				})).To(Succeed())
				maxSeen = max(maxSeen, len(podList.Items))

				current := &v1beta2.SparkApplication{}
				g.Expect(k8sClient.Get(ctx, key, current)).To(Succeed())
				switch current.Status.AppState.State {
				case v1beta2.ApplicationStateFailed, v1beta2.ApplicationStateFailedSubmission:
					StopTrying("application failed: " + current.Status.AppState.ErrorMessage).Now()
				}
				g.Expect(current.Status.AppState.State).To(Equal(v1beta2.ApplicationStateCompleted))
			}).WithTimeout(WaitTimeout).WithPolling(PollInterval).Should(Succeed())

			Expect(maxSeen).To(BeNumerically(">=", 1))
			Expect(maxSeen).To(BeNumerically("<=", maxExecutors))

			By("Checking the dynamic allocation settings the driver runs with")
			// A static run with the example's single executor would also pass the checks above.
			props := driverSparkProperties(ctx, app)
			Expect(props).To(HaveKeyWithValue(common.SparkDynamicAllocationEnabled, "true"))
			Expect(props).To(HaveKeyWithValue(common.SparkDynamicAllocationInitialExecutors, strconv.Itoa(int(*app.Spec.DynamicAllocation.InitialExecutors))))
			Expect(props).To(HaveKeyWithValue(common.SparkDynamicAllocationMinExecutors, strconv.Itoa(int(*app.Spec.DynamicAllocation.MinExecutors))))
			Expect(props).To(HaveKeyWithValue(common.SparkDynamicAllocationMaxExecutors, strconv.Itoa(maxExecutors)))

			By("Checking out driver logs")
			bytes, err := clientset.CoreV1().Pods(app.Namespace).GetLogs(util.GetDriverPodName(app), &corev1.PodLogOptions{}).Do(ctx).Raw()
			Expect(err).NotTo(HaveOccurred())
			Expect(string(bytes)).To(ContainSubstring("Pi is roughly 3"))
		})
	})

	DescribeTable("memory overhead factor under old and new key names",
		func(name string, setFactor func(app *v1beta2.SparkApplication)) {
			ctx := context.Background()
			app := loadSparkPi(name)
			app.Spec.Driver.Memory = ptr.To("1g")
			app.Spec.Executor.Memory = ptr.To("1g")
			if app.Spec.SparkConf == nil {
				app.Spec.SparkConf = map[string]string{}
			}
			app.Spec.SparkConf["spark.kubernetes.executor.deleteOnTermination"] = "false"
			setFactor(app)

			By("Creating SparkApplication")
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, app)

			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(waitForSparkApplicationCompleted(ctx, key)).NotTo(HaveOccurred())

			// 1g plus 0.5 overhead; the default factor would give 1g + 384Mi.
			want := resource.MustParse("1536Mi")

			By("Checking the driver pod memory request")
			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: app.Namespace, Name: util.GetDriverPodName(app)}, driverPod)).To(Succeed())
			expectMemoryRequest(driverPod, common.SparkDriverContainerName, want)

			By("Checking the executor pod memory requests")
			podList := &corev1.PodList{}
			Expect(k8sClient.List(ctx, podList, client.InNamespace(app.Namespace), client.MatchingLabels{
				common.LabelSparkAppName: app.Name,
				common.LabelSparkRole:    common.SparkRoleExecutor,
			})).To(Succeed())
			Expect(podList.Items).NotTo(BeEmpty())
			for i := range podList.Items {
				expectMemoryRequest(&podList.Items[i], common.Spark3DefaultExecutorContainerName, want)
			}
		},
		Entry("spec.memoryOverheadFactor", "spark-pi-overhead-spec", func(app *v1beta2.SparkApplication) {
			app.Spec.MemoryOverheadFactor = ptr.To("0.5")
		}),
		Entry("old key spark.kubernetes.memoryOverheadFactor", "spark-pi-overhead-old", func(app *v1beta2.SparkApplication) {
			app.Spec.SparkConf["spark.kubernetes.memoryOverheadFactor"] = "0.5"
		}),
		Entry("new keys spark.{driver,executor}.memoryOverheadFactor", "spark-pi-overhead-new", func(app *v1beta2.SparkApplication) {
			app.Spec.SparkConf["spark.driver.memoryOverheadFactor"] = "0.5"
			app.Spec.SparkConf["spark.executor.memoryOverheadFactor"] = "0.5"
		}),
	)

	Context("fail-submission", func() {
		ctx := context.Background()
		path := filepath.Join("bad_examples", "fail-submission.yaml")
		app := &v1beta2.SparkApplication{}

		BeforeEach(func() {
			By("Parsing SparkApplication from file")
			file, err := os.Open(path)
			Expect(err).NotTo(HaveOccurred())
			Expect(file).NotTo(BeNil())

			decoder := yaml.NewYAMLOrJSONDecoder(file, 100)
			Expect(decoder).NotTo(BeNil())
			Expect(decoder.Decode(app)).NotTo(HaveOccurred())

			By("Creating SparkApplication")
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("Fails submission and retries until retries are exhausted", func() {
			By("Waiting for SparkApplication to terminate")
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			apps, polling_err := collectSparkApplicationsUntilTermination(ctx, key)
			Expect(polling_err).To(HaveOccurred())

			By("Should eventually fail")
			finalApp := apps[len(apps)-1]
			Expect(finalApp.Status.AppState.State).To(Equal(v1beta2.ApplicationStateFailed))
			Expect(finalApp.Status.AppState.ErrorMessage).To(ContainSubstring("failed to run spark-submit"))
			Expect(finalApp.Status.SubmissionAttempts).To(Equal(*app.Spec.RestartPolicy.OnSubmissionFailureRetries + 1))

			By("Only valid statuses appear in other apps")
			validStatuses := []v1beta2.ApplicationStateType{
				v1beta2.ApplicationStateNew,
				v1beta2.ApplicationStateFailedSubmission,
			}
			for _, app := range apps[:len(apps)-1] {
				Expect(validStatuses).To(ContainElement(app.Status.AppState.State))
			}

			By("Checking driver does not exist")
			driverPodName := util.GetDriverPodName(app)
			driverPodKey := types.NamespacedName{Namespace: app.Namespace, Name: driverPodName}
			err := k8sClient.Get(ctx, driverPodKey, &corev1.Pod{})
			Expect(errors.IsNotFound(err)).To(BeTrue())
		})
	})

	Context("application-fails", func() {
		ctx := context.Background()
		path := filepath.Join("bad_examples", "fail-application.yaml")
		app := &v1beta2.SparkApplication{}

		BeforeEach(func() {
			By("Parsing SparkApplication from file")
			file, err := os.Open(path)
			Expect(err).NotTo(HaveOccurred())
			Expect(file).NotTo(BeNil())

			decoder := yaml.NewYAMLOrJSONDecoder(file, 100)
			Expect(decoder).NotTo(BeNil())
			Expect(decoder.Decode(app)).NotTo(HaveOccurred())

			By("Creating SparkApplication")
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("Application fails and retries until retries are exhausted", func() {
			By("Waiting for SparkApplication to terminate")
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			apps, polling_err := collectSparkApplicationsUntilTermination(ctx, key)
			Expect(polling_err).To(HaveOccurred())

			By("Should eventually fail")
			final_app := apps[len(apps)-1]
			Expect(final_app.Status.AppState.State).To(Equal(v1beta2.ApplicationStateFailed))
			Expect(final_app.Status.AppState.ErrorMessage).To(ContainSubstring("driver container failed"))
			Expect(final_app.Status.ExecutionAttempts).To(Equal(*app.Spec.RestartPolicy.OnFailureRetries + 1))

			By("Only valid statuses appear in other apps")
			validStatuses := []v1beta2.ApplicationStateType{
				v1beta2.ApplicationStateNew,
				v1beta2.ApplicationStateSubmitted,
				v1beta2.ApplicationStateRunning,
				v1beta2.ApplicationStateFailing,
				v1beta2.ApplicationStatePendingRerun,
			}
			for _, app := range apps[:len(apps)-1] {
				Expect(validStatuses).To(ContainElement(app.Status.AppState.State))
			}

			By("Checking out driver logs")
			driverPodName := util.GetDriverPodName(app)
			bytes, err := clientset.CoreV1().Pods(app.Namespace).GetLogs(driverPodName, &corev1.PodLogOptions{}).Do(ctx).Raw()
			Expect(err).NotTo(HaveOccurred())
			Expect(bytes).NotTo(BeEmpty())
			Expect(strings.Contains(string(bytes), "NoSuchFileException")).To(BeTrue())
		})
	})

	Context("spark-pi-python", func() {
		ctx := context.Background()
		path := filepath.Join("..", "..", "examples", "spark-pi-python.yaml")
		app := &v1beta2.SparkApplication{}

		BeforeEach(func() {
			By("Parsing SparkApplication from file")
			file, err := os.Open(path)
			Expect(err).NotTo(HaveOccurred())
			Expect(file).NotTo(BeNil())

			decoder := yaml.NewYAMLOrJSONDecoder(file, 100)
			Expect(decoder).NotTo(BeNil())
			Expect(decoder.Decode(app)).NotTo(HaveOccurred())

			By("Creating SparkApplication")
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("Should complete successfully", func() {
			By("Waiting for SparkApplication to complete")
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(waitForSparkApplicationCompleted(ctx, key)).NotTo(HaveOccurred())

			By("Checking out driver logs")
			driverPodName := util.GetDriverPodName(app)
			bytes, err := clientset.CoreV1().Pods(app.Namespace).GetLogs(driverPodName, &corev1.PodLogOptions{}).Do(ctx).Raw()
			Expect(err).NotTo(HaveOccurred())
			Expect(bytes).NotTo(BeEmpty())
			Expect(strings.Contains(string(bytes), "Pi is roughly 3")).To(BeTrue())
		})
	})

	Context("spark-pi: Suspend and Resume", func() {
		ctx := context.Background()
		path := filepath.Join("..", "..", "examples", "spark-pi.yaml")
		app := &v1beta2.SparkApplication{}

		BeforeEach(func() {
			By("Parsing SparkApplication from file")
			file, err := os.Open(path)
			Expect(err).NotTo(HaveOccurred())
			Expect(file).NotTo(BeNil())

			decoder := yaml.NewYAMLOrJSONDecoder(file, 100)
			Expect(decoder).NotTo(BeNil())
			Expect(decoder.Decode(app)).NotTo(HaveOccurred())

			By("Creating SparkApplication")
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("should complete successfully", func() {
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}

			By("Waiting for SparkApplication to Running")
			Eventually(func(g Gomega) {
				app := &v1beta2.SparkApplication{}
				g.Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
				g.Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStateRunning))
			}).WithTimeout(3 * time.Minute).Should(Succeed())
			Consistently(func(g Gomega) {
				app := &v1beta2.SparkApplication{}
				g.Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
				g.Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStateRunning))
			}).WithTimeout(5 * time.Second).Should(Succeed())

			By("Waiting for executor pods to be created")
			Eventually(func(g Gomega) {
				podList := &corev1.PodList{}
				g.Expect(k8sClient.List(ctx, podList, client.InNamespace(app.Namespace), client.MatchingLabels{
					common.LabelSparkAppName: app.Name,
					common.LabelSparkRole:    common.SparkRoleExecutor,
				})).To(Succeed())
				g.Expect(podList.Items).NotTo(BeEmpty())
			}).WithTimeout(1 * time.Minute).Should(Succeed())

			By("Suspending Spark Application")
			Eventually(func(g Gomega) {
				err := clientretry.RetryOnConflict(clientretry.DefaultRetry, func() error {
					app := &v1beta2.SparkApplication{}
					if err := k8sClient.Get(ctx, key, app); err != nil {
						return err
					}
					app.Spec.Suspend = ptr.To(true)
					return k8sClient.Update(ctx, app)
				})
				g.Expect(err).NotTo(HaveOccurred())
			}).WithTimeout(5 * time.Second).Should(Succeed())

			By("Waiting for SparkApplication to Suspended")
			Eventually(func(g Gomega) {
				app := &v1beta2.SparkApplication{}
				g.Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
				g.Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStateSuspended))
			}).WithTimeout(3 * time.Minute).Should(Succeed())

			By("Waiting for driver and executor pods to be garbage collected")
			Eventually(func(g Gomega) {
				podList := &corev1.PodList{}
				g.Expect(k8sClient.List(ctx, podList, client.InNamespace(app.Namespace), client.MatchingLabels{
					common.LabelSparkAppName: app.Name,
				})).To(Succeed())
				g.Expect(podList.Items).To(BeEmpty())
			}).WithTimeout(3 * time.Minute).Should(Succeed())

			By("Resuming for SparkApplication")
			Eventually(func(g Gomega) {
				err := clientretry.RetryOnConflict(clientretry.DefaultRetry, func() error {
					app := &v1beta2.SparkApplication{}
					if err := k8sClient.Get(ctx, key, app); err != nil {
						return err
					}
					app.Spec.Suspend = ptr.To(false)
					return k8sClient.Update(ctx, app)
				})
				g.Expect(err).NotTo(HaveOccurred())
			}).WithTimeout(5 * time.Second).Should(Succeed())

			By("Waiting for SparkApplication to Running")
			Eventually(func(g Gomega) {
				app := &v1beta2.SparkApplication{}
				g.Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
				g.Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStateRunning))
			}).WithTimeout(3 * time.Minute).Should(Succeed())

			By("Waiting for SparkApplication to complete")
			Eventually(func(g Gomega) {
				app := &v1beta2.SparkApplication{}
				g.Expect(k8sClient.Get(ctx, key, app)).To(Succeed())
				g.Expect(app.Status.AppState.State).To(Equal(v1beta2.ApplicationStateCompleted))
			}).WithTimeout(3 * time.Minute).Should(Succeed())

			By("Checking out driver logs")
			driverPodName := util.GetDriverPodName(app)
			bytes, err := clientset.CoreV1().Pods(app.Namespace).GetLogs(driverPodName, &corev1.PodLogOptions{}).Do(ctx).Raw()
			Expect(err).NotTo(HaveOccurred())
			Expect(bytes).NotTo(BeEmpty())
			Expect(strings.Contains(string(bytes), "Pi is roughly 3")).To(BeTrue())
		})
	})

	Context("sparkConf-key-authorization", func() {
		ctx := context.Background()
		mainFile := "local:///opt/spark/examples/jars/spark-examples.jar"

		It("should reject a SparkApplication with a denied sparkConf key", func() {
			app := &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "sparkconf-denied-key",
					Namespace: "default",
				},
				Spec: v1beta2.SparkApplicationSpec{
					Type:                v1beta2.SparkApplicationTypeScala,
					SparkVersion:        "3.5.0",
					Mode:                v1beta2.DeployModeCluster,
					MainApplicationFile: &mainFile,
					MainClass:           ptr.To("org.apache.spark.examples.SparkPi"),
					Driver: v1beta2.DriverSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Cores:  ptr.To[int32](1),
							Memory: ptr.To("512m"),
						},
					},
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Cores:  ptr.To[int32](1),
							Memory: ptr.To("512m"),
						},
						Instances: ptr.To[int32](1),
					},
					SparkConf: map[string]string{
						common.SparkKubernetesAuthenticateDriverServiceAccountName: "cluster-admin",
					},
				},
			}

			By("Creating SparkApplication with denied sparkConf key")
			err := k8sClient.Create(ctx, app)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("is not allowed"))
		})

		It("should accept a SparkApplication with safe sparkConf keys via dry-run", func() {
			app := &v1beta2.SparkApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "sparkconf-safe-key",
					Namespace: "default",
				},
				Spec: v1beta2.SparkApplicationSpec{
					Type:                v1beta2.SparkApplicationTypeScala,
					SparkVersion:        "3.5.0",
					Mode:                v1beta2.DeployModeCluster,
					MainApplicationFile: &mainFile,
					MainClass:           ptr.To("org.apache.spark.examples.SparkPi"),
					Driver: v1beta2.DriverSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Cores:  ptr.To[int32](1),
							Memory: ptr.To("512m"),
						},
					},
					Executor: v1beta2.ExecutorSpec{
						SparkPodSpec: v1beta2.SparkPodSpec{
							Cores:  ptr.To[int32](1),
							Memory: ptr.To("512m"),
						},
						Instances: ptr.To[int32](1),
					},
					SparkConf: map[string]string{
						"spark.executor.memory": "4g",
					},
				},
			}

			By("Creating SparkApplication with safe sparkConf via dry-run")
			err := k8sClient.Create(ctx, app, client.DryRunAll)
			Expect(err).NotTo(HaveOccurred())
		})
	})

	Context("spark-pi-emptydir-medium", func() {
		ctx := context.Background()
		path := filepath.Join("..", "..", "examples", "spark-pi-emptydir.yaml")
		app := &v1beta2.SparkApplication{}

		BeforeEach(func() {
			By("Parsing SparkApplication from file")
			file, err := os.Open(path)
			Expect(err).NotTo(HaveOccurred())
			Expect(file).NotTo(BeNil())

			decoder := yaml.NewYAMLOrJSONDecoder(file, 4096)
			Expect(decoder.Decode(app)).To(Succeed())

			By("Creating SparkApplication")
			Expect(k8sClient.Create(ctx, app)).To(Succeed())
		})

		AfterEach(func() {
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(k8sClient.Get(ctx, key, app)).To(Succeed())

			By("Deleting SparkApplication")
			Expect(k8sClient.Delete(ctx, app)).To(Succeed())
		})

		It("should mount emptyDir with Memory medium on driver pod", func() {
			By("Waiting for SparkApplication to complete")
			key := types.NamespacedName{Namespace: app.Namespace, Name: app.Name}
			Expect(waitForSparkApplicationCompleted(ctx, key)).NotTo(HaveOccurred())

			checkVolumeAndMount := func(pod corev1.Pod, containerName string) {
				volumeFound := false
				for _, vol := range pod.Spec.Volumes {
					if vol.Name == "spark-local-dir-1" {
						volumeFound = true
						Expect(vol.EmptyDir).NotTo(BeNil(), "pod %s: spark-local-dir-1 is not an emptyDir", pod.Name)
						Expect(vol.EmptyDir.Medium).To(Equal(corev1.StorageMediumMemory), "pod %s", pod.Name)
						break
					}
				}
				Expect(volumeFound).To(BeTrue(), "pod %s: volume spark-local-dir-1 not found", pod.Name)

				mountFound := false
				for _, container := range pod.Spec.Containers {
					if container.Name != containerName {
						continue
					}
					for _, mount := range container.VolumeMounts {
						if mount.Name == "spark-local-dir-1" {
							mountFound = true
							break
						}
					}
				}
				Expect(mountFound).To(BeTrue(), "pod %s: volumeMount spark-local-dir-1 not found in container %s", pod.Name, containerName)
			}

			By("Checking driver pod has spark-local-dir-1 with Memory medium and volumeMount")
			driverPodName := util.GetDriverPodName(app)
			driverPodKey := types.NamespacedName{Namespace: app.Namespace, Name: driverPodName}
			driverPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, driverPodKey, driverPod)).NotTo(HaveOccurred())
			checkVolumeAndMount(*driverPod, common.SparkDriverContainerName)
		})
	})
})

// expectPodTemplateApplied checks that labels, annotations, security context, tolerations and env from template reached pod.
func expectPodTemplateApplied(pod *corev1.Pod, template *corev1.PodTemplateSpec) {
	Expect(template).NotTo(BeNil())
	for k, v := range template.Labels {
		Expect(pod.Labels).To(HaveKeyWithValue(k, v))
	}
	for k, v := range template.Annotations {
		Expect(pod.Annotations).To(HaveKeyWithValue(k, v))
	}
	Expect(pod.Spec.SecurityContext).NotTo(BeNil())
	Expect(pod.Spec.SecurityContext.RunAsUser).To(Equal(template.Spec.SecurityContext.RunAsUser))
	Expect(pod.Spec.Tolerations).To(ContainElements(template.Spec.Tolerations))

	want := template.Spec.Containers[0]
	container := containerByName(pod, want.Name)
	Expect(container).NotTo(BeNil())
	Expect(container.Env).To(ContainElements(want.Env))
	Expect(container.EnvFrom).To(ContainElements(want.EnvFrom))
}

func expectMemoryRequest(pod *corev1.Pod, containerName string, want resource.Quantity) {
	container := containerByName(pod, containerName)
	Expect(container).NotTo(BeNil(), "container %s in pod %s", containerName, pod.Name)
	got := container.Resources.Requests.Memory()
	Expect(got.Cmp(want)).To(BeZero(), "pod %s memory request %s, want %s", pod.Name, got.String(), want.String())
}

// driverSparkProperties returns the Spark properties that spark-submit wrote for the driver.
// Spark mounts them from a ConfigMap at /opt/spark/conf/spark.properties in the driver pod.
func driverSparkProperties(ctx context.Context, app *v1beta2.SparkApplication) map[string]string {
	driverPod := &corev1.Pod{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: app.Namespace, Name: util.GetDriverPodName(app)}, driverPod)).To(Succeed())

	var configMapName string
	for _, volume := range driverPod.Spec.Volumes {
		if volume.Name == "spark-conf-volume-driver" && volume.ConfigMap != nil {
			configMapName = volume.ConfigMap.Name
		}
	}
	Expect(configMapName).NotTo(BeEmpty(), "the driver pod has no spark-conf-volume-driver ConfigMap volume")

	configMap := &corev1.ConfigMap{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: app.Namespace, Name: configMapName}, configMap)).To(Succeed())
	Expect(configMap.Data).To(HaveKey("spark.properties"))

	props := map[string]string{}
	for _, line := range strings.Split(configMap.Data["spark.properties"], "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if key, value, ok := strings.Cut(line, "="); ok {
			props[key] = value
		}
	}
	return props
}

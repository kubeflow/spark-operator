/*
Copyright 2025 The Kubeflow Authors.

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

package sparkconnect

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeflow/spark-operator/v2/api/v1alpha1"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
)

var _ = Describe("mutateServerService", func() {
	var (
		reconciler *Reconciler
		conn       *v1alpha1.SparkConnect
	)

	BeforeEach(func() {
		reconciler = &Reconciler{
			scheme: scheme.Scheme,
		}
		conn = &v1alpha1.SparkConnect{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-spark-connect",
				Namespace: "test-namespace",
				UID:       "test-uid",
			},
			Spec: v1alpha1.SparkConnectSpec{
				SparkVersion: "4.0.0",
				Server: v1alpha1.ServerSpec{
					SparkPodSpec: v1alpha1.SparkPodSpec{},
				},
				Executor: v1alpha1.ExecutorSpec{
					SparkPodSpec: v1alpha1.SparkPodSpec{},
				},
			},
		}
	})

	Context("when creating a new service", func() {
		It("should set appProtocol on all ports", func() {
			svc := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
				},
			}
			err := reconciler.mutateServerService(context.TODO(), conn, svc, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(svc.Spec.Ports).To(HaveLen(4))

			expectedAppProtocols := map[string]string{
				"driver-rpc":           "tcp",
				"blockmanager":         "tcp",
				"web-ui":               "http",
				"spark-connect-server": "grpc",
			}

			for _, port := range svc.Spec.Ports {
				expected, ok := expectedAppProtocols[port.Name]
				Expect(ok).To(BeTrue(), "unexpected port name: %s", port.Name)
				Expect(port.AppProtocol).NotTo(BeNil(), "appProtocol should be set for port %s", port.Name)
				Expect(port.AppProtocol).To(Equal(ptr.To(expected)), "appProtocol mismatch for port %s", port.Name)
			}
		})

		It("should set correct port numbers", func() {
			svc := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
				},
			}
			err := reconciler.mutateServerService(context.TODO(), conn, svc, nil)
			Expect(err).NotTo(HaveOccurred())

			expectedPorts := map[string]int32{
				"driver-rpc":           7078,
				"blockmanager":         7079,
				"web-ui":               4040,
				"spark-connect-server": 15002,
			}

			for _, port := range svc.Spec.Ports {
				Expect(port.Port).To(Equal(expectedPorts[port.Name]))
				Expect(port.Protocol).To(Equal(corev1.ProtocolTCP))
			}
		})

		It("routes stable service ports to the configured Spark ports", func() {
			pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:    common.SparkDriverContainerName,
				Command: []string{"bash", "-c", sparkConnectServerEntrypointScript, sparkConnectServerProcessName},
				Args:    []string{"--conf", sparkConnectBindingPortKey + "=16002", "--conf", common.SparkUIPortKey + "=14040"},
			}}}}
			svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerService(context.TODO(), conn, svc, pod)).To(Succeed())
			ports := make(map[string]corev1.ServicePort, len(svc.Spec.Ports))
			for _, port := range svc.Spec.Ports {
				ports[port.Name] = port
			}
			Expect(ports["spark-connect-server"].Port).To(Equal(int32(sparkConnectServerPort)))
			Expect(ports["spark-connect-server"].TargetPort).To(Equal(intstr.FromInt(16002)))
			Expect(ports["web-ui"].Port).To(Equal(common.DefaultSparkWebUIPort))
			Expect(ports["web-ui"].TargetPort).To(Equal(intstr.FromInt(14040)))
		})

		It("should set selector labels", func() {
			svc := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
				},
			}
			err := reconciler.mutateServerService(context.TODO(), conn, svc, nil)
			Expect(err).NotTo(HaveOccurred())

			labels := GetServerSelectorLabels(conn)
			for key, val := range labels {
				Expect(svc.Spec.Selector).To(HaveKeyWithValue(key, val))
			}
		})
	})

	Context("when service already exists", func() {
		It("should not overwrite existing ports", func() {
			svc := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
					// Non-zero CreationTimestamp indicates existing service.
					CreationTimestamp: metav1.Now(),
				},
				Spec: corev1.ServiceSpec{
					Ports: []corev1.ServicePort{
						{
							Name: "spark-connect-server",
							Port: 15002,
						},
					},
				},
			}
			err := reconciler.mutateServerService(context.TODO(), conn, svc, nil)
			Expect(err).NotTo(HaveOccurred())

			// Ports should remain unchanged for existing services.
			Expect(svc.Spec.Ports).To(HaveLen(1))
			Expect(svc.Spec.Ports[0].Name).To(Equal("spark-connect-server"))
		})

		It("follows the running pod's ports when it is replaced", func() {
			conn.Spec.SparkConf = map[string]string{sparkConnectBindingPortKey: "16002", common.SparkUIPortKey: "14040"}
			pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:    common.SparkDriverContainerName,
				Command: []string{"bash", "-c", sparkConnectServerEntrypointScript, sparkConnectServerProcessName},
				Args:    []string{"--master", "k8s://https://127.0.0.1:443"},
			}}}}
			svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerService(context.TODO(), conn, svc, pod)).To(Succeed())
			svc.CreationTimestamp = metav1.Now()
			Expect(reconciler.mutateServerService(context.TODO(), conn, svc, pod)).To(Succeed())
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(sparkConnectServerPort)))
			Expect(svc.Spec.Ports[2].TargetPort).To(Equal(intstr.FromInt32(common.DefaultSparkWebUIPort)))

			pod.Spec.Containers[0].Args = append(pod.Spec.Containers[0].Args,
				"--conf", sparkConnectBindingPortKey+"=16002", "--conf", common.SparkUIPortKey+"=14040")
			Expect(reconciler.mutateServerService(context.TODO(), conn, svc, pod)).To(Succeed())
			Expect(svc.Spec.Ports[3].Port).To(Equal(int32(sparkConnectServerPort)))
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(16002)))
			Expect(svc.Spec.Ports[2].Port).To(Equal(common.DefaultSparkWebUIPort))
			Expect(svc.Spec.Ports[2].TargetPort).To(Equal(intstr.FromInt(14040)))

			// A replacement pod without port arguments may load its ports from Spark defaults.
			pod.Spec.Containers[0].Args = []string{"--master", "k8s://https://127.0.0.1:443"}
			Expect(reconciler.mutateServerService(context.TODO(), conn, svc, pod)).To(Succeed())
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(16002)))
			Expect(svc.Spec.Ports[2].TargetPort).To(Equal(intstr.FromInt(14040)))
		})
	})
})

var _ = Describe("mutateServerPod", func() {
	var (
		reconciler *Reconciler
		conn       *v1alpha1.SparkConnect
		image      string
	)

	BeforeEach(func() {
		reconciler = &Reconciler{
			scheme: scheme.Scheme,
		}
		image = "apache/spark:4.0.0"
		Expect(os.Setenv(common.EnvKubernetesServiceHost, "127.0.0.1")).NotTo(HaveOccurred())
		Expect(os.Setenv(common.EnvKubernetesServicePort, "443")).NotTo(HaveOccurred())
		conn = &v1alpha1.SparkConnect{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-spark-connect",
				Namespace: "test-namespace",
				UID:       "test-uid",
			},
			Spec: v1alpha1.SparkConnectSpec{
				Image:        &image,
				SparkVersion: "4.0.0",
				Server: v1alpha1.ServerSpec{
					SparkPodSpec: v1alpha1.SparkPodSpec{},
				},
				Executor: v1alpha1.ExecutorSpec{
					SparkPodSpec: v1alpha1.SparkPodSpec{},
				},
			},
		}
	})

	AfterEach(func() {
		Expect(os.Unsetenv(common.EnvKubernetesServiceHost)).NotTo(HaveOccurred())
		Expect(os.Unsetenv(common.EnvKubernetesServicePort)).NotTo(HaveOccurred())
	})

	Context("when creating a new server pod", func() {
		It("restores only managed targets when a replacement declares the defaults", func() {
			ctx := context.TODO()
			svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
				Namespace: conn.Namespace, Annotations: map[string]string{"example.com/keep": "yes"},
			}}
			conn.Spec.SparkConf = map[string]string{sparkConnectBindingPortKey: "16002", common.SparkUIPortKey: "14040"}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(ctx, conn, pod)).To(Succeed())
			Expect(reconciler.mutateServerService(ctx, conn, svc, pod)).To(Succeed())
			svc.CreationTimestamp = metav1.Now()
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(16002)))
			Expect(svc.Spec.Ports[2].TargetPort).To(Equal(intstr.FromInt(14040)))

			conn.Spec.SparkConf = nil
			replacement := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(ctx, conn, replacement)).To(Succeed())
			unknown := replacement.DeepCopy()
			unknown.Spec.Containers[0].Args = append(unknown.Spec.Containers[0].Args,
				"--conf", sparkConnectBindingPortKey+"=$(GRPC_PORT)", "--conf", common.SparkUIPortKey+"=0")
			Expect(reconciler.mutateServerService(ctx, conn, svc, unknown)).To(Succeed())
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(16002)))
			Expect(svc.Spec.Ports[2].TargetPort).To(Equal(intstr.FromInt(14040)))

			custom := replacement.DeepCopy()
			custom.Spec.Containers[0].ReadinessProbe.TCPSocket.Port = intstr.FromInt(16002)
			Expect(reconciler.mutateServerService(ctx, conn, svc, custom)).To(Succeed())
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(16002)))

			manual := svc.DeepCopy()
			manual.Spec.Ports[3].TargetPort = intstr.FromInt(17002)
			manual.Spec.Ports[2].TargetPort = intstr.FromString("custom-ui")
			Expect(reconciler.mutateServerService(ctx, conn, manual, replacement)).To(Succeed())
			Expect(manual.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(17002)))
			Expect(manual.Spec.Ports[2].TargetPort).To(Equal(intstr.FromString("custom-ui")))
			Expect(manual.Annotations).To(Equal(map[string]string{"example.com/keep": "yes"}))

			Expect(reconciler.mutateServerService(ctx, conn, svc, replacement)).To(Succeed())
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(sparkConnectServerPort)))
			Expect(svc.Spec.Ports[2].TargetPort).To(Equal(intstr.FromInt32(common.DefaultSparkWebUIPort)))
			Expect(svc.Annotations).To(Equal(map[string]string{"example.com/keep": "yes"}))
			stable := svc.DeepCopy()
			Expect(reconciler.mutateServerService(ctx, conn, svc, replacement)).To(Succeed())
			Expect(svc).To(Equal(stable))
		})

		It("restores the managed gRPC target when the UI takes its old port", func() {
			ctx := context.TODO()
			svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			conn.Spec.SparkConf = map[string]string{sparkConnectBindingPortKey: "16002"}
			original := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(ctx, conn, original)).To(Succeed())
			Expect(reconciler.mutateServerService(ctx, conn, svc, original)).To(Succeed())
			svc.CreationTimestamp = metav1.Now()
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(16002)))

			conn.Spec.SparkConf = map[string]string{common.SparkUIPortKey: "16002"}
			replacement := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(ctx, conn, replacement)).To(Succeed())
			mounted := replacement.DeepCopy()
			mounted.Spec.Containers[0].VolumeMounts = append(mounted.Spec.Containers[0].VolumeMounts,
				corev1.VolumeMount{Name: "defaults", MountPath: "/opt/spark/conf"})
			Expect(reconciler.mutateServerService(ctx, conn, svc, mounted)).To(Succeed())
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(16002)))

			Expect(reconciler.mutateServerService(ctx, conn, svc, replacement)).To(Succeed())
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(sparkConnectServerPort)))
			Expect(svc.Spec.Ports[2].TargetPort).To(Equal(intstr.FromInt(16002)))
		})

		DescribeTable("retains managed targets when replacement ports are ambiguous", func(mountDefaults, declarePorts bool) {
			ctx := context.TODO()
			svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			conn.Spec.SparkConf = map[string]string{sparkConnectBindingPortKey: "16002", common.SparkUIPortKey: "14040"}
			original := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(ctx, conn, original)).To(Succeed())
			Expect(reconciler.mutateServerService(ctx, conn, svc, original)).To(Succeed())
			svc.CreationTimestamp = metav1.Now()

			conn.Spec.SparkConf = nil
			template := &corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: common.SparkDriverContainerName}},
			}}
			driver := &template.Spec.Containers[0]
			if mountDefaults {
				template.Spec.Volumes = []corev1.Volume{{Name: "defaults", VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "custom-ports"}},
				}}}
				driver.VolumeMounts = []corev1.VolumeMount{{
					Name: "defaults", MountPath: "/opt/spark/conf/spark-defaults.conf", SubPath: "spark-defaults.conf",
				}}
			}
			if declarePorts {
				driver.Ports = []corev1.ContainerPort{
					{Name: "custom-ui", ContainerPort: 14040, Protocol: corev1.ProtocolTCP},
					{Name: "custom-grpc", ContainerPort: 16002, Protocol: corev1.ProtocolTCP},
				}
			}
			conn.Spec.Server.Template = template
			replacement := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(ctx, conn, replacement)).To(Succeed())
			container := replacement.Spec.Containers[0]
			Expect(container.Ports).To(ContainElements(HaveField("ContainerPort", int32(4040)), HaveField("ContainerPort", int32(15002))))
			Expect(container.ReadinessProbe.TCPSocket.Port).To(Equal(intstr.FromInt(15002)))
			Expect(reconciler.mutateServerService(ctx, conn, svc, replacement)).To(Succeed())
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(16002)))
			Expect(svc.Spec.Ports[2].TargetPort).To(Equal(intstr.FromInt(14040)))
		},
			Entry("with mounted defaults and template ports", true, true),
			Entry("with mounted defaults alone", true, false),
			Entry("with template ports alone", false, true),
		)

		It("warns once about invalid literal ports without disclosing their values", func() {
			rec := events.NewFakeRecorder(8)
			reconciler.recorder = rec
			conn.Spec.SparkConf = map[string]string{sparkConnectBindingPortKey: "bad-value", common.SparkUIPortKey: "65536"}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			for _, key := range []string{sparkConnectBindingPortKey, common.SparkUIPortKey} {
				Expect(rec.Events).To(Receive(And(ContainSubstring("Warning"), ContainSubstring(key),
					Not(ContainSubstring("bad-value")), Not(ContainSubstring("65536")))))
			}
			pod.CreationTimestamp = metav1.Now()
			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			Expect(rec.Events).NotTo(Receive())
		})

		It("leaves variable ports for runtime expansion", func() {
			rec := events.NewFakeRecorder(4)
			reconciler.recorder = rec
			conn.Spec.SparkConf = map[string]string{sparkConnectBindingPortKey: "$(GRPC_PORT)", common.SparkUIPortKey: "${env:UI_PORT}"}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			Expect(pod.Spec.Containers[0].Args).To(ContainElements(sparkConnectBindingPortKey+"=$(GRPC_PORT)", common.SparkUIPortKey+"=${env:UI_PORT}"))
			Expect(rec.Events).NotTo(Receive())
		})

		It("declares the Spark ports without duplicating a TCP port supplied by the template", func() {
			userPort := corev1.ContainerPort{Name: "grpc", ContainerPort: sparkConnectServerPort, Protocol: corev1.ProtocolTCP}
			conn.Spec.Server.Template = &corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: common.SparkDriverContainerName, Ports: []corev1.ContainerPort{userPort}}},
			}}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}

			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			Expect(pod.Spec.Containers[0].Ports).To(ConsistOf(
				userPort,
				corev1.ContainerPort{ContainerPort: 7078, Protocol: corev1.ProtocolTCP},
				corev1.ContainerPort{ContainerPort: 7079, Protocol: corev1.ProtocolTCP},
				corev1.ContainerPort{ContainerPort: 4040, Protocol: corev1.ProtocolTCP},
			))
		})

		It("declares the configured Spark UI port instead of the default", func() {
			conn.Spec.SparkConf = map[string]string{common.SparkUIPortKey: "14040"}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}

			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			ports := pod.Spec.Containers[0].Ports
			Expect(ports).To(ContainElement(corev1.ContainerPort{ContainerPort: 14040, Protocol: corev1.ProtocolTCP}))
			Expect(ports).NotTo(ContainElement(corev1.ContainerPort{ContainerPort: 4040, Protocol: corev1.ProtocolTCP}))
		})

		It("declares a configured gRPC port and omits the disabled UI port", func() {
			conn.Spec.SparkConf = map[string]string{
				sparkConnectBindingPortKey: "16002",
				"spark.ui.enabled":         "false",
			}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}

			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			container := pod.Spec.Containers[0]
			Expect(container.Ports).To(ConsistOf(
				corev1.ContainerPort{ContainerPort: 7078, Protocol: corev1.ProtocolTCP},
				corev1.ContainerPort{ContainerPort: 7079, Protocol: corev1.ProtocolTCP},
				corev1.ContainerPort{ContainerPort: 16002, Protocol: corev1.ProtocolTCP},
			))
			Expect(container.StartupProbe.TCPSocket.Port).To(Equal(intstr.FromInt(16002)))
			Expect(container.ReadinessProbe.TCPSocket.Port).To(Equal(intstr.FromInt(16002)))
		})

		It("uses the configured driver ports without appending defaults", func() {
			conn.Spec.SparkConf = map[string]string{
				sparkConnectBindingPortKey:       "16002",
				common.SparkUIPortKey:            "14040",
				"spark.driver.port":              "8100",
				"spark.driver.blockManager.port": "8101",
			}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			var ports []int32
			for _, port := range pod.Spec.Containers[0].Ports {
				ports = append(ports, port.ContainerPort)
			}
			Expect(ports).To(ConsistOf(int32(8100), int32(8101), int32(14040), int32(16002)))
			args := pod.Spec.Containers[0].Args
			Expect(args).To(ContainElements("spark.driver.port=8100", "spark.driver.blockManager.port=8101"))
			Expect(args).NotTo(ContainElement("spark.driver.port=7078"))
			Expect(args).NotTo(ContainElement("spark.driver.blockManager.port=7079"))

			conn.Spec.SparkConf = nil
			svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerService(context.TODO(), conn, svc, pod)).To(Succeed())
			Expect(svc.Spec.Ports[2].TargetPort).To(Equal(intstr.FromInt(14040)))
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(16002)))
			Expect(svc.Spec.Ports[0].Port).To(Equal(int32(7078)))
			Expect(svc.Spec.Ports[0].TargetPort).To(Equal(intstr.FromInt(8100)))
			Expect(svc.Spec.Ports[1].Port).To(Equal(int32(7079)))
			Expect(svc.Spec.Ports[1].TargetPort).To(Equal(intstr.FromInt(8101)))

			conn.Spec.SparkConf = map[string]string{driverRPCPortKey: "16002"}
			replacement := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, replacement)).To(Succeed())
			updateServerServiceTargetPorts(svc, replacement)
			Expect(svc.Spec.Ports[3].TargetPort).To(Equal(intstr.FromInt(sparkConnectServerPort)))
			Expect(svc.Spec.Ports[0].TargetPort).To(Equal(intstr.FromInt(16002)))
			conn.Spec.SparkConf = nil
			defaultPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, defaultPod)).To(Succeed())
			updateServerServiceTargetPorts(svc, defaultPod)
			Expect(svc.Spec.Ports[0].TargetPort).To(Equal(intstr.FromInt(7078)))
			Expect(svc.Spec.Ports[1].TargetPort).To(Equal(intstr.FromInt(7079)))
			Expect(svc.Annotations).To(BeEmpty())
		})

		It("respects the last driver flag on older pods and preserves custom targets", func() {
			svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerService(context.TODO(), conn, svc, nil)).To(Succeed())
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			pod.Spec.Containers[0].Args = []string{
				"--conf", "spark.driver.port=8100", "--conf", "spark.driver.port=7078",
				"--conf", "spark.driver.blockManager.port=8101",
			}
			svc.Spec.Ports[1].TargetPort = intstr.FromString("custom")
			updateServerServiceTargetPorts(svc, pod)
			Expect(svc.Spec.Ports[0].TargetPort).To(Equal(intstr.FromInt(7078)))
			Expect(svc.Spec.Ports[1].TargetPort).To(Equal(intstr.FromString("custom")))
			svc.Spec.Ports[1].TargetPort = intstr.FromInt(9000)
			updateServerServiceTargetPorts(svc, pod)
			Expect(svc.Spec.Ports[1].TargetPort).To(Equal(intstr.FromInt(9000)))
		})

		It("checks for collisions after applying driver port defaults", func() {
			for _, conf := range []map[string]string{
				{"spark.driver.port": "7079"},
				{"spark.driver.blockManager.port": "7078"},
				{"spark.driver.port": "8100", "spark.driver.blockManager.port": "8100"},
			} {
				conn.Spec.SparkConf = conf
				_, err := driverConfOption(conn)
				Expect(err).To(MatchError(ContainSubstring("must be different")))
			}
		})

		It("rejects driver ports that cannot be Service targets", func() {
			for _, value := range []string{"0", "65536", "invalid"} {
				conn.Spec.SparkConf = map[string]string{"spark.driver.port": value}
				_, err := driverConfOption(conn)
				Expect(err).To(MatchError(ContainSubstring("spark.driver.port")))
			}
		})

		It("should pass each generated option as a separate container argument", func() {
			redactionRegex := "(?i)secret|password|token|access[.]key"
			conn.Spec.SparkConf = map[string]string{
				common.SparkDriverExtraJavaOptions: `-Dmessage="hello world"`,
				"spark.redaction.regex":            redactionRegex,
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
				},
			}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			Expect(pod.Spec.Containers).NotTo(BeEmpty())

			container := pod.Spec.Containers[0]
			Expect(container.Command).To(Equal([]string{
				"bash",
				"-c",
				sparkConnectServerEntrypointScript,
				sparkConnectServerProcessName,
			}))

			// Every option is its own argument, so nothing is re-split or
			// re-interpreted by the shell.
			Expect(container.Args).To(ContainElement("spark.redaction.regex=" + redactionRegex))
			Expect(container.Args).To(ContainElement(common.SparkDriverExtraJavaOptions + `=-Dmessage="hello world"`))
			Expect(container.Args).NotTo(ContainElement(ContainSubstring("start-connect-server.sh")))
		})

		It("should start the server script with the generated options unchanged", func() {
			conn.Spec.SparkConf = map[string]string{
				"spark.redaction.regex":          "(?i)secret|password|token|access[.]key",
				"spark.driver.extraJavaOptions":  `-Dmessage="hello world" -Dquote='value'`,
				"spark.example.shell_expression": "$HOME $(printf injected) `printf injected` ; & |",
				"spark.example.multiline":        "first line\nsecond line",
				"spark.example.empty":            "",
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
				},
			}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			Expect(pod.Spec.Containers).NotTo(BeEmpty())
			container := pod.Spec.Containers[0]

			// Stand in for the Spark image with a script that reports the arguments
			// it actually receives, NUL separated so that values containing spaces
			// and newlines remain distinguishable.
			sparkHome, err := os.MkdirTemp("", "spark-home")
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() {
				Expect(os.RemoveAll(sparkHome)).To(Succeed())
			})
			Expect(os.MkdirAll(filepath.Join(sparkHome, "sbin"), 0o755)).To(Succeed())
			Expect(os.WriteFile(
				filepath.Join(sparkHome, "sbin", "start-connect-server.sh"),
				[]byte("#!/usr/bin/env bash\nprintf '%s\\0' \"$@\"\n"),
				0o755,
			)).To(Succeed())

			for podIP, driverHost := range map[string]string{
				"10.1.2.3":  "10.1.2.3",
				"fd00::1":   "[fd00::1]",
				"[fd00::1]": "[fd00::1]",
			} {
				argv := append(append([]string{}, container.Command[1:]...), container.Args...)
				cmd := exec.Command(container.Command[0], argv...)
				cmd.Env = append(os.Environ(), "SPARK_HOME="+sparkHome, "POD_IP="+podIP)

				output, err := cmd.Output()
				Expect(err).NotTo(HaveOccurred())

				received := strings.Split(strings.TrimSuffix(string(output), "\x00"), "\x00")
				Expect(received).To(
					Equal(append(append([]string{}, container.Args...), "--conf", "spark.driver.host="+driverHost)),
					"POD_IP=%s", podIP,
				)
			}
		})

		It("should set default TCP startup and readiness probes", func() {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
				},
			}
			err := reconciler.mutateServerPod(context.TODO(), conn, pod)
			Expect(err).NotTo(HaveOccurred())
			Expect(pod.Spec.Containers).NotTo(BeEmpty())

			container := pod.Spec.Containers[0]
			Expect(container.Name).To(Equal(common.SparkDriverContainerName))
			Expect(container.StartupProbe).NotTo(BeNil())
			Expect(container.StartupProbe.TCPSocket).NotTo(BeNil())
			Expect(container.StartupProbe.TCPSocket.Port).To(Equal(intstr.FromInt(sparkConnectServerPort)))
			Expect(container.ReadinessProbe).NotTo(BeNil())
			Expect(container.ReadinessProbe.TCPSocket).NotTo(BeNil())
			Expect(container.ReadinessProbe.TCPSocket.Port).To(Equal(intstr.FromInt(sparkConnectServerPort)))
		})

		It("should preserve user-provided startup and readiness probes", func() {
			startupProbe := &corev1.Probe{
				ProbeHandler: corev1.ProbeHandler{
					HTTPGet: &corev1.HTTPGetAction{
						Path: "/startup",
						Port: intstr.FromInt(4040),
					},
				},
			}
			readinessProbe := &corev1.Probe{
				ProbeHandler: corev1.ProbeHandler{
					HTTPGet: &corev1.HTTPGetAction{
						Path: "/ready",
						Port: intstr.FromInt(4040),
					},
				},
			}
			conn.Spec.Server.Template = &corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:           common.SparkDriverContainerName,
							Image:          image,
							StartupProbe:   startupProbe,
							ReadinessProbe: readinessProbe,
						},
					},
				},
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
				},
			}
			err := reconciler.mutateServerPod(context.TODO(), conn, pod)
			Expect(err).NotTo(HaveOccurred())

			container := pod.Spec.Containers[0]
			Expect(container.StartupProbe).To(Equal(startupProbe))
			Expect(container.ReadinessProbe).To(Equal(readinessProbe))
		})
		It("should not set a service account when none is configured", func() {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
				},
			}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			Expect(pod.Spec.ServiceAccountName).To(BeEmpty())
		})

		It("should fall back to the operator default service account", func() {
			reconciler.options.DefaultServiceAccount = "spark-operator-spark"
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
				},
			}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			Expect(pod.Spec.ServiceAccountName).To(Equal("spark-operator-spark"))
		})

		It("should preserve the service account specified in the server pod template", func() {
			reconciler.options.DefaultServiceAccount = "spark-operator-spark"
			conn.Spec.Server.Template = &corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					ServiceAccountName: "template-sa",
				},
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
				},
			}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			Expect(pod.Spec.ServiceAccountName).To(Equal("template-sa"))
		})

		It("should fall back to the default when the server pod template has an empty service account", func() {
			reconciler.options.DefaultServiceAccount = "spark-operator-spark"
			conn.Spec.Server.Template = &corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					ServiceAccountName: "",
				},
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: conn.Namespace,
				},
			}
			Expect(reconciler.mutateServerPod(context.TODO(), conn, pod)).To(Succeed())
			Expect(pod.Spec.ServiceAccountName).To(Equal("spark-operator-spark"))
		})
	})
})

var _ = Describe("mutateServerPod with CPU resources", func() {
	var (
		reconciler *Reconciler
		conn       *v1alpha1.SparkConnect
		image      string
	)

	BeforeEach(func() {
		reconciler = &Reconciler{
			scheme: scheme.Scheme,
		}
		image = "apache/spark:4.0.0"
		Expect(os.Setenv(common.EnvKubernetesServiceHost, "127.0.0.1")).NotTo(HaveOccurred())
		Expect(os.Setenv(common.EnvKubernetesServicePort, "443")).NotTo(HaveOccurred())
		conn = &v1alpha1.SparkConnect{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-spark-connect",
				Namespace: "test-namespace",
				UID:       "test-uid",
			},
			Spec: v1alpha1.SparkConnectSpec{
				Image:        &image,
				SparkVersion: "4.0.0",
				Server: v1alpha1.ServerSpec{
					SparkPodSpec: v1alpha1.SparkPodSpec{},
				},
				Executor: v1alpha1.ExecutorSpec{
					SparkPodSpec: v1alpha1.SparkPodSpec{},
				},
			},
		}
	})

	AfterEach(func() {
		Expect(os.Unsetenv(common.EnvKubernetesServiceHost)).NotTo(HaveOccurred())
		Expect(os.Unsetenv(common.EnvKubernetesServicePort)).NotTo(HaveOccurred())
	})

	It("applies server.coreRequest and server.coreLimit to the server container resources", func() {
		coreRequest := resource.MustParse("500m")
		coreLimit := resource.MustParse("1")
		conn.Spec.Server.CoreRequest = &coreRequest
		conn.Spec.Server.CoreLimit = &coreLimit
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: conn.Namespace,
			},
		}

		err := reconciler.mutateServerPod(context.TODO(), conn, pod)
		Expect(err).NotTo(HaveOccurred())
		Expect(pod.Spec.Containers).NotTo(BeEmpty())

		container := pod.Spec.Containers[0]
		Expect(container.Name).To(Equal(common.SparkDriverContainerName))
		Expect(cpuMilliValue(container.Resources.Requests[corev1.ResourceCPU])).To(Equal(int64(500)))
		Expect(cpuMilliValue(container.Resources.Limits[corev1.ResourceCPU])).To(Equal(int64(1000)))
	})

	It("does not set CPU resources when server.coreRequest and coreLimit are omitted", func() {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: conn.Namespace,
			},
		}

		err := reconciler.mutateServerPod(context.TODO(), conn, pod)
		Expect(err).NotTo(HaveOccurred())

		container := pod.Spec.Containers[0]
		Expect(container.Resources.Requests).To(BeEmpty())
		Expect(container.Resources.Limits).To(BeEmpty())
	})

	It("overrides template CPU request when server.coreRequest is specified, preserving other template resources", func() {
		coreRequest := resource.MustParse("500m")
		conn.Spec.Server.CoreRequest = &coreRequest
		conn.Spec.Server.Template = &corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  common.SparkDriverContainerName,
						Image: image,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("1"),
								corev1.ResourceMemory: resource.MustParse("1Gi"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("2"),
								corev1.ResourceMemory: resource.MustParse("1Gi"),
							},
						},
					},
				},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: conn.Namespace,
			},
		}

		err := reconciler.mutateServerPod(context.TODO(), conn, pod)
		Expect(err).NotTo(HaveOccurred())

		container := pod.Spec.Containers[0]
		Expect(cpuMilliValue(container.Resources.Requests[corev1.ResourceCPU])).To(Equal(int64(500)))
		Expect(memValue(container.Resources.Requests[corev1.ResourceMemory])).To(Equal(int64(1) << 30))
		Expect(cpuMilliValue(container.Resources.Limits[corev1.ResourceCPU])).To(Equal(int64(2000)))
		Expect(memValue(container.Resources.Limits[corev1.ResourceMemory])).To(Equal(int64(1) << 30))
	})

	It("preserves template CPU resources when server.coreRequest and coreLimit are omitted", func() {
		conn.Spec.Server.Template = &corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  common.SparkDriverContainerName,
						Image: image,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU: resource.MustParse("2"),
							},
						},
					},
				},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: conn.Namespace,
			},
		}

		err := reconciler.mutateServerPod(context.TODO(), conn, pod)
		Expect(err).NotTo(HaveOccurred())

		container := pod.Spec.Containers[0]
		Expect(cpuMilliValue(container.Resources.Requests[corev1.ResourceCPU])).To(Equal(int64(2000)))
	})

	It("prefers server.coreRequest over server.cores for the CPU request", func() {
		cores := int32(4)
		coreRequest := resource.MustParse("500m")
		conn.Spec.Server.Cores = &cores
		conn.Spec.Server.CoreRequest = &coreRequest
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: conn.Namespace,
			},
		}

		err := reconciler.mutateServerPod(context.TODO(), conn, pod)
		Expect(err).NotTo(HaveOccurred())

		container := pod.Spec.Containers[0]
		Expect(cpuMilliValue(container.Resources.Requests[corev1.ResourceCPU])).To(Equal(int64(500)))
	})

	It("uses server.cores as the CPU request when server.coreRequest is omitted", func() {
		cores := int32(2)
		conn.Spec.Server.Cores = &cores
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: conn.Namespace,
			},
		}

		err := reconciler.mutateServerPod(context.TODO(), conn, pod)
		Expect(err).NotTo(HaveOccurred())

		container := pod.Spec.Containers[0]
		Expect(cpuMilliValue(container.Resources.Requests[corev1.ResourceCPU])).To(Equal(int64(2000)))
		Expect(container.Resources.Limits).NotTo(HaveKey(corev1.ResourceCPU))
	})

	It("overrides template CPU request with server.cores when server.coreRequest is omitted", func() {
		cores := int32(2)
		conn.Spec.Server.Cores = &cores
		conn.Spec.Server.Template = &corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  common.SparkDriverContainerName,
						Image: image,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU: resource.MustParse("1"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU: resource.MustParse("3"),
							},
						},
					},
				},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: conn.Namespace,
			},
		}

		err := reconciler.mutateServerPod(context.TODO(), conn, pod)
		Expect(err).NotTo(HaveOccurred())

		container := pod.Spec.Containers[0]
		Expect(cpuMilliValue(container.Resources.Requests[corev1.ResourceCPU])).To(Equal(int64(2000)))
		Expect(cpuMilliValue(container.Resources.Limits[corev1.ResourceCPU])).To(Equal(int64(3000)))
	})

	It("does not pass spark.driver.cores to the server", func() {
		cores := int32(2)
		conn.Spec.Server.Cores = &cores
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: conn.Namespace,
			},
		}

		err := reconciler.mutateServerPod(context.TODO(), conn, pod)
		Expect(err).NotTo(HaveOccurred())

		Expect(pod.Spec.Containers[0].Args).NotTo(ContainElement(ContainSubstring(common.SparkDriverCores)))
	})

	It("does not mutate the server pod template", func() {
		coreRequest := resource.MustParse("500m")
		conn.Spec.Server.CoreRequest = &coreRequest
		conn.Spec.Server.Template = &corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{"template-label": "template-value"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name: common.SparkDriverContainerName,
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU: resource.MustParse("1"),
							},
						},
					},
				},
			},
		}
		original := conn.Spec.Server.Template.DeepCopy()
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: conn.Namespace,
			},
		}

		err := reconciler.mutateServerPod(context.TODO(), conn, pod)
		Expect(err).NotTo(HaveOccurred())

		Expect(conn.Spec.Server.Template.Spec.Containers[0].Image).To(BeEmpty())
		Expect(conn.Spec.Server.Template.Labels).NotTo(HaveKey(common.LabelSparkVersion))
		Expect(apiequality.Semantic.DeepEqual(original, conn.Spec.Server.Template)).To(BeTrue(),
			"mutateServerPod must not mutate the SparkConnect's pod template")
	})
})

func cpuMilliValue(q resource.Quantity) int64 {
	return q.MilliValue()
}

func memValue(q resource.Quantity) int64 {
	return q.Value()
}

var _ = Describe("mutateServerPod GPU support", func() {
	var (
		conn       *v1alpha1.SparkConnect
		reconciler *Reconciler
	)

	BeforeEach(func() {
		conn = &v1alpha1.SparkConnect{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-connect", Namespace: "default", UID: "test-uid"},
			Spec: v1alpha1.SparkConnectSpec{
				SparkVersion: "4.0.0",
				Image:        ptr.To("example.com/spark:gpu"),
			},
		}
		reconciler = &Reconciler{scheme: scheme.Scheme}
		Expect(os.Setenv(common.EnvKubernetesServiceHost, "127.0.0.1")).To(Succeed())
		Expect(os.Setenv(common.EnvKubernetesServicePort, "443")).To(Succeed())
		DeferCleanup(os.Unsetenv, common.EnvKubernetesServiceHost)
		DeferCleanup(os.Unsetenv, common.EnvKubernetesServicePort)
	})

	It("does not request GPUs for CPU-only sessions", func() {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
		Expect(reconciler.mutateServerPod(context.Background(), conn, pod)).To(Succeed())
		Expect(pod.Spec.Containers[0].Resources.Requests).NotTo(HaveKey(corev1.ResourceName("nvidia.com/gpu")))
		Expect(pod.Spec.Containers[0].Resources.Limits).NotTo(HaveKey(corev1.ResourceName("nvidia.com/gpu")))
	})

	It("does not request a server GPU for an executor-only GPU session", func() {
		conn.Spec.Executor.GPU = &v1alpha1.GPUSpec{Name: "nvidia.com/gpu", Quantity: 2}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
		Expect(reconciler.mutateServerPod(context.Background(), conn, pod)).To(Succeed())
		args := pod.Spec.Containers[0].Args
		Expect(args).To(ContainElement("spark.executor.resource.gpu.amount=2"))
		Expect(args).To(ContainElement("spark.executor.resource.gpu.vendor=nvidia.com"))
		Expect(args).NotTo(ContainElement(ContainSubstring("spark.driver.resource.gpu.amount")))
		Expect(pod.Spec.Containers[0].Resources.Limits).NotTo(HaveKey(corev1.ResourceName("nvidia.com/gpu")))
	})

	DescribeTable("preserves the pod template and sidecars while setting matching GPU requests and limits",
		func(containerName string) {
			template := &corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"custom": "label"}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{
					{Name: "metrics", Image: "example.com/metrics:latest"},
					{Name: containerName, Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), "nvidia.com/gpu": resource.MustParse("9")},
						Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi"), "nvidia.com/gpu": resource.MustParse("9")},
					}},
				}},
			}
			// A custom container name uses the same first-container fallback as image selection.
			index := 1
			if containerName == "custom" {
				template.Spec.Containers[0], template.Spec.Containers[1] = template.Spec.Containers[1], template.Spec.Containers[0]
				index = 0
			}
			before := template.DeepCopy()
			conn.Spec.Server.GPU = &v1alpha1.GPUSpec{Name: "nvidia.com/gpu", Quantity: 2}
			conn.Spec.Server.Template = template

			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: conn.Namespace}}
			Expect(reconciler.mutateServerPod(context.Background(), conn, pod)).To(Succeed())

			containers := pod.Spec.Containers
			Expect(containers).To(HaveLen(2))
			Expect(containers[1-index]).To(Equal(before.Spec.Containers[1-index]))
			Expect(containers[index].Resources.Requests).To(HaveKeyWithValue(corev1.ResourceCPU, resource.MustParse("1")))
			Expect(containers[index].Resources.Limits).To(HaveKeyWithValue(corev1.ResourceMemory, resource.MustParse("1Gi")))
			gpuName := corev1.ResourceName("nvidia.com/gpu")
			Expect(containers[index].Resources.Requests.Name(gpuName, resource.DecimalSI).Value()).To(Equal(int64(2)))
			Expect(containers[index].Resources.Limits.Name(gpuName, resource.DecimalSI).Value()).To(Equal(int64(2)))
			// The user's template must not be mutated.
			Expect(template).To(Equal(before))
		},
		Entry("named container", common.SparkDriverContainerName),
		Entry("first container", "custom"),
	)
})

var _ = Describe("SparkConnect GPU API validation", func() {
	var conn *v1alpha1.SparkConnect

	BeforeEach(func() {
		conn = &v1alpha1.SparkConnect{
			ObjectMeta: metav1.ObjectMeta{GenerateName: "gpu-connect-", Namespace: "default"},
			Spec: v1alpha1.SparkConnectSpec{
				SparkVersion: "4.0.0",
				Image:        ptr.To("example.com/spark:gpu"),
			},
		}
	})

	It("retains both GPU specifications through the API server and deep copies", func() {
		conn.Spec.Server.GPU = &v1alpha1.GPUSpec{Name: "amd.com/gpu", Quantity: 1}
		conn.Spec.Executor.GPU = &v1alpha1.GPUSpec{Name: "nvidia.com/gpu", Quantity: 2}
		Expect(k8sClient.Create(context.Background(), conn)).To(Succeed())
		DeferCleanup(k8sClient.Delete, context.Background(), conn)

		stored := &v1alpha1.SparkConnect{}
		Expect(k8sClient.Get(context.Background(), client.ObjectKeyFromObject(conn), stored)).To(Succeed())
		Expect(stored.Spec.Server.GPU).To(Equal(conn.Spec.Server.GPU))
		Expect(stored.Spec.Executor.GPU).To(Equal(conn.Spec.Executor.GPU))

		copied := stored.DeepCopy()
		copied.Spec.Server.GPU.Quantity = 3
		copied.Spec.Executor.GPU.Name = "amd.com/gpu"
		Expect(stored.Spec.Server.GPU.Quantity).To(Equal(int64(1)))
		Expect(stored.Spec.Executor.GPU.Name).To(Equal("nvidia.com/gpu"))
	})

	DescribeTable("rejects invalid GPU resources in the CRD schema",
		func(server bool, name string, quantity int64) {
			gpu := &v1alpha1.GPUSpec{Name: name, Quantity: quantity}
			if server {
				conn.Spec.Server.GPU = gpu
			} else {
				conn.Spec.Executor.GPU = gpu
			}
			err := k8sClient.Create(context.Background(), conn)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "expected schema rejection, got %v", err)
		},
		Entry("zero server GPUs", true, "nvidia.com/gpu", int64(0)),
		Entry("negative executor GPUs", false, "nvidia.com/gpu", int64(-1)),
		Entry("missing vendor", false, "gpu", int64(1)),
		Entry("empty resource name", true, "", int64(1)),
		Entry("invalid vendor", false, "bad..example/gpu", int64(1)),
		Entry("unsupported resource suffix", true, "nvidia.com/other", int64(1)),
	)
})

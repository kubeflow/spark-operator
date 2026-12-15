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

package webhook

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	netutils "k8s.io/utils/net"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
)

// supportedServiceTypes are the Service types the controller can create, since it never sets spec.externalName.
var supportedServiceTypes = []corev1.ServiceType{
	corev1.ServiceTypeClusterIP,
	corev1.ServiceTypeNodePort,
	corev1.ServiceTypeLoadBalancer,
}

// validateServiceOptions rejects web UI and driver ingress Service and Ingress fields that the API server would refuse when the controller creates those objects.
func validateServiceOptions(spec *v1beta2.SparkApplicationSpec, root *field.Path) error {
	var errs field.ErrorList
	errs = append(errs, validateSparkUIPort(spec.SparkConf, root.Child("sparkConf"))...)
	if ui := spec.SparkUIOptions; ui != nil {
		path := root.Child("sparkUIOptions")
		errs = append(errs, validateServiceFields(path, ui.ServicePort, ui.ServicePortName, ui.ServiceType, ui.ServiceLabels, ui.ServiceAnnotations)...)
		errs = append(errs, validateIngressFields(path, ui.IngressAnnotations, ui.IngressTLS)...)
	}
	for i, opt := range spec.DriverIngressOptions {
		path := root.Child("driverIngressOptions").Index(i)
		errs = append(errs, validateServiceFields(path, opt.ServicePort, opt.ServicePortName, opt.ServiceType, opt.ServiceLabels, opt.ServiceAnnotations)...)
		errs = append(errs, validateIngressFields(path, opt.IngressAnnotations, opt.IngressTLS)...)
	}
	return errs.ToAggregate()
}

// The port range Spark accepts for spark.ui.port, apart from 0.
const (
	minSparkUIPort = 1024
	maxSparkUIPort = 65535
)

// validateSparkUIPort checks spark.ui.port because the controller uses it as the web UI Service target port, and as the Service port when sparkUIOptions is unset.
func validateSparkUIPort(sparkConf map[string]string, path *field.Path) field.ErrorList {
	value, ok := sparkConf[common.SparkUIPortKey]
	if !ok {
		return nil
	}
	path = path.Key(common.SparkUIPortKey)
	// Spark trims surrounding whitespace from integer configuration values.
	port, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil {
		return field.ErrorList{field.Invalid(path, value, "must be an integer")}
	}
	// Spark only binds the web UI to 1024-65535, or to a random port for 0, which the Service cannot target.
	if port < minSparkUIPort || port > maxSparkUIPort {
		return field.ErrorList{field.Invalid(path, value, fmt.Sprintf("must be between %d and %d, inclusive", minSparkUIPort, maxSparkUIPort))}
	}
	return nil
}

func validateServiceFields(path *field.Path, port *int32, portName *string, serviceType *corev1.ServiceType, labels, annotations map[string]string) field.ErrorList {
	var errs field.ErrorList
	if port != nil {
		for _, msg := range validation.IsValidPortNum(int(*port)) {
			errs = append(errs, field.Invalid(path.Child("servicePort"), *port, msg))
		}
	}
	if portName != nil && *portName != "" {
		for _, msg := range validation.IsDNS1123Label(*portName) {
			errs = append(errs, field.Invalid(path.Child("servicePortName"), *portName, msg))
		}
	}
	// The API server defaults an empty type to ClusterIP.
	if serviceType != nil && *serviceType != "" && !slices.Contains(supportedServiceTypes, *serviceType) {
		errs = append(errs, field.NotSupported(path.Child("serviceType"), *serviceType, supportedServiceTypes))
	}
	errs = append(errs, metav1validation.ValidateLabels(labels, path.Child("serviceLabels"))...)
	errs = append(errs, apivalidation.ValidateAnnotations(annotations, path.Child("serviceAnnotations"))...)
	errs = append(errs, validateSourceRangesAnnotation(path.Child("serviceAnnotations"), serviceType, annotations)...)
	return errs
}

// validateSourceRangesAnnotation applies the API server's rule for the load balancer source ranges annotation, since the controller never sets spec.loadBalancerSourceRanges.
func validateSourceRangesAnnotation(path *field.Path, serviceType *corev1.ServiceType, annotations map[string]string) field.ErrorList {
	value, ok := annotations[corev1.AnnotationLoadBalancerSourceRangesKey]
	if !ok {
		return nil
	}
	path = path.Key(corev1.AnnotationLoadBalancerSourceRangesKey)
	var errs field.ErrorList
	if serviceType == nil || *serviceType != corev1.ServiceTypeLoadBalancer {
		errs = append(errs, field.Forbidden(path, "may only be used when serviceType is LoadBalancer"))
	}
	if value = strings.TrimSpace(value); value != "" {
		for _, cidr := range strings.Split(value, ",") {
			if _, _, err := netutils.ParseCIDRSloppy(strings.TrimSpace(cidr)); err != nil {
				errs = append(errs, field.Invalid(path, value, "must be a comma-separated list of CIDRs"))
				break
			}
		}
	}
	return errs
}

// validateIngressFields mirrors the API server's Ingress annotation and spec.tls checks.
func validateIngressFields(path *field.Path, annotations map[string]string, tls []networkingv1.IngressTLS) field.ErrorList {
	errs := apivalidation.ValidateAnnotations(annotations, path.Child("ingressAnnotations"))
	for i, t := range tls {
		tlsPath := path.Child("ingressTLS").Index(i)
		for j, host := range t.Hosts {
			msgs := validation.IsDNS1123Subdomain(host)
			if strings.Contains(host, "*") {
				msgs = validation.IsWildcardDNS1123Subdomain(host)
			}
			for _, msg := range msgs {
				errs = append(errs, field.Invalid(tlsPath.Child("hosts").Index(j), host, msg))
			}
		}
		if t.SecretName != "" {
			for _, msg := range apivalidation.NameIsDNSSubdomain(t.SecretName, false) {
				errs = append(errs, field.Invalid(tlsPath.Child("secretName"), t.SecretName, msg))
			}
		}
	}
	return errs
}

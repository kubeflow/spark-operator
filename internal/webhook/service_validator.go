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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apivalidation "k8s.io/apimachinery/pkg/api/validation"
	metav1validation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
)

// supportedServiceTypes are the Service types the controller can create, since it never sets spec.externalName.
var supportedServiceTypes = []corev1.ServiceType{
	corev1.ServiceTypeClusterIP,
	corev1.ServiceTypeNodePort,
	corev1.ServiceTypeLoadBalancer,
}

// validateServiceOptions rejects web UI and driver ingress Service and Ingress fields that the API
// server would refuse when the controller creates those objects.
func validateServiceOptions(spec *v1beta2.SparkApplicationSpec, root *field.Path) error {
	var errs field.ErrorList
	errs = append(errs, validateSparkUIPort(root.Child("sparkConf"), spec.SparkConf)...)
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

// validateSourceRangesAnnotation checks the annotation because the controller never sets
// spec.loadBalancerSourceRanges, which would take precedence over it.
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
		// Clusters before Kubernetes 1.36 accept CIDRs that strict validation rejects.
		for _, cidr := range strings.Split(value, ",") {
			errs = append(errs, validation.IsValidCIDRForLegacyField(path, strings.TrimSpace(cidr), false, nil)...)
		}
	}
	return errs
}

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

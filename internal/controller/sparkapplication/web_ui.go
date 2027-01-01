/*
Copyright 2017 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sparkapplication

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	networkingv1 "k8s.io/api/networking/v1"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
	"github.com/kubeflow/spark-operator/v2/pkg/util"
)

func (r *Reconciler) configWebUI(_ context.Context, app *v1beta2.SparkApplication) error {
	if !r.options.EnableUIService || r.options.IngressURLFormat == "" {
		return nil
	}

	ingressURL, err := getDriverIngressURL(r.options.IngressURLFormat, app)
	if err != nil {
		return fmt.Errorf("failed to get ingress url: %v", err)
	}
	if ingressURL.Path == "" {
		return nil
	}

	if app.Spec.SparkConf == nil {
		app.Spec.SparkConf = make(map[string]string)
	}
	util.SetIfNotExists(app.Spec.SparkConf, common.SparkUIProxyBase, ingressURL.Path)
	util.SetIfNotExists(app.Spec.SparkConf, common.SparkUIProxyRedirectURI, "/")
	return nil
}

func (r *Reconciler) createWebUIService(ctx context.Context, app *v1beta2.SparkApplication) (*SparkService, error) {
	portName := getWebUIServicePortName(app)
	port, err := getWebUIServicePort(app)
	if err != nil {
		return nil, fmt.Errorf("invalid Spark UI servicePort: %w", err)
	}

	targetPort, err := getWebUITargetPort(app)
	if err != nil {
		return nil, fmt.Errorf("invalid Spark UI targetPort: %w", err)
	}

	serviceName := util.GetDefaultUIServiceName(app)
	serviceType := util.GetWebUIServiceType(app)
	serviceLabels := util.GetWebUIServiceLabels(app)
	serviceAnnotations := util.GetWebUIServiceAnnotations(app)

	return r.createDriverIngressService(ctx, app, portName, port, targetPort, serviceName, serviceType, serviceAnnotations, serviceLabels)
}

func (r *Reconciler) createWebUIIngress(ctx context.Context, app *v1beta2.SparkApplication, service SparkService, ingressURL *url.URL, ingressClassName string, defaultIngressTLS []networkingv1.IngressTLS, defaultIngressAnnotations map[string]string) (*SparkIngress, error) {
	ingressName := util.GetDefaultUIIngressName(app)

	// Resolve annotations and TLS: per-entry values take precedence, falling back to defaults
	ingressAnnotations := util.GetWebUIIngressAnnotations(app)
	if len(ingressAnnotations) == 0 {
		ingressAnnotations = defaultIngressAnnotations
	}
	ingressTLS := util.GetWebUIIngressTLS(app)
	if len(ingressTLS) == 0 {
		ingressTLS = defaultIngressTLS
	}

	if util.IngressCapabilities.Has("networking.k8s.io/v1") {
		return r.createDriverIngressV1(ctx, app, service, ingressName, ingressURL, ingressClassName, ingressTLS, ingressAnnotations)
	}
	return r.createDriverIngressLegacy(ctx, app, service, ingressName, ingressURL, ingressTLS, ingressAnnotations)
}

func getWebUIServicePortName(app *v1beta2.SparkApplication) string {
	if app.Spec.SparkUIOptions == nil {
		return common.DefaultSparkWebUIPortName
	}
	portName := app.Spec.SparkUIOptions.ServicePortName
	if portName != nil {
		return *portName
	}
	return common.DefaultSparkWebUIPortName
}

func getWebUIServicePort(app *v1beta2.SparkApplication) (int32, error) {
	if app.Spec.SparkUIOptions == nil {
		return getWebUITargetPort(app)
	}
	port := app.Spec.SparkUIOptions.ServicePort
	if port != nil {
		return *port, nil
	}
	return common.DefaultSparkWebUIPort, nil
}

// getWebUITargetPort attempts to get the Spark web UI port from configuration property spark.ui.port
// in Spec.SparkConf if it is present, otherwise the default port is returned.
// Note that we don't attempt to get the port from Spec.SparkConfigMap.
func getWebUITargetPort(app *v1beta2.SparkApplication) (int32, error) {
	portStr, ok := app.Spec.SparkConf[common.SparkUIPortKey]
	if !ok {
		return common.DefaultSparkWebUIPort, nil
	}
	// Spark trims whitespace around integer config values, so a value
	// like " 4040 " is valid there and must stay valid here.
	port, err := strconv.ParseInt(strings.TrimSpace(portStr), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", common.SparkUIPortKey, portStr, err)
	}
	if port < 1 || port > 65535 {
		return 0, fmt.Errorf("invalid %s %q: port must be between 1 and 65535", common.SparkUIPortKey, portStr)
	}
	return int32(port), nil
}

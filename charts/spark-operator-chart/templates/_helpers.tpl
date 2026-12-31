{{- /*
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
*/ -}}

{{/* vim: set filetype=mustache: */}}
{{/*
Expand the name of the chart.
*/}}
{{- define "spark-operator.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "spark-operator.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Keep the Service suffix and distinguish releases that share a truncated prefix. */}}
{{- define "spark-operator.serviceName" -}}
{{- $base := include "spark-operator.fullname" .root -}}
{{- $name := printf "%s-%s" $base .suffix -}}
{{- if le (len $name) 63 -}}
{{- $name -}}
{{- else -}}
{{- $hash := sha256sum $name | trunc 8 -}}
{{- $prefixLen := sub 63 (add (len .suffix) (len $hash) 2) | int -}}
{{- printf "%s-%s-%s" (trunc $prefixLen $base | trimSuffix "-") $hash .suffix -}}
{{- end -}}
{{- end -}}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "spark-operator.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Common labels
*/}}
{{- define "spark-operator.labels" -}}
helm.sh/chart: {{ include "spark-operator.chart" . }}
{{ include "spark-operator.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- with .Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "spark-operator.selectorLabels" -}}
app.kubernetes.io/name: {{ include "spark-operator.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Namespace for the operator's namespaced resources.
*/}}
{{- define "spark-operator.namespace" -}}
{{- .Values.namespaceOverride | default .Release.Namespace -}}
{{- end -}}

{{/*
Spark Operator image
*/}}
{{- define "spark-operator.image" -}}
{{ printf "%s/%s:%s" .Values.image.registry .Values.image.repository (.Values.image.tag | default .Chart.AppVersion | toString) }}
{{- end -}}

{{/*
Name of the public ConfigMap that exposes the Spark Operator control-plane version.
*/}}
{{- define "spark-operator.publicConfigMap.name" -}}
kubeflow-spark-public
{{- end -}}

{{/*
Namespace of the public ConfigMap and its RBAC resources.
*/}}
{{- define "spark-operator.publicConfigMap.namespace" -}}
{{- .Values.publicConfigMap.namespace | default (include "spark-operator.namespace" .) -}}
{{- end -}}

{{/*
Spark Operator control-plane version, e.g. v2.5.0.
*/}}
{{- define "spark-operator.version" -}}
{{- printf "v%s" (.Chart.AppVersion | toString | trimPrefix "v") -}}
{{- end -}}

{{/*
Whether the RestSubmitter feature gate is enabled.
*/}}
{{- define "spark-operator.submitter.enabled" -}}
{{- range .Values.controller.featureGates -}}
{{- if and (eq .name "RestSubmitter") .enabled -}}true{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Whether the DefaultTimeToLive feature gate is enabled.
*/}}
{{- define "spark-operator.defaultTimeToLive.enabled" -}}
{{- range .Values.controller.featureGates -}}
{{- if and (eq .name "DefaultTimeToLive") .enabled -}}true{{- end -}}
{{- end -}}
{{- end -}}

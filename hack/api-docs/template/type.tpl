{{- define "type" }}
{{- $type := . }}
{{- $version := base .Package }}
{{- if markdownShouldRenderType . }}

<a id="{{ $version }}-{{ lower .Name }}"></a>

#### {{ .Name }}
{{- if .IsAlias }}

_Underlying type:_ _{{ template "typeLink" (list $version (markdownRenderTypeLink .UnderlyingType)) }}_
{{- end }}
{{- if .Doc }}

{{ .Doc | replace "<" "&lt;" }}
{{- end }}
{{- if .Validation }}

_Validation:_
{{- range .Validation }}
- {{ . }}
{{- end }}
{{- end }}
{{- if .References }}

_Appears in:_
{{- range .SortedReferences }}
- {{ template "typeLink" (list $version (markdownRenderTypeLink .)) }}
{{- end }}
{{- end }}
{{- if .Members }}

| Field | Description | Validation |
| --- | --- | --- |
{{- if .GVK }}
| `apiVersion` _string_ | `{{ .GVK.Group }}/{{ .GVK.Version }}` | |
| `kind` _string_ | `{{ .GVK.Kind }}` | |
{{- end }}
{{- range .Members }}
| `{{ .Name }}` _{{ template "typeLink" (list $version (markdownRenderType .Type)) }}_ | {{ template "fieldDoc" . }} | {{ range $i, $rule := .Validation }}{{ if $i }}<br />{{ end }}{{ markdownRenderFieldDoc $rule }}{{ end }} |
{{- end }}
{{- end }}
{{- if .EnumValues }}

| Value | Description |
| --- | --- |
{{- range .EnumValues }}
| `{{ .Name | default "\"\"" }}` | {{ markdownRenderFieldDoc .Doc }} |
{{- end }}
{{- end }}
{{- end }}
{{- end -}}

{{- define "fieldDoc" -}}
{{- if eq .Name "metadata" -}}
Refer to the Kubernetes API documentation for the fields of `metadata`.
{{- else -}}
{{ .Doc | replace "<" "&lt;" | markdownRenderFieldDoc }}
{{- end -}}
{{- end -}}

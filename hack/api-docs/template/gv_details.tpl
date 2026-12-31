{{- define "gvDetails" }}
## {{ .GroupVersionString }}

{{ .Doc }}
{{- $gv := . }}
{{- if .Kinds }}

### Resource Types
{{- range .SortedKinds }}
- {{ template "typeLink" (list $gv.Version (markdownRenderTypeLink ($gv.TypeForKind .))) }}
{{- end }}
{{- end }}
{{- range .SortedTypes }}
{{- template "type" . }}
{{- end }}
{{- end -}}

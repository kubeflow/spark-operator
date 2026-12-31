{{- /*
The two API versions have types with the same name, so an anchor needs the version too.
Arguments: the version and a link rendered by crd-ref-docs, which has the name only.
*/ -}}
{{- define "typeLink" -}}
{{- index . 1 | replace "](#" (printf "](#%s-" (index . 0)) -}}
{{- end -}}

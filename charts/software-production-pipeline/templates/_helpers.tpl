{{- define "spp.name" -}}
{{- printf "%s-spp" .Release.Name | trunc 54 | trimSuffix "-" -}}
{{- end -}}

{{- define "spp.selector" -}}
app.kubernetes.io/name: software-production-pipeline
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "spp.labels" -}}
{{ include "spp.selector" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

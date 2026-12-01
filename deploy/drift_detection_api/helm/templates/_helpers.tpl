{{- define "drift-detection-api.name" -}}
drift-detection-api
{{- end -}}

{{- define "drift-detection-api.labels" -}}
app.kubernetes.io/name: {{ include "drift-detection-api.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end -}}

{{- define "drift-detection-api.selectorLabels" -}}
app.kubernetes.io/name: {{ include "drift-detection-api.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

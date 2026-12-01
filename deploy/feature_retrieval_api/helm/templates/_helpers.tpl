{{- define "feature-retrieval-api.name" -}}
feature-retrieval-api
{{- end -}}

{{- define "feature-retrieval-api.labels" -}}
app.kubernetes.io/name: {{ include "feature-retrieval-api.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end -}}

{{- define "feature-retrieval-api.selectorLabels" -}}
app.kubernetes.io/name: {{ include "feature-retrieval-api.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "rmqo.selectorLabels" -}}
app.kubernetes.io/name: rabbitmq-cluster-operator
app.kubernetes.io/component: rabbitmq-operator
{{- end }}

{{- define "rmqo.labels" -}}
{{ include "rmqo.selectorLabels" . }}
app.kubernetes.io/part-of: rabbitmq
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end }}

{{/* vim: set filetype=mustache: */}}

{{- define "coa.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "coa.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else if contains (include "coa.name" .) .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name (include "coa.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Namespace of the coa-foundation release. */}}
{{- define "coa.fns" -}}
{{- default .Release.Namespace .Values.foundation.namespace -}}
{{- end -}}

{{/* `{resourcePrefix}-{environment}`, the AWS profile's prefixed() stem. */}}
{{- define "coa.prefix" -}}
{{- printf "%s-%s" .Values.global.resourcePrefix .Values.global.environment -}}
{{- end -}}

{{- define "coa.publicPort" -}}
{{- with .Values.routing.publicPort }}:{{ . }}{{ end -}}
{{- end -}}

{{- define "coa.webOrigin" -}}
{{- printf "%s://%s%s" .Values.routing.scheme .Values.routing.host (include "coa.publicPort" .) -}}
{{- end -}}

{{- define "coa.apiOrigin" -}}
{{- printf "%s://%s%s" .Values.routing.scheme .Values.routing.apiHost (include "coa.publicPort" .) -}}
{{- end -}}

{{/*
Render a value with tpl until it no longer contains "{{" (values may
reference other templated values). Usage: include "coa.tpl" (list $value $)
*/}}
{{- define "coa.tpl" -}}
{{- $v := toString (index . 0) -}}
{{- $root := index . 1 -}}
{{- range until 4 -}}
{{- if contains "{{" $v -}}
{{- $v = tpl $v $root -}}
{{- end -}}
{{- end -}}
{{- $v -}}
{{- end -}}

{{/*
Deep merge that, unlike mergeOverwrite, lets `false`/empty values in the
source override the destination. Usage: include "coa.merge" (list $dst $src) | fromYaml
*/}}
{{- define "coa.merge" -}}
{{- $dst := deepCopy (index . 0 | default dict) -}}
{{- range $k, $v := (index . 1 | default dict) -}}
{{- if and (kindIs "map" $v) (kindIs "map" (get $dst $k)) -}}
{{- $_ := set $dst $k (include "coa.merge" (list (get $dst $k) $v) | fromYaml) -}}
{{- else -}}
{{- $_ := set $dst $k $v -}}
{{- end -}}
{{- end -}}
{{- toYaml $dst -}}
{{- end -}}

{{- define "coa.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
app.kubernetes.io/name: {{ include "coa.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: coa
{{- end -}}

{{/* Usage: include "coa.componentLabels" (dict "root" $ "name" "worker") */}}
{{- define "coa.componentLabels" -}}
{{ include "coa.labels" .root }}
app.kubernetes.io/component: {{ .name }}
{{- end -}}

{{- define "coa.selectorLabels" -}}
app.kubernetes.io/name: {{ include "coa.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .name }}
{{- end -}}

{{/* Usage: include "coa.image" (dict "root" $ "image" $spec.image) */}}
{{- define "coa.image" -}}
{{- $g := .root.Values.global -}}
{{- $tag := .image.tag | default $g.imageTag | default .root.Chart.AppVersion -}}
{{- $repo := .image.repository -}}
{{- if $g.imageRegistry -}}
{{- printf "%s/%s:%s" (trimSuffix "/" $g.imageRegistry) $repo $tag -}}
{{- else -}}
{{- printf "%s:%s" $repo $tag -}}
{{- end -}}
{{- end -}}

{{- define "coa.secretName" -}}
{{- default (printf "%s-app" (include "coa.fullname" .)) .Values.secrets.existingSecret -}}
{{- end -}}

{{- define "coa.configMapName" -}}
{{- printf "%s-config" (include "coa.fullname" .) -}}
{{- end -}}

{{- define "coa.serviceAccountName" -}}
{{- printf "%s-%s" (include "coa.fullname" .root) .name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Annotations that turn a resource the pre-install migration hook depends on
into a hook itself (normal resources do not exist yet when pre-install runs).
*/}}
{{- define "coa.preHookAnnotations" -}}
{{- $root := .root | default . -}}
{{- if $root.Values.migrations.enabled }}
helm.sh/hook: pre-install,pre-upgrade
helm.sh/hook-weight: {{ .weight | default "-10" | quote }}
helm.sh/hook-delete-policy: before-hook-creation
{{- end }}
{{- end -}}

{{- define "coa.imagePullSecrets" -}}
{{- with .Values.global.imagePullSecrets }}
imagePullSecrets:
{{- range . }}
  - name: {{ . }}
{{- end }}
{{- end }}
{{- end -}}

{{/* Env var from the app Secret. Usage: include "coa.bootstrapSecretEnv" (dict "env" "X" "key" "Y" "secret" $name "optional" true) */}}
{{- define "coa.bootstrapSecretEnv" -}}
- name: {{ .env }}
  valueFrom:
    secretKeyRef:
      name: {{ .secret }}
      key: {{ .key | default .env }}
      optional: {{ .optional | default false }}
{{- end -}}

{{/* Minimal hardened container securityContext for the chart's tool containers. */}}
{{- define "coa.toolSecurityContext" -}}
allowPrivilegeEscalation: false
capabilities: { drop: [ALL] }
{{- end -}}

{{- define "coa.toolPodSecurityContext" -}}
runAsNonRoot: true
runAsUser: 10001
runAsGroup: 10001
seccompProfile: { type: RuntimeDefault }
{{- end -}}

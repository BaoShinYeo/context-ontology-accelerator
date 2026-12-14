{{- define "coa.labels" -}}
app.kubernetes.io/part-of: coa-foundation
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/instance: {{ .Release.Name }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version | replace "+" "_" }}
{{- end }}

{{/*
Return the decoded value of `key` from an existing Secret, or a fresh random
alphanumeric string. Keeps generated credentials stable across upgrades.
Usage: include "coa.secretValue" (dict "ctx" $ "name" "secret-name" "key" "password" "length" 32)
*/}}
{{- define "coa.secretValue" -}}
{{- $existing := lookup "v1" "Secret" .ctx.Release.Namespace .name -}}
{{- if and $existing $existing.data (hasKey $existing.data .key) -}}
{{- index $existing.data .key | b64dec -}}
{{- else -}}
{{- randAlphaNum (int (default 32 .length)) -}}
{{- end -}}
{{- end }}

{{/* Annotations for generated credential Secrets. */}}
{{- define "coa.secretAnnotations" -}}
helm.sh/resource-policy: keep
{{- end }}

{{/* Read-write service of the shared CloudNativePG cluster. */}}
{{- define "coa.postgres.host" -}}
{{ .Values.postgres.clusterName }}-rw
{{- end }}

{{/* S3 endpoint of the active object store. */}}
{{- define "coa.objectStore.endpoint" -}}
{{- if eq .Values.objectStore.provider "seaweedfs" -}}
{{- $svc := ternary "coa-seaweedfs-all-in-one" "coa-seaweedfs-s3" .Values.seaweedfs.allInOne.enabled -}}
http://{{ $svc }}.{{ .Release.Namespace }}.svc:8333
{{- else -}}
{{ required "objectStore.external.endpoint is required when objectStore.provider=external" .Values.objectStore.external.endpoint }}
{{- end -}}
{{- end }}

{{- define "coa.gpuResources" -}}
{{- $r := deepCopy (.resources | default dict) -}}
{{- if .gpu.enabled -}}
{{- $limits := $r.limits | default dict -}}
{{- $_ := set $limits .gpu.resourceName (.gpu.count | toString) -}}
{{- $_ := set $r "limits" $limits -}}
{{- end -}}
{{- toYaml $r -}}
{{- end }}

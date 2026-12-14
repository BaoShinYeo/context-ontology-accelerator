{{/*
All long-running workloads as a YAML map name -> merged spec:
`components`, one `vkg-<namespace>` per VKG namespace and one
`consumer-<group>` per consumer group.
Usage: $workloads := include "coa.workloads" . | fromYaml
*/}}
{{- define "coa.workloads" -}}
{{- $root := . -}}
{{- $out := dict -}}
{{- range $name, $c := .Values.components -}}
{{- $spec := include "coa.merge" (list $root.Values.componentDefaults $c) | fromYaml -}}
{{- if $spec.enabled -}}
{{- $_ := set $out $name $spec -}}
{{- end -}}
{{- end -}}
{{- if .Values.vkg.enabled -}}
{{- range .Values.vkg.namespaces -}}
{{- $spec := include "coa.merge" (list $root.Values.componentDefaults $root.Values.vkg.spec) | fromYaml -}}
{{- $_ := set $spec "env" (merge (dict "NAMESPACE" .) ($spec.env | default dict)) -}}
{{- $_ := set $spec "coaNamespace" . -}}
{{- $_ := set $out (printf "vkg-%s" . | lower | trunc 40 | trimSuffix "-") $spec -}}
{{- end -}}
{{- end -}}
{{- range .Values.consumers.groups -}}
{{- $base := include "coa.merge" (list $root.Values.componentDefaults $root.Values.consumers.defaults) | fromYaml -}}
{{- $spec := include "coa.merge" (list $base (omit . "name" "queues")) | fromYaml -}}
{{- $args := list -}}
{{- range .queues -}}
{{- $args = concat $args (list "--queue" (printf "%s-%s" (include "coa.prefix" $root) .)) -}}
{{- end -}}
{{- $_ := set $spec "args" (concat ($spec.args | default list) $args) -}}
{{- $_ := set $out (printf "consumer-%s" .name) $spec -}}
{{- end -}}
{{- toYaml $out -}}
{{- end -}}

{{/*
Env contract + component env. Usage:
include "coa.env" (dict "root" $ "name" $name "spec" $spec)
*/}}
{{- define "coa.env" -}}
{{- $root := .root -}}
{{- $own := .spec.env | default dict -}}
- name: COA_COMPONENT
  value: {{ .name | quote }}
{{- if .spec.coaEnv }}
{{- range $k, $v := $root.Values.env }}
{{- if not (hasKey $own $k) }}
- name: {{ $k }}
  value: {{ include "coa.tpl" (list $v $root) | quote }}
{{- end }}
{{- end }}
{{- range $root.Values.secretEnv }}
{{- if not (hasKey $own .name) }}
- name: {{ .name }}
  valueFrom:
    secretKeyRef:
      name: {{ include "coa.secretName" $root }}
      key: {{ .name }}
      {{- if .optional }}
      optional: true
      {{- end }}
{{- end }}
{{- end }}
{{- end }}
{{- range $k, $v := $own }}
- name: {{ $k }}
  value: {{ include "coa.tpl" (list $v $root) | quote }}
{{- end }}
{{- end -}}

{{/* Volumes for a COA pod. Usage: include "coa.volumes" (dict "root" $ "spec" $spec) */}}
{{- define "coa.volumes" -}}
- name: tmp
  emptyDir: {}
{{- if .spec.coaEnv }}
- name: coa-config
  configMap:
    name: {{ include "coa.configMapName" .root }}
{{- end }}
{{- if .spec.createsJobs }}
{{- range $name, $_ := .root.Values.jobTemplates }}
- name: job-{{ $name }}
  configMap:
    name: {{ include "coa.fullname" $.root }}-job-{{ $name }}
{{- end }}
{{- end }}
{{- with .spec.extraVolumes }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{- define "coa.volumeMounts" -}}
- name: tmp
  mountPath: /tmp
{{- if .spec.coaEnv }}
- name: coa-config
  mountPath: {{ dir .root.Values.env.COA_CONFIG_FILE }}
  readOnly: true
{{- end }}
{{- if .spec.createsJobs }}
{{- range $name, $_ := .root.Values.jobTemplates }}
- name: job-{{ $name }}
  mountPath: /etc/coa-jobs/{{ $name }}
  readOnly: true
{{- end }}
{{- end }}
{{- with .spec.extraVolumeMounts }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/*
Job launcher settings (coa_workflows.container_tasks) for a workload with
`createsJobs`: one COA_TASK_JOB_TEMPLATE_<TASK> per jobTemplates entry.
*/}}
{{- define "coa.jobTemplateEnv" -}}
{{- range $name, $_ := .root.Values.jobTemplates }}
- name: COA_TASK_JOB_TEMPLATE_{{ $name | upper | replace "-" "_" }}
  value: /etc/coa-jobs/{{ $name }}/job.yaml
{{- end }}
- name: COA_TASK_NAMESPACE
  value: {{ .root.Release.Namespace | quote }}
- name: COA_TASK_SERVICE_ACCOUNT
  value: {{ printf "%s-job" (include "coa.fullname" .root) | quote }}
- name: COA_TASK_TTL_SECONDS
  value: {{ .root.Values.jobDefaults.ttlSecondsAfterFinished | quote }}
{{- end -}}

{{/*
The main container of a workload or Job. Usage:
include "coa.container" (dict "root" $ "name" $name "spec" $spec)
*/}}
{{- define "coa.container" -}}
{{- $spec := .spec -}}
- name: {{ .name }}
  image: {{ include "coa.image" (dict "root" .root "image" $spec.image) }}
  imagePullPolicy: {{ .root.Values.global.imagePullPolicy }}
  {{- with $spec.command }}
  command: {{ toJson . }}
  {{- end }}
  {{- with $spec.args }}
  args: {{ toJson . }}
  {{- end }}
  {{- if $spec.coaEnv }}
  envFrom:
    - configMapRef:
        name: {{ include "coa.configMapName" .root }}-env
  {{- end }}
  env:
    {{- include "coa.env" . | nindent 4 }}
  {{- if $spec.createsJobs }}
    {{- include "coa.jobTemplateEnv" . | nindent 4 }}
  {{- end }}
  {{- if $spec.port }}
  ports:
    - name: http
      containerPort: {{ $spec.port }}
      protocol: TCP
  {{- $p := $spec.probe }}
  {{- if ne $p.type "none" }}
  {{- $handler := ternary (dict "httpGet" (dict "path" $p.path "port" "http")) (dict "tcpSocket" (dict "port" "http")) (eq $p.type "http") }}
  startupProbe:
    {{- toYaml $handler | nindent 4 }}
    periodSeconds: 5
    failureThreshold: {{ add (div (int $p.initialDelaySeconds) 5) 24 }}
  readinessProbe:
    {{- toYaml $handler | nindent 4 }}
    periodSeconds: {{ $p.periodSeconds }}
    timeoutSeconds: {{ $p.timeoutSeconds }}
    failureThreshold: 3
  livenessProbe:
    {{- toYaml $handler | nindent 4 }}
    periodSeconds: {{ $p.periodSeconds }}
    timeoutSeconds: {{ $p.timeoutSeconds }}
    failureThreshold: {{ $p.failureThreshold }}
  {{- end }}
  {{- end }}
  resources:
    {{- toYaml $spec.resources | nindent 4 }}
  securityContext:
    {{- toYaml $spec.securityContext | nindent 4 }}
  volumeMounts:
    {{- include "coa.volumeMounts" . | nindent 4 }}
{{- end -}}

{{/* Chart name */}}
{{- define "koshin.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Resource name prefix: the release name, plus the chart name unless it already contains it */}}
{{- define "koshin.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "koshin.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Labels; pass (dict "ctx" $ "component" "proxy") */}}
{{- define "koshin.labels" -}}
helm.sh/chart: {{ include "koshin.chart" .ctx }}
{{ include "koshin.selectorLabels" . }}
app.kubernetes.io/version: {{ .ctx.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .ctx.Release.Service }}
app.kubernetes.io/part-of: koshin
{{- with .ctx.Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{- define "koshin.selectorLabels" -}}
app.kubernetes.io/name: {{ include "koshin.name" .ctx }}
app.kubernetes.io/instance: {{ .ctx.Release.Name }}
{{- with .component }}
app.kubernetes.io/component: {{ . }}
{{- end }}
{{- end }}

{{/*
Image reference; pass (dict "ctx" $ "image" .Values.proxy.image). Without a `registry` key the image uses
`image.registry`; an empty one means Docker Hub. The tag defaults to the chart's appVersion.
*/}}
{{- define "koshin.image" -}}
{{- $registry := ternary .image.registry .ctx.Values.image.registry (hasKey .image "registry") }}
{{- $repo := printf "%s/%s" $registry .image.repository | trimPrefix "/" }}
{{- if .image.digest }}
{{- printf "%s@%s" $repo .image.digest }}
{{- else }}
{{- printf "%s:%s" $repo (.image.tag | default .ctx.Chart.AppVersion) }}
{{- end }}
{{- end }}

{{/* Full name of a subchart (mirrors the nats and valkey charts); pass (list $ "valkey-cache") */}}
{{- define "koshin.subchartFullname" -}}
{{- $ctx := index . 0 }}
{{- $chart := index . 1 }}
{{- $values := index $ctx.Values $chart | default dict }}
{{- if $values.fullnameOverride }}
{{- $values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default $chart $values.nameOverride }}
{{- if contains $name $ctx.Release.Name }}
{{- $ctx.Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" $ctx.Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "koshin.natsUrl" -}}
{{- if .Values.nats.enabled }}
{{- printf "nats://%s:%v" (include "koshin.subchartFullname" (list . "nats")) .Values.nats.config.nats.port }}
{{- else }}
{{- required "externalNats.url is required when nats.enabled is false" .Values.externalNats.url }}
{{- end }}
{{- end }}

{{/* NATS monitoring, for the job-processing test; for a cluster, the headless Service reaching each node */}}
{{- define "koshin.natsMonitoringEndpoint" -}}
{{- $headless := dig "headlessService" "name" "" .Values.nats | default (printf "%s-headless" (include "koshin.subchartFullname" (list . "nats"))) }}
{{- printf "%s.%s.svc.%s:%v" $headless .Release.Namespace .Values.clusterDomain .Values.nats.config.monitor.port }}
{{- end }}

{{- define "koshin.natsStreamReplicas" -}}
{{- if not (kindIs "invalid" .Values.natsSettings.streamReplicas) }}
{{- .Values.natsSettings.streamReplicas }}
{{- else if and .Values.nats.enabled .Values.nats.config.cluster.enabled }}
{{- .Values.nats.config.cluster.replicas }}
{{- else if eq .Values.profile "ha" }}
{{- 3 }}
{{- else }}
{{- 1 }}
{{- end }}
{{- end }}

{{- define "koshin.valkeySentinelEnabled" -}}
{{- if and .Values.valkey.enabled .Values.valkey.sentinel.enabled }}true{{ end }}
{{- end }}

{{- define "koshin.valkeyUrl" -}}
{{- if .Values.valkey.enabled }}
{{- $fullname := include "koshin.subchartFullname" (list . "valkey") }}
{{- if .Values.valkey.sentinel.enabled }}
{{- $sentinel := printf "%s-sentinel" ($fullname | trunc 43 | trimSuffix "-") }}
{{- printf "redis-sentinel://%s:%v?sentinelMasterId=%s" $sentinel .Values.valkey.sentinel.service.port .Values.valkey.sentinel.masterSet }}
{{- else }}
{{- printf "redis://%s:%v" $fullname .Values.valkey.service.port }}
{{- end }}
{{- else }}
{{- required "externalValkey.url is required when valkey.enabled is false" .Values.externalValkey.url }}
{{- end }}
{{- end }}

{{/* RENOVATE_REDIS_URL, from explicit config or the valkey-cache subchart (never coordination Valkey) */}}
{{- define "koshin.renovateRedisUrl" -}}
{{- if .Values.worker.renovateRedisUrl }}
{{- .Values.worker.renovateRedisUrl }}
{{- else if (index .Values "valkey-cache").enabled }}
{{- printf "redis://%s:%v" (include "koshin.subchartFullname" (list . "valkey-cache")) (index .Values "valkey-cache").service.port }}
{{- end }}
{{- end }}

{{/* Sentinel credentials (VALKEY_SENTINEL_USERNAME / VALKEY_SENTINEL_PASSWORD), if Sentinel needs them */}}
{{- define "koshin.sentinelPasswordEnv" -}}
{{- if include "koshin.valkeySentinelEnabled" . }}
{{- $sentinel := .Values.valkey.sentinel }}
# The official chart turns Sentinel's default user off: clients authenticate as `sentinel`
- name: VALKEY_SENTINEL_USERNAME
  value: sentinel
- name: VALKEY_SENTINEL_PASSWORD
  valueFrom:
    secretKeyRef:
      {{- if $sentinel.existingSecret }}
      name: {{ tpl $sentinel.existingSecret . }}
      key: {{ $sentinel.passwordKey }}
      {{- else }}
      name: {{ include "koshin.subchartFullname" (list . "valkey") }}-auth
      key: sentinel-password
      {{- end }}
{{- else if and (not .Values.valkey.enabled) .Values.externalValkey.sentinelPasswordSecret.name }}
{{- with .Values.externalValkey.sentinelUsername }}
- name: VALKEY_SENTINEL_USERNAME
  value: {{ . | quote }}
{{- end }}
- name: VALKEY_SENTINEL_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ .Values.externalValkey.sentinelPasswordSecret.name }}
      key: {{ required "externalValkey.sentinelPasswordSecret.key is required" .Values.externalValkey.sentinelPasswordSecret.key }}
{{- end }}
{{- end }}

{{/* Name of the proxy Secret, existing or created from inline values; empty if neither */}}
{{- define "koshin.proxySecretName" -}}
{{- if .Values.proxy.existingSecret }}
{{- .Values.proxy.existingSecret }}
{{- else if include "koshin.proxyInlineSecrets" . }}
{{- printf "%s-proxy" (include "koshin.fullname" .) }}
{{- end }}
{{- end }}

{{- define "koshin.proxyInlineSecrets" -}}
{{- with .Values.proxy.secrets }}
{{- if or .githubWebhookSecret .gitlabWebhookSecret .internalTriggerToken }}true{{ end }}
{{- end }}
{{- end }}

{{- define "koshin.workerSecretName" -}}
{{- if .Values.worker.existingSecret }}
{{- .Values.worker.existingSecret }}
{{- else if include "koshin.workerInlineSecrets" . }}
{{- printf "%s-worker" (include "koshin.fullname" .) }}
{{- end }}
{{- end }}

{{- define "koshin.workerInlineSecrets" -}}
{{- with .Values.worker.secrets }}
{{- if or .githubToken .gitlabToken }}true{{ end }}
{{- end }}
{{- end }}

{{/* Whether there's an INTERNAL_TRIGGER_TOKEN (an existing proxy Secret must hold one) */}}
{{- define "koshin.triggerToken" -}}
{{- if or .Values.proxy.existingSecret .Values.proxy.secrets.internalTriggerToken }}true{{ end }}
{{- end }}

{{- define "koshin.sweeperEnabled" -}}
{{- if and .Values.sweeper.enabled (include "koshin.triggerToken" .) }}true{{ end }}
{{- end }}

{{- define "koshin.githubAppSecretName" -}}
{{- if .Values.github.app.existingSecret }}
{{- .Values.github.app.existingSecret }}
{{- else if .Values.github.app.privateKey }}
{{- printf "%s-github-app" (include "koshin.fullname" .) }}
{{- end }}
{{- end }}

{{- define "koshin.githubAppKeyPath" -}}
/etc/koshin/github-app/private-key.pem
{{- end }}

{{/* GitHub App private key volume and mount, shared by the proxy and the worker */}}
{{- define "koshin.githubAppVolume" -}}
{{- with include "koshin.githubAppSecretName" . }}
- name: github-app
  secret:
    secretName: {{ . }}
    items:
      - key: {{ if $.Values.github.app.existingSecret }}{{ $.Values.github.app.privateKeyKey }}{{ else }}private-key.pem{{ end }}
        path: private-key.pem
{{- end }}
{{- end }}

{{- define "koshin.githubAppVolumeMount" -}}
{{- if include "koshin.githubAppSecretName" . }}
- name: github-app
  mountPath: /etc/koshin/github-app
  readOnly: true
{{- end }}
{{- end }}

{{/* Renovate's encrypted config: koshin's OpenPGP keypair, from renovateEncryption.existingSecret */}}
{{- define "koshin.encryptionEnabled" -}}
{{- if .Values.renovateEncryption.existingSecret }}true{{ end }}
{{- end }}

{{- define "koshin.encryptionKeyDir" -}}
/etc/renovate-encryption
{{- end }}

{{/* The keypair Secret, with only the keys the container needs: (dict "ctx" $ "private" true|false) */}}
{{- define "koshin.encryptionVolume" -}}
{{- with .ctx.Values.renovateEncryption -}}
- name: renovate-encryption
  secret:
    secretName: {{ .existingSecret }}
    items:
      {{- if $.private }}
      - key: {{ .privateKeyKey }}
        path: private.asc
      {{- with .privateKeyOldKey }}
      - key: {{ . }}
        path: private-old.asc
      {{- end }}
      {{- else }}
      - key: {{ .publicKeyKey }}
        path: public.asc
      {{- end }}
{{- end }}
{{- end }}

{{- define "koshin.encryptionVolumeMount" -}}
- name: renovate-encryption
  mountPath: {{ include "koshin.encryptionKeyDir" . }}
  readOnly: true
{{- end }}

{{/* Unix socket the worker hands Renovate runs over, in the `runner` emptyDir */}}
{{- define "koshin.runnerSocket" -}}
/run/koshin/runner.sock
{{- end }}

{{/* The worker Deployment: fixed replicas without autoscaling, else the single warm worker of minReplicas: 1 */}}
{{- define "koshin.workerDeploymentEnabled" -}}
{{- if or (not .Values.worker.autoscaling.enabled) (eq (int .Values.worker.autoscaling.minReplicas) 1) }}true{{ end }}
{{- end }}

{{/* Warm and burst workers together: more than the run slots would only wait for one */}}
{{- define "koshin.workerMaxReplicas" -}}
{{- .Values.worker.autoscaling.maxReplicas | default .Values.worker.rateLimits.maxConcurrentRunsGlobal }}
{{- end }}

{{/* What automountServiceAccountToken would mount, but short-lived; mount it at kube-api-access's usual path */}}
{{- define "koshin.kubeApiAccessVolume" -}}
- name: kube-api-access
  projected:
    sources:
      - serviceAccountToken:
          path: token
          expirationSeconds: {{ .Values.proxy.serviceAccount.tokenExpirationSeconds }}
      - configMap:
          name: kube-root-ca.crt
          items:
            - key: ca.crt
              path: ca.crt
      - downwardAPI:
          items:
            - path: namespace
              fieldRef:
                fieldPath: metadata.namespace
{{- end }}

{{- define "ryntar.masters" -}}
{{- $n := int .Values.master.replicas -}}
{{- $root := . -}}
{{- range $i, $e := until $n -}}{{ if $i }},{{ end }}{{ $root.Release.Name }}-master-{{ $i }}={{ $root.Release.Name }}-master-{{ $i }}.{{ $root.Release.Name }}-master.{{ $root.Release.Namespace }}.svc:9200{{- end -}}
{{- end -}}
{{- define "ryntar.clusterSecretName" -}}
{{- default (printf "%s-cluster" .Release.Name) .Values.clusterSecret.existingSecret -}}
{{- end -}}
{{- define "ryntar.storageUrl" -}}
{{- if .Values.gcsEmulator.enabled -}}
{{- default "gcs://ryntar/cluster" .Values.storage.url -}}
{{- else -}}
{{- required "set storage.url to gcs://<bucket>/<prefix>, or gcsEmulator.enabled=true to try the chart out (an installation made before 1.3 with the default values keeps its data in the emulator: set it to true)" .Values.storage.url -}}
{{- end -}}
{{- end -}}
{{- define "ryntar.env" -}}
- name: RYNTAR_CLUSTER_SECRET
  valueFrom: {secretKeyRef: {name: {{ include "ryntar.clusterSecretName" . }}, key: secret}}
{{- if not (or .Values.auth.existingSecret .Values.auth.disabled) }}
{{- fail "set auth.existingSecret to a Secret with the credentials of the clients, or auth.disabled=true to let everyone in" }}
{{- end }}
{{- if .Values.auth.existingSecret }}
- name: RYNTAR_AUTH_FILE
  value: /etc/ryntar/auth/credentials
{{- end }}
{{- if .Values.tls.existingSecret }}
{{- if gt (int .Values.coordinator.replicas) 0 }}
{{- fail "tls.existingSecret: dedicated coordinators register by pod address, which a certificate cannot name; set coordinator.replicas to 0" }}
{{- end }}
- name: RYNTAR_TLS_CERT
  value: /etc/ryntar/tls/tls.crt
- name: RYNTAR_TLS_KEY
  value: /etc/ryntar/tls/tls.key
- name: RYNTAR_TLS_CA
  value: /etc/ryntar/tls/ca.crt
{{- end }}
- name: POD_NAME
  valueFrom: {fieldRef: {fieldPath: metadata.name}}
- name: NODE_NAME
  valueFrom: {fieldRef: {fieldPath: spec.nodeName}}
- name: RYNTAR_NODE_ID
  value: "$(POD_NAME)"
# zone = Kubernetes node (analogous to host-level allocation awareness); real zones: extraEnv in values.yaml
- name: RYNTAR_ZONE
  value: "$(NODE_NAME)"
- name: RYNTAR_MASTERS
  value: {{ include "ryntar.masters" . | quote }}
- name: RYNTAR_STORE
  value: {{ printf "%s?endpoint=%s" (include "ryntar.storageUrl" .) (.Values.storage.endpoint | default (ternary (printf "http://%s-gcs:4443" .Release.Name) "" .Values.gcsEmulator.enabled)) | quote }}
- name: RYNTAR_CLUSTER_NAME
  value: {{ .Values.clusterName | quote }}
- name: RYNTAR_DESTRUCTIVE_REQUIRES_NAME
  value: {{ .Values.destructiveRequiresName | quote }}
- name: RYNTAR_LOG_LEVEL
  value: {{ .Values.logLevel | quote }}
- name: RYNTAR_LOG_FORMAT
  value: {{ .Values.logFormat | quote }}
- name: RYNTAR_HTTP_MAX_INFLIGHT
  value: {{ .Values.http.maxInflight | int64 | quote }}
- name: RYNTAR_HTTP_QUEUE
  value: {{ .Values.http.queue | int64 | quote }}
- name: RYNTAR_HTTP_MAX_BODY
  value: {{ .Values.http.maxBody | quote }}
- name: RYNTAR_SLOWLOG_MS
  value: {{ .Values.slowlogMs | int64 | quote }}
{{- if .Values.otel.endpoint }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ .Values.otel.endpoint | quote }}
- name: OTEL_TRACES_SAMPLER_ARG
  value: {{ .Values.otel.sampleRatio | quote }}
{{- end }}
{{- if .Values.storage.tokenSecret }}
- name: GCS_TOKEN_FILE
  value: /etc/ryntar/gcs/token
{{- end }}
{{- end -}}
{{/* The variables of the chart, then those of extraEnv: a name of extraEnv takes the place of the chart's. */}}
{{- define "ryntar.allEnv" -}}
{{- $extra := .Values.extraEnv | default list -}}
{{- $names := list -}}
{{- range $extra }}{{ $names = append $names .name }}{{ end -}}
{{- $all := list -}}
{{- range fromYamlArray (include "ryntar.env" .) }}{{ if not (has .name $names) }}{{ $all = append $all . }}{{ end }}{{ end -}}
{{- toYaml (concat $all $extra) -}}
{{- end -}}
{{/* Where the pods of a role run and what their images are pulled with: (list $ .Values.<role>) */}}
{{- define "ryntar.placement" -}}
{{- $root := index . 0 -}}
{{- $role := index . 1 -}}
{{- with $root.Values.imagePullSecrets }}
imagePullSecrets: {{ toYaml . | nindent 2 }}
{{- end }}
{{- with $role.nodeSelector }}
nodeSelector: {{ toYaml . | nindent 2 }}
{{- end }}
{{- with $role.tolerations }}
tolerations: {{ toYaml . | nindent 2 }}
{{- end }}
{{- with $role.priorityClassName }}
priorityClassName: {{ . }}
{{- end }}
{{- end -}}
{{/* The claim of a volume: the values under `persistence` */}}
{{- define "ryntar.claim" -}}
accessModes: [ReadWriteOnce]
resources: {requests: {storage: {{ .size }}}}
{{- with .storageClassName }}
storageClassName: {{ . | quote }}
{{- end }}
{{- end -}}
{{- define "ryntar.probeScheme" -}}
{{- if .Values.tls.existingSecret }}, scheme: HTTPS{{ end -}}
{{- end -}}
{{- define "ryntar.scrapeScheme" -}}
{{- if .Values.tls.existingSecret }}https{{ else }}http{{ end -}}
{{- end -}}
{{/* A server whose data directory is still held by the one before it waits up to 300 s for it, before it listens */}}
{{- define "ryntar.startupProbe" -}}
startupProbe:
  httpGet: {path: /_health/live, port: http{{ include "ryntar.probeScheme" . }}}
  periodSeconds: 2
  failureThreshold: 180
{{- end -}}
{{- define "ryntar.probes" -}}
{{ include "ryntar.startupProbe" . }}
livenessProbe:
  httpGet: {path: /_health/live, port: http{{ include "ryntar.probeScheme" . }}}
  periodSeconds: 10
  timeoutSeconds: 3
  failureThreshold: 3
readinessProbe:
  # not ready until it has downloaded and started its shard copies (and while being drained from the cluster)
  httpGet: {path: /_health/ready, port: http{{ include "ryntar.probeScheme" . }}}
  periodSeconds: 2
  failureThreshold: 2
{{- end -}}

{{- define "ryntar.authVolumeMount" -}}
{{- if .Values.auth.existingSecret }}
- {name: auth, mountPath: /etc/ryntar/auth, readOnly: true}
{{- end }}
{{- if .Values.tls.existingSecret }}
- {name: tls, mountPath: /etc/ryntar/tls, readOnly: true}
{{- end }}
{{- if .Values.storage.tokenSecret }}
- {name: gcs-token, mountPath: /etc/ryntar/gcs, readOnly: true}
{{- end }}
{{- with .Values.extraVolumeMounts }}
{{ toYaml . }}
{{- end }}
{{- end -}}
{{- define "ryntar.authVolume" -}}
{{- if .Values.auth.existingSecret }}
- name: auth
  secret: {secretName: {{ .Values.auth.existingSecret }}, defaultMode: 0440}
{{- end }}
{{- if .Values.tls.existingSecret }}
- name: tls
  secret: {secretName: {{ .Values.tls.existingSecret }}, defaultMode: 0440}
{{- end }}
{{- if .Values.storage.tokenSecret }}
- name: gcs-token
  secret: {secretName: {{ .Values.storage.tokenSecret }}, defaultMode: 0440}
{{- end }}
{{- with .Values.extraVolumes }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/* The selectors do not name the release, and those of a StatefulSet cannot change: a second release in a namespace
would share the pods of the first. */}}
{{- define "ryntar.alone" -}}
{{- range (lookup "apps/v1" "StatefulSet" .Release.Namespace "").items }}
{{- $app := dig "selector" "matchLabels" "app" "" .spec }}
{{- if and (eq $app "ryntar") (not (has .metadata.name (list (printf "%s-master" $.Release.Name) (printf "%s-data" $.Release.Name)))) }}
{{- fail (printf "namespace %s has a ryntar release already (%s): install one release per namespace" $.Release.Namespace .metadata.name) }}
{{- end }}
{{- end }}
{{- end -}}

{{/* The service account of the pods, for Workload Identity. The server itself never calls the API of Kubernetes. */}}
{{- define "ryntar.serviceAccount" -}}
automountServiceAccountToken: false
{{- /* (none with the values of an earlier chart) */}}
{{- $sa := .Values.serviceAccount | default dict }}
{{- with $sa.name | default (ternary .Release.Name "" ($sa.create | default false)) }}
serviceAccountName: {{ . }}
{{- end }}
{{- end }}

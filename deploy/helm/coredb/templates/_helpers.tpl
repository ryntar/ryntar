{{- define "coredb.masters" -}}
{{- $n := int .Values.master.replicas -}}
{{- $root := . -}}
{{- range $i, $e := until $n -}}{{ if $i }},{{ end }}{{ $root.Release.Name }}-master-{{ $i }}={{ $root.Release.Name }}-master-{{ $i }}.{{ $root.Release.Name }}-master.{{ $root.Release.Namespace }}.svc:9200{{- end -}}
{{- end -}}
{{- define "coredb.clusterSecretName" -}}
{{- default (printf "%s-cluster" .Release.Name) .Values.clusterSecret.existingSecret -}}
{{- end -}}
{{- define "coredb.env" -}}
- name: COREDB_CLUSTER_SECRET
  valueFrom: {secretKeyRef: {name: {{ include "coredb.clusterSecretName" . }}, key: secret}}
{{- if .Values.auth.existingSecret }}
- name: COREDB_AUTH_FILE
  value: /etc/coredb/auth/credentials
{{- end }}
- name: POD_NAME
  valueFrom: {fieldRef: {fieldPath: metadata.name}}
- name: NODE_NAME
  valueFrom: {fieldRef: {fieldPath: spec.nodeName}}
- name: COREDB_NODE_ID
  value: "$(POD_NAME)"
# zone = Kubernetes node (analogous to host-level allocation awareness); set COREDB_ZONE for real zones
- name: COREDB_ZONE
  value: "$(NODE_NAME)"
- name: COREDB_MASTERS
  value: {{ include "coredb.masters" . | quote }}
- name: COREDB_STORE
  value: {{ printf "%s?endpoint=%s" .Values.storage.url .Values.storage.endpoint | quote }}
- name: COREDB_CLUSTER_NAME
  value: {{ .Values.clusterName | quote }}
- name: COREDB_DESTRUCTIVE_REQUIRES_NAME
  value: {{ .Values.destructiveRequiresName | quote }}
- name: COREDB_LOG_LEVEL
  value: {{ .Values.logLevel | quote }}
- name: COREDB_LOG_FORMAT
  value: {{ .Values.logFormat | quote }}
- name: COREDB_HTTP_MAX_INFLIGHT
  value: {{ .Values.http.maxInflight | quote }}
- name: COREDB_HTTP_QUEUE
  value: {{ .Values.http.queue | quote }}
- name: COREDB_HTTP_MAX_BODY
  value: {{ .Values.http.maxBody | quote }}
- name: COREDB_SLOWLOG_MS
  value: {{ .Values.slowlogMs | quote }}
{{- if .Values.otel.endpoint }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ .Values.otel.endpoint | quote }}
- name: OTEL_TRACES_SAMPLER_ARG
  value: {{ .Values.otel.sampleRatio | quote }}
{{- end }}
{{- if .Values.storage.tokenSecret }}
- name: GCS_TOKEN
  valueFrom: {secretKeyRef: {name: {{ .Values.storage.tokenSecret }}, key: token}}
{{- end }}
{{- end -}}
{{- define "coredb.probes" -}}
startupProbe:
  httpGet: {path: /_health/live, port: http}
  periodSeconds: 2
  failureThreshold: 60
livenessProbe:
  httpGet: {path: /_health/live, port: http}
  periodSeconds: 10
  timeoutSeconds: 3
  failureThreshold: 3
readinessProbe:
  # not ready until it has downloaded and started its shard copies (and while being drained from the cluster)
  httpGet: {path: /_health/ready, port: http}
  periodSeconds: 2
  failureThreshold: 2
{{- end -}}

{{- define "coredb.authVolumeMount" -}}
{{- if .Values.auth.existingSecret }}
- {name: auth, mountPath: /etc/coredb/auth, readOnly: true}
{{- end }}
{{- end -}}
{{- define "coredb.authVolume" -}}
{{- if .Values.auth.existingSecret }}
- name: auth
  secret: {secretName: {{ .Values.auth.existingSecret }}, defaultMode: 0440}
{{- end }}
{{- end -}}

{{- define "obsd.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 40 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 40 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Takes (dict "root" $ "component" name). */}}
{{- define "obsd.selector" -}}
app.kubernetes.io/name: {{ .root.Chart.Name }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "obsd.labels" -}}
{{ include "obsd.selector" . }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version }}
{{- end -}}

{{- define "obsd.scheme" -}}
{{- if .Values.tls.existingSecret }}https{{ else }}http{{ end -}}
{{- end -}}

{{- define "obsd.walBackend" -}}
{{- .Values.ingester.walBackend | default (ternary "redis" "local" (gt (int .Values.ingester.replicas) 1)) -}}
{{- end -}}

{{/* DNS suffix of the ingester pods: <pod>.<this>. */}}
{{- define "obsd.ingesterDomain" -}}
{{- printf "%s-ingester-headless.%s.svc" (include "obsd.fullname" .) .Release.Namespace -}}
{{- end -}}

{{- define "obsd.ingesterURLs" -}}
{{- $urls := list -}}
{{- range $i := until (int .Values.ingester.replicas) -}}
{{- $urls = append $urls (printf "%s://%s-ingester-%d.%s:9091" (include "obsd.scheme" $) (include "obsd.fullname" $) $i (include "obsd.ingesterDomain" $)) -}}
{{- end -}}
{{- join "," $urls -}}
{{- end -}}

{{/* Settings that would lose data or never start are refused here. */}}
{{- define "obsd.validate" -}}
{{- if eq .Values.mode "split" -}}
{{- $_ := required "split mode needs postgres.existingSecret" .Values.postgres.existingSecret -}}
{{- $_ := required "split mode needs s3.bucket" .Values.s3.bucket -}}
{{- if and (gt (int .Values.ingester.replicas) 1) (not .Values.valkey.address) -}}
{{- fail "more than one ingester needs valkey.address" -}}
{{- end -}}
{{- if and (eq (include "obsd.walBackend" .) "redis") (not .Values.valkey.address) -}}
{{- fail "ingester.walBackend redis needs valkey.address" -}}
{{- end -}}
{{- end -}}
{{- if .Values.s3.bucket -}}
{{- $_ := required "s3.bucket needs s3.endpoint" .Values.s3.endpoint -}}
{{- $_ := required "s3.bucket needs s3.existingSecret" .Values.s3.existingSecret -}}
{{- end -}}
{{- end -}}

{{/* The config file: the user's keys, then the ones the chart owns. */}}
{{- define "obsd.config" -}}
{{- $own := dict
  "server" (dict "http_listen" ":9090" "otlp_grpc_listen" ":4317" "otlp_http_listen" ":4318")
  "storage" (dict "extension_dir" "/opt/duckdb_extensions")
  "query" (dict "duckdb" (dict "temp_directory" "/data/spill")) -}}
{{- if eq .Values.mode "split" -}}
{{- $_ := set $own.storage "catalog" (dict "type" "postgres") -}}
{{- else -}}
{{- $_ := set $own.storage "catalog" (dict "type" "duckdb" "dsn" "/data/catalog.ducklake") -}}
{{- end -}}
{{- with .Values.s3 -}}
{{- if .bucket -}}
{{- $_ := set $own "s3" (dict "endpoint" .endpoint "region" .region "bucket" .bucket "prefix" .prefix "use_ssl" .useSSL "url_style" .urlStyle "create_bucket" .createBucket) -}}
{{- else -}}
{{- $_ := set $own.storage "local_data_path" "/data/parquet" -}}
{{- end -}}
{{- end -}}
{{- toYaml (mustMergeOverwrite (deepCopy .Values.config) $own) -}}
{{- end -}}

{{/*
The pod template of every component. Takes a dict: root, component, roles,
values (the component's block) and env (extra variables, as a list).
*/}}
{{- define "obsd.pod" -}}
{{- $v := .root.Values -}}
{{- $scheme := include "obsd.scheme" .root | upper -}}
metadata:
  labels:
    {{- include "obsd.labels" . | nindent 4 }}
    {{- with $v.podLabels }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
  annotations:
    checksum/config: {{ include "obsd.config" .root | sha256sum }}
    prometheus.io/scrape: "true"
    prometheus.io/port: "9091"
    prometheus.io/scheme: {{ $scheme | lower }}
    {{- with $v.podAnnotations }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
spec:
  {{- with $v.serviceAccount.name }}
  serviceAccountName: {{ . }}
  {{- end }}
  automountServiceAccountToken: {{ $v.serviceAccount.automountToken }}
  {{- with $v.imagePullSecrets }}
  imagePullSecrets:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  # Up to 30 s for open requests and 60 s for the last flush.
  terminationGracePeriodSeconds: 120
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    fsGroup: 10001
    fsGroupChangePolicy: OnRootMismatch
    seccompProfile: {type: RuntimeDefault}
  containers:
    - name: obsd
      image: "{{ $v.image.repository }}:{{ $v.image.tag | default .root.Chart.AppVersion }}"
      imagePullPolicy: {{ $v.image.pullPolicy }}
      args: [-config, /etc/obsd/chart/obsd.yaml, -roles, {{ join "," .roles | quote }}]
      env:
        - {name: OBSD_ADMIN_LISTEN, value: ":9091"}
        {{- with .env }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
        {{- if $v.s3.bucket }}
        - name: OBS_S3_ACCESS_KEY
          valueFrom: {secretKeyRef: {name: {{ $v.s3.existingSecret }}, key: access-key}}
        - name: OBS_S3_SECRET_KEY
          valueFrom: {secretKeyRef: {name: {{ $v.s3.existingSecret }}, key: secret-key}}
        {{- end }}
        {{- if eq $v.mode "split" }}
        - name: OBS_CATALOG_DSN
          valueFrom: {secretKeyRef: {name: {{ $v.postgres.existingSecret }}, key: dsn}}
        {{- with $v.valkey.address }}
        - {name: OBSD_REDIS_ADDR, value: {{ . | quote }}}
        {{- end }}
        {{- if $v.valkey.existingSecret }}
        - {name: OBSD_REDIS_PASSWORD_FILE, value: /etc/obsd/valkey/password}
        {{- with $v.valkey.username }}
        - {name: OBSD_REDIS_USERNAME, value: {{ . | quote }}}
        {{- end }}
        {{- end }}
        {{- if $v.valkey.tls }}
        - {name: OBSD_REDIS_TLS, value: "on"}
        {{- if $v.valkey.privateCA }}
        {{- $_ := required "valkey.privateCA needs valkey.existingSecret with the key ca.crt" $v.valkey.existingSecret }}
        - {name: OBSD_REDIS_TLS_CA_FILE, value: /etc/obsd/valkey/ca.crt}
        {{- end }}
        {{- end }}
        {{- end }}
        {{- if $v.tls.existingSecret }}
        - {name: OBSD_TLS_CERT_FILE, value: /etc/obsd/tls/tls.crt}
        - {name: OBSD_TLS_KEY_FILE, value: /etc/obsd/tls/tls.key}
        {{- if $v.tls.privateCA }}
        - {name: OBSD_TLS_CA_FILE, value: /etc/obsd/tls/ca.crt}
        {{- end }}
        {{- end }}
        {{- if $v.tokens.existingSecret }}
        - {name: OBSD_READ_TOKEN_FILE, value: /etc/obsd/tokens/read}
        - {name: OBSD_WRITE_TOKEN_FILE, value: /etc/obsd/tokens/write}
        - {name: OBSD_ADMIN_TOKEN_FILE, value: /etc/obsd/tokens/admin}
        {{- end }}
        {{- with $v.extraEnv }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      ports:
        - {name: http, containerPort: 9090}
        - {name: admin, containerPort: 9091}
        {{- if has "ingest" .roles }}
        - {name: otlp-grpc, containerPort: 4317}
        - {name: otlp-http, containerPort: 4318}
        {{- end }}
      # obsd listens only after it has replayed its write-ahead log, which can
      # take minutes after a crash under load.
      startupProbe:
        httpGet: {path: /-/healthy, port: admin, scheme: {{ $scheme }}}
        periodSeconds: 5
        failureThreshold: 180
      livenessProbe:
        httpGet: {path: /-/healthy, port: admin, scheme: {{ $scheme }}}
        periodSeconds: 10
        timeoutSeconds: 5
        failureThreshold: 6
      readinessProbe:
        httpGet: {path: /ready, port: admin, scheme: {{ $scheme }}}
        periodSeconds: 5
        timeoutSeconds: 3
      # Services drop a stopping pod with a delay; keep answering until then.
      lifecycle:
        preStop: {exec: {command: [sleep, "5"]}}
      resources:
        {{- toYaml .values.resources | nindent 8 }}
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities: {drop: [ALL]}
      volumeMounts:
        - {name: data, mountPath: /data}
        - {name: tmp, mountPath: /tmp}
        - {name: config, mountPath: /etc/obsd/chart, readOnly: true}
        {{- if $v.tls.existingSecret }}
        - {name: tls, mountPath: /etc/obsd/tls, readOnly: true}
        {{- end }}
        {{- if $v.tokens.existingSecret }}
        - {name: tokens, mountPath: /etc/obsd/tokens, readOnly: true}
        {{- end }}
        {{- if and (eq $v.mode "split") $v.valkey.existingSecret }}
        - {name: valkey, mountPath: /etc/obsd/valkey, readOnly: true}
        {{- end }}
        {{- with $v.extraVolumeMounts }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
  volumes:
    {{- if eq .component "querier" }}
    - name: data
      emptyDir: {sizeLimit: {{ .values.spillSize }}}
    {{- end }}
    - name: tmp
      emptyDir: {}
    - name: config
      configMap: {name: {{ include "obsd.fullname" .root }}}
    {{- if $v.tls.existingSecret }}
    - name: tls
      secret: {secretName: {{ $v.tls.existingSecret }}, defaultMode: 0440}
    {{- end }}
    {{- if $v.tokens.existingSecret }}
    - name: tokens
      secret: {secretName: {{ $v.tokens.existingSecret }}, defaultMode: 0440}
    {{- end }}
    {{- if and (eq $v.mode "split") $v.valkey.existingSecret }}
    - name: valkey
      secret: {secretName: {{ $v.valkey.existingSecret }}, defaultMode: 0440}
    {{- end }}
    {{- with $v.extraVolumes }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
  {{- with .values.nodeSelector }}
  nodeSelector:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .values.tolerations }}
  tolerations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- if .values.affinity }}
  affinity:
    {{- toYaml .values.affinity | nindent 4 }}
  {{- else }}
  # Prefer one replica per node.
  affinity:
    podAntiAffinity:
      preferredDuringSchedulingIgnoredDuringExecution:
        - weight: 100
          podAffinityTerm:
            topologyKey: kubernetes.io/hostname
            labelSelector:
              matchLabels:
                {{- include "obsd.selector" . | nindent 16 }}
  {{- end }}
{{- end -}}

{{/* A StatefulSet with a data volume, and its headless Service. Takes the dict of obsd.pod plus name and replicas. */}}
{{- define "obsd.stateful" -}}
apiVersion: v1
kind: Service
metadata:
  name: {{ .name }}-headless
  labels:
    {{- include "obsd.labels" . | nindent 4 }}
spec:
  clusterIP: None
  # Nodes find each other before they are ready.
  publishNotReadyAddresses: true
  selector:
    {{- include "obsd.selector" . | nindent 4 }}
  ports:
    - {name: admin, port: 9091, targetPort: admin}
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: {{ .name }}
  labels:
    {{- include "obsd.labels" . | nindent 4 }}
spec:
  serviceName: {{ .name }}-headless
  replicas: {{ .replicas }}
  podManagementPolicy: Parallel
  selector:
    matchLabels:
      {{- include "obsd.selector" . | nindent 6 }}
  template:
    {{- include "obsd.pod" . | nindent 4 }}
  volumeClaimTemplates:
    - apiVersion: v1
      kind: PersistentVolumeClaim
      metadata:
        name: data
      spec:
        accessModes: [ReadWriteOnce]
        {{- with .values.persistence.storageClass }}
        storageClassName: {{ . | quote }}
        {{- end }}
        resources:
          requests: {storage: {{ .values.persistence.size }}}
{{- end -}}

{{/* A Service for clients. Takes the dict of obsd.pod plus name. */}}
{{- define "obsd.service" -}}
apiVersion: v1
kind: Service
metadata:
  name: {{ .name }}
  labels:
    {{- include "obsd.labels" . | nindent 4 }}
  {{- with .root.Values.service.annotations }}
  annotations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
spec:
  type: {{ .root.Values.service.type }}
  selector:
    {{- include "obsd.selector" . | nindent 4 }}
  ports:
    - {name: http, port: 9090, targetPort: http}
    {{- if has "ingest" .roles }}
    - {name: otlp-grpc, port: 4317, targetPort: otlp-grpc}
    - {name: otlp-http, port: 4318, targetPort: otlp-http}
    {{- end }}
{{- end -}}

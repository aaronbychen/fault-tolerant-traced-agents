{{- define "ft2.labels" -}}
app.kubernetes.io/part-of: ft2
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end }}

{{- define "ft2.image" -}}
image: {{ .Values.image.repository }}:{{ .Values.image.tag }}
imagePullPolicy: {{ .Values.image.pullPolicy }}
{{- end }}

{{/*
Env shared by the agent and the workers: model mode, OTel export, pod identity on every span, Kafka.
Call with (dict "root" $ "service" "ft2-agent").
*/}}
{{- define "ft2.commonEnv" -}}
{{- $v := .root.Values -}}
- name: STUB_MODEL
  value: {{ ternary "1" "0" $v.stubModel | quote }}
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: POD_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: OTEL_SERVICE_NAME
  value: {{ .service }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ $v.otel.endpoint }}
- name: OTEL_EXPORTER_OTLP_PROTOCOL
  value: grpc
# $(VAR) only expands variables defined above this one.
- name: OTEL_RESOURCE_ATTRIBUTES
  value: deployment.environment.name={{ $v.otel.environment }},k8s.pod.name=$(POD_NAME),k8s.namespace.name=$(POD_NAMESPACE)
- name: OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT
  value: {{ $v.otel.captureMessageContent | quote }}
- name: LLM_API_KEY
  valueFrom:
    secretKeyRef:
      name: {{ $v.llmSecretName }}
      key: api-key
      optional: true
{{- /* default: a release installed before llm existed, upgraded with --reuse-values, has no llm values */}}
{{- $llm := default (dict) $v.llm }}
- name: LLM_MODEL
  value: {{ $llm.model | default "" | quote }}
- name: LLM_BASE_URL
  value: {{ $llm.baseUrl | default "" | quote }}
- name: LLM_PROVIDER
  value: {{ $llm.provider | default "" | quote }}
- name: LLM_REASONING_EFFORT
  value: {{ $llm.reasoningEffort | default "" | quote }}
- name: KAFKA_BOOTSTRAP_SERVERS
  value: {{ $v.kafka.bootstrapServers }}
- name: KAFKA_TOPIC
  value: {{ $v.kafka.topic }}
- name: KAFKA_GROUP_ID
  value: {{ $v.kafka.groupId }}
{{- end }}

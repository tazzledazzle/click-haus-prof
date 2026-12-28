{{- define "gbj.env" -}}
- {name: KAFKA_BROKERS, value: {{ .Values.kafka.brokers | quote }}}
- {name: CLICKHOUSE_ADDR, value: {{ .Values.clickhouse.addr | quote }}}
- name: CLICKHOUSE_PASSWORD
  valueFrom: {secretKeyRef: {name: {{ .Values.clickhouse.credentialsSecret }}, key: password}}
{{- end -}}
{{- define "gbj.securityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
runAsNonRoot: true
capabilities: {drop: [ALL]}
{{- end -}}

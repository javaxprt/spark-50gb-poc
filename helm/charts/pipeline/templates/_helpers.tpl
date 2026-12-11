{{- define "pipeline.labels" -}}
app.kubernetes.io/part-of: nightly-pipeline
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end }}

{{/* Input folder for one run date, without the bucket. */}}
{{- define "pipeline.inputFolder" -}}
{{ .Values.s3.inputPrefix }}/dt={{ required "dataGenerator.runDate is required" .Values.dataGenerator.runDate }}
{{- end }}

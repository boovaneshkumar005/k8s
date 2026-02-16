{{/*
Expand the name of the chart.
*/}}
{{- define "food-delivery.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "food-delivery.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "food-delivery.labels" -}}
helm.sh/chart: {{ include "food-delivery.chart" . }}
app.kubernetes.io/part-of: food-delivery-platform
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Image tag - use global override or per-service
*/}}
{{- define "food-delivery.imageTag" -}}
{{- default .Values.imageVersioning.tag .Values.tag | default "latest" }}
{{- end }}

{{/*
Expand the name of the chart.
*/}}
{{- define "pulse-stream.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "pulse-stream.fullname" -}}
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

{{/*
Common labels
*/}}
{{- define "pulse-stream.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: {{ include "pulse-stream.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Headless service DNS name used by libcluster Kubernetes.DNS strategy
*/}}
{{- define "pulse-stream.headlessDns" -}}
{{- printf "%s-headless.%s.svc.cluster.local" (include "pulse-stream.fullname" .) .Release.Namespace }}
{{- end }}

{{/*
Resolved S3 / SeaweedFS endpoint URL
*/}}
{{- define "pulse-stream.s3Endpoint" -}}
{{- if .Values.storage.endpoint }}
{{- .Values.storage.endpoint }}
{{- else }}
{{- printf "http://%s-seaweedfs:%v" (include "pulse-stream.fullname" .) .Values.seaweedfs.s3Port }}
{{- end }}
{{- end }}

{{- define "lampos.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "lampos.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "lampos.labels" -}}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version | replace "+" "_" }}
app.kubernetes.io/name: {{ include "lampos.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "lampos.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "lampos.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "lampos.componentSelector" -}}
app.kubernetes.io/instance: {{ .root.Release.Name | quote }}
app.kubernetes.io/component: {{ .name | quote }}
{{- end -}}

{{- define "lampos.validateSpread" -}}
{{- if not (kindIs "slice" .topologyKeys) -}}
  {{- fail "scheduling.topologySpread.topologyKeys must be a list" -}}
{{- end -}}
{{- if .topologyKeys -}}
  {{- if ne (len .topologyKeys) (len (uniq .topologyKeys)) -}}
    {{- fail "scheduling.topologySpread.topologyKeys must be distinct" -}}
  {{- end -}}
  {{- range .topologyKeys -}}
    {{- if or (not (kindIs "string" .)) (not (trim .)) -}}
      {{- fail "scheduling.topologySpread.topologyKeys must contain nonempty node labels" -}}
    {{- end -}}
  {{- end -}}
  {{- if or (not (regexMatch "^[1-9][0-9]*$" (toString .maxSkew))) (not (has .whenUnsatisfiable (list "ScheduleAnyway" "DoNotSchedule"))) -}}
    {{- fail "scheduling.topologySpread needs a positive maxSkew and ScheduleAnyway or DoNotSchedule" -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{- define "lampos.validateHPA" -}}
{{- $path := printf "services.%s.hpa" .name -}}
{{- $hpa := .service.hpa -}}
{{- range $key := list "minReplicas" "maxReplicas" "targetCPUUtilizationPercentage" -}}
  {{- if and (hasKey $hpa $key) (not (regexMatch "^[1-9][0-9]*$" (toString (get $hpa $key)))) -}}
    {{- fail (printf "%s.%s must be a positive integer" $path $key) -}}
  {{- end -}}
{{- end -}}
{{- if gt (int (default 2 $hpa.minReplicas)) (int (default 10 $hpa.maxReplicas)) -}}
  {{- fail (printf "%s.minReplicas exceeds maxReplicas" $path) -}}
{{- end -}}
{{- /* Kubernetes defaults an omitted CPU request to the container limit. */ -}}
{{- $resources := default dict .service.resources -}}
{{- $requests := default dict $resources.requests -}}
{{- $cpu := get (default dict $resources.limits) "cpu" -}}
{{- if hasKey $requests "cpu" -}}
  {{- $cpu = get $requests "cpu" -}}
{{- end -}}
{{- if not (regexMatch "^[0-9.]*[1-9]" (toString $cpu)) -}}
  {{- fail (printf "%s needs a positive CPU request or a CPU limit that supplies it" $path) -}}
{{- end -}}
{{- if and $hpa.behavior (not (kindIs "map" $hpa.behavior)) -}}
  {{- fail (printf "%s.behavior must be an autoscaling/v2 behavior object" $path) -}}
{{- end -}}
{{- end -}}

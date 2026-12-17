{{- define "kindling.labels" -}}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: kindling
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Labels of a chart-rendered object: kindling.component "kindling-operator" . */}}
{{- define "kindling.objectLabels" -}}
app.kubernetes.io/name: {{ .name }}
{{ include "kindling.labels" .ctx }}
{{- end }}

{{- define "kindling.pullSecrets" -}}
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
{{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}

{{- define "kindling.operatorImage" -}}
{{- default (printf "ghcr.io/kindlingai/kindling-operator:%s" .Chart.AppVersion) .Values.operator.image -}}
{{- end }}

{{/* The KindlingCluster spec: every value under `cluster` except `create`. */}}
{{- define "kindling.clusterSpec" -}}
{{- $spec := omit .Values.cluster "create" -}}
{{- if and (hasKey $spec "maintenance") (kindIs "invalid" $spec.maintenance) -}}
{{- $spec = omit $spec "maintenance" -}}
{{- end -}}
{{- if and (hasKey $spec "rollout") (kindIs "invalid" $spec.rollout) -}}
{{- $spec = omit $spec "rollout" -}}
{{- end -}}
{{- with $spec.modelStore.seed }}
{{- if .nfs }}
{{- $store := deepCopy $spec.modelStore }}
{{- $_ := unset $store.seed "nfs" }}
{{- $_ := set $store.seed "volumeName" (printf "%s-kindling-seed" $.Release.Namespace) }}
{{- $_ := set $spec "modelStore" $store }}
{{- end }}
{{- end }}
{{- if and .Values.imagePullSecrets (not (hasKey $spec "imagePullSecrets")) -}}
{{- $_ := set $spec "imagePullSecrets" .Values.imagePullSecrets -}}
{{- end -}}
{{- toYaml $spec -}}
{{- end }}

{{/* NetworkPolicy peer: a pod of this namespace by app.kubernetes.io/name. */}}
{{- define "kindling.peer" -}}
- podSelector:
    matchLabels:
      app.kubernetes.io/name: {{ . }}
{{- end }}

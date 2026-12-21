{{/*
Chart name, truncated to the 63-character DNS label limit.
*/}}
{{- define "slicestream.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Fully qualified app name. StatefulSet pod names append "-<ordinal>" and the
controller-revision-hash label appends a hash, so keep it to 52 characters.
*/}}
{{- define "slicestream.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 52 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Headless service governing the StatefulSet (stable pod DNS names).
*/}}
{{- define "slicestream.headlessName" -}}
{{- printf "%s-headless" (include "slicestream.fullname" .) }}
{{- end }}

{{/*
Chart label value.
*/}}
{{- define "slicestream.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels.
*/}}
{{- define "slicestream.labels" -}}
helm.sh/chart: {{ include "slicestream.chart" . }}
{{ include "slicestream.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- with .Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{/*
Selector labels.
*/}}
{{- define "slicestream.selectorLabels" -}}
app.kubernetes.io/name: {{ include "slicestream.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Service account name.
*/}}
{{- define "slicestream.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "slicestream.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Container image reference; a digest wins over the tag.
*/}}
{{- define "slicestream.image" -}}
{{- if .Values.image.digest }}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest }}
{{- else }}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag | toString) }}
{{- end }}
{{- end }}

{{/*
"true" when the DIMSE SCP is enabled ([dimse] enabled defaults to true).
*/}}
{{- define "slicestream.dimseEnabled" -}}
{{- $dimse := .Values.config.dimse | default dict }}
{{- if hasKey $dimse "enabled" }}
{{- if $dimse.enabled }}true{{ end }}
{{- else }}true{{ end }}
{{- end }}

{{/*
Upper bound on the number of pods (sizes the pod DNS names in allowed_hosts).
*/}}
{{- define "slicestream.maxPods" -}}
{{- $n := int .Values.replicaCount }}
{{- if .Values.autoscaling.enabled }}
{{- $n = max $n (int .Values.autoscaling.maxReplicas) }}
{{- end }}
{{- max $n 1 }}
{{- end }}

{{/*
Writable storage root path inside the container. StatefulSet mounts the
persistent volume at persistence.mountPath; stateless Deployment uses an
ephemeral emptyDir at /data for local disk cache and upload spooling.
*/}}
{{- define "slicestream.dataMountPath" -}}
{{- if eq .Values.workload.kind "deployment" -}}
/data
{{- else -}}
{{ .Values.persistence.mountPath }}
{{- end -}}
{{- end }}

{{/*
Fail early on settings that break the storage locking / multi-writer contract.
Multi-replica and HPA scaling are permitted when workload.kind == "deployment"
with PostgreSQL ([storage.index] backend == "postgres") and a non-filesystem
blob backend (s3 / gcs / azure), or when scaling.allowIndependentReplicas is
explicitly enabled for sharded StatefulSet archives.
*/}}
{{- define "slicestream.validate" -}}
{{- $workloadKind := .Values.workload.kind | default "statefulset" }}
{{- if not (or (eq $workloadKind "statefulset") (eq $workloadKind "deployment")) }}
{{- fail (printf "slicestream: workload.kind must be \"statefulset\" or \"deployment\" (got %q)" $workloadKind) }}
{{- end }}
{{- $storage := .Values.config.storage | default dict }}
{{- $blobBackend := get $storage "backend" | default "filesystem" }}
{{- $index := get $storage "index" | default dict }}
{{- $indexBackend := get $index "backend" | default "sqlite" }}
{{- $multiWriterReady := and (eq $workloadKind "deployment") (eq $indexBackend "postgres") (ne $blobBackend "filesystem") }}
{{- if not $multiWriterReady }}
{{- if not .Values.scaling.allowIndependentReplicas }}
{{- if gt (int .Values.replicaCount) 1 }}
{{- fail "slicestream: replicaCount > 1 requires workload.kind=\"deployment\" with config.storage.index.backend=\"postgres\" and a non-filesystem config.storage.backend (or scaling.allowIndependentReplicas=true for independent StatefulSet shards)." }}
{{- end }}
{{- if .Values.autoscaling.enabled }}
{{- fail "slicestream: autoscaling.enabled requires workload.kind=\"deployment\" with config.storage.index.backend=\"postgres\" and a non-filesystem config.storage.backend (or scaling.allowIndependentReplicas=true for independent StatefulSet shards)." }}
{{- end }}
{{- else if and (eq $workloadKind "deployment") (or (gt (int .Values.replicaCount) 1) .Values.autoscaling.enabled) }}
{{- fail "slicestream: multi-replica or autoscaled Deployment requires config.storage.index.backend=\"postgres\" and config.storage.backend != \"filesystem\"." }}
{{- end }}
{{- end }}
{{- if eq $workloadKind "statefulset" }}
{{- if and .Values.persistence.enabled .Values.persistence.existingClaim (or (gt (int .Values.replicaCount) 1) .Values.autoscaling.enabled) }}
{{- fail "slicestream: persistence.existingClaim binds every replica to the same storage root; it requires replicaCount <= 1 and autoscaling disabled." }}
{{- end }}
{{- if and .Values.persistence.enabled .Values.persistence.standalone (not .Values.persistence.existingClaim) (or (gt (int .Values.replicaCount) 1) .Values.autoscaling.enabled) }}
{{- fail "slicestream: persistence.standalone binds every replica to the same storage root; it requires replicaCount <= 1 and autoscaling disabled." }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Name of the ConfigMap or Secret holding the rendered slicestream.toml.
*/}}
{{- define "slicestream.configName" -}}
{{- printf "%s-config" (include "slicestream.fullname" .) }}
{{- end }}

{{/*
"true" when the rendered configuration goes into a Secret.
*/}}
{{- define "slicestream.configIsSecret" -}}
{{- if or .Values.configFile.renderAsSecret (not (empty .Values.secretConfig)) }}true{{ end }}
{{- end }}

{{/*
TOML key: bare when possible, otherwise a quoted (JSON-escaped) key.
*/}}
{{- define "slicestream.toml.key" -}}
{{- if regexMatch "^[A-Za-z0-9_-]+$" . }}{{ . }}{{ else }}{{ toJson . }}{{ end }}
{{- end }}

{{/*
TOML value. Helm parses YAML numbers as float64: integral values are
printed as integers (the server's u64 fields reject floats). Lists of maps
and maps nested in lists become inline tables.
*/}}
{{- define "slicestream.toml.value" -}}
{{- $v := . }}
{{- if kindIs "string" $v }}{{ toJson $v }}
{{- else if kindIs "bool" $v }}{{ $v }}
{{- else if kindIs "float64" $v }}{{ if eq $v (floor $v) }}{{ printf "%d" (int64 $v) }}{{ else }}{{ $v }}{{ end }}
{{- else if or (kindIs "int" $v) (kindIs "int64" $v) }}{{ printf "%d" $v }}
{{- else if kindIs "slice" $v }}[{{ range $i, $e := $v }}{{ if $i }}, {{ end }}{{ include "slicestream.toml.value" $e }}{{ end }}]
{{- else if kindIs "map" $v }}{{ if empty $v }}{}{{ else }}{ {{ range $i, $k := keys $v | sortAlpha }}{{ if $i }}, {{ end }}{{ include "slicestream.toml.key" $k }} = {{ include "slicestream.toml.value" (get $v $k) }}{{ end }} }{{ end }}
{{- else }}{{ fail (printf "slicestream: cannot render %v (%s) as a TOML value" $v (kindOf $v)) }}
{{- end }}
{{- end }}

{{/*
TOML table: scalar and list keys first, then sub-tables. `null` drops a key.
Takes (dict "prefix" "<dotted.header>" "table" <map>).
*/}}
{{- define "slicestream.toml.table" -}}
{{- $prefix := .prefix }}
{{- $table := .table }}
{{- $keys := keys $table | sortAlpha }}
{{- if $prefix }}
[{{ $prefix }}]
{{- end }}
{{- range $k := $keys }}
{{- $v := get $table $k }}
{{- if not (or (kindIs "map" $v) (kindIs "invalid" $v)) }}
{{ include "slicestream.toml.key" $k }} = {{ include "slicestream.toml.value" $v }}
{{- end }}
{{- end }}
{{- range $k := $keys }}
{{- $v := get $table $k }}
{{- if kindIs "map" $v }}
{{- $key := include "slicestream.toml.key" $k }}
{{- $sub := ternary (printf "%s.%s" $prefix $key) $key (ne $prefix "") }}
{{ include "slicestream.toml.table" (dict "prefix" $sub "table" $v) }}
{{- end }}
{{- end }}
{{- end }}

{{/*
The effective configuration: config <- secretConfig (including nested tables
such as [storage.index] when present), then the keys the chart must own
(listen addresses, storage root, web_dir) and allowed_hosts.
*/}}
{{- define "slicestream.configToml" -}}
{{- $cfg := mergeOverwrite (deepCopy (.Values.config | default dict)) (deepCopy (.Values.secretConfig | default dict)) }}
{{- $http := get $cfg "http" | default dict }}
{{- $_ := set $http "addr" (printf "0.0.0.0:%d" (int .Values.containerPorts.http)) }}
{{- $_ := set $http "web_dir" .Values.webDir }}
{{- if .Values.allowedHosts.auto }}
{{- $fullname := include "slicestream.fullname" . }}
{{- $headless := include "slicestream.headlessName" . }}
{{- $ns := .Release.Namespace }}
{{- $cd := .Values.clusterDomain }}
{{- $hosts := list "localhost" "127.0.0.1" "[::1]" }}
{{- $svcs := list $fullname }}
{{- if eq .Values.workload.kind "statefulset" }}
{{- $svcs = append $svcs $headless }}
{{- end }}
{{- range $svc := $svcs }}
{{- $hosts = concat $hosts (list $svc (printf "%s.%s" $svc $ns) (printf "%s.%s.svc" $svc $ns) (printf "%s.%s.svc.%s" $svc $ns $cd)) }}
{{- end }}
{{- if eq .Values.workload.kind "statefulset" }}
{{- range $i := until (int (include "slicestream.maxPods" .)) }}
{{- $pod := printf "%s-%d.%s" $fullname $i $headless }}
{{- $hosts = concat $hosts (list (printf "%s.%s.svc" $pod $ns) (printf "%s.%s.svc.%s" $pod $ns $cd)) }}
{{- end }}
{{- end }}
{{- if .Values.ingress.enabled }}
{{- range .Values.ingress.hosts }}
{{- if .host }}
{{- $hosts = append $hosts .host }}
{{- end }}
{{- end }}
{{- end }}
{{- $hosts = concat $hosts (.Values.allowedHosts.extra | default list) }}
{{- $user := get $http "allowed_hosts" | default list }}
{{- $_ := set $http "allowed_hosts" (concat $user $hosts | uniq) }}
{{- end }}
{{- $_ := set $cfg "http" $http }}
{{- $storage := get $cfg "storage" | default dict }}
{{- $_ := set $storage "root" (include "slicestream.dataMountPath" .) }}
{{- $_ := set $cfg "storage" $storage }}
{{- $dimse := get $cfg "dimse" | default dict }}
{{- $_ := set $dimse "addr" (printf "0.0.0.0:%d" (int .Values.containerPorts.dimse)) }}
{{- $_ := set $cfg "dimse" $dimse }}
# Rendered by the slicestream Helm chart; edit values.yaml, not this file.
{{ include "slicestream.toml.table" (dict "prefix" "" "table" $cfg) | trim }}
{{ end }}

#!/usr/bin/env bash

set -euo pipefail

HOST="${SURL_PROFILE_HOST:-surl.test.tinyinfra.dev}"
RESOLVE_IP="${SURL_PROFILE_IP:-192.168.0.120}"
BASE_URL="${SURL_PROFILE_BASE_URL:-http://${HOST}}"
START_URL="${SURL_PROFILE_START_URL:-${BASE_URL}/pprof/start}"
STOP_URL="${SURL_PROFILE_STOP_URL:-${BASE_URL}/pprof/stop}"
NAMESPACE="${SURL_PROFILE_NAMESPACE:-test}"
LABEL_SELECTOR="${SURL_PROFILE_LABEL_SELECTOR:-app=surl}"
POD_NAME="${SURL_PROFILE_POD:-}"
OUT_DIR="${SURL_PROFILE_OUT_DIR:-./tmp}"

profile_started=0
cleanup_ran=0
stress_pid=""
cleanup_exit_code=0

resolve_args=(--resolve "${HOST}:80:${RESOLVE_IP}")

usage() {
	cat <<'EOF'
Usage:
  ./scripts/run_stress_with_profile.sh -- <stress command> [args...]

Example:
  ./scripts/run_stress_with_profile.sh -- \
    go test -v -count=1 ./integration/stress -run TestBulkCreateMappings

Environment overrides:
  SURL_PROFILE_HOST             default: surl.test.tinyinfra.dev
  SURL_PROFILE_IP               default: 192.168.0.120
  SURL_PROFILE_BASE_URL         default: http://$SURL_PROFILE_HOST
  SURL_PROFILE_START_URL        default: $SURL_PROFILE_BASE_URL/pprof/start
  SURL_PROFILE_STOP_URL         default: $SURL_PROFILE_BASE_URL/pprof/stop
  SURL_PROFILE_NAMESPACE        default: test
  SURL_PROFILE_LABEL_SELECTOR   default: app=surl
  SURL_PROFILE_POD              default: auto-detect first running pod by label
  SURL_PROFILE_OUT_DIR          default: ./tmp
EOF
}

log() {
	printf '[profile-stress] %s\n' "$*" >&2
}

require_command() {
	if ! command -v "$1" >/dev/null 2>&1; then
		log "missing required command: $1"
		exit 127
	fi
}

parse_dumped_files() {
	if command -v jq >/dev/null 2>&1; then
		jq -r '.dumped_files[]? // empty'
		return 0
	fi

	if command -v python3 >/dev/null 2>&1; then
		python3 -c 'import json, sys
data = json.load(sys.stdin)
for path in data.get("dumped_files", []):
    print(path)'
		return 0
	fi

	log "need either jq or python3 to parse /pprof/stop JSON"
	return 1
}

discover_pod() {
	if [[ -n "${POD_NAME}" ]]; then
		printf '%s\n' "${POD_NAME}"
		return 0
	fi

	kubectl -n "${NAMESPACE}" \
		get pod \
		-l "${LABEL_SELECTOR}" \
		--field-selector=status.phase=Running \
		-o jsonpath='{.items[0].metadata.name}'
}

cleanup() {
	local exit_code="${1:-0}"
	local final_exit_code="${exit_code}"

	if (( cleanup_ran != 0 )); then
		cleanup_exit_code="${final_exit_code}"
		return 0
	fi
	cleanup_ran=1

	set +e

	if (( profile_started != 0 )); then
		log "stopping profiling via ${STOP_URL}"

		local stop_response=""
		stop_response="$(curl -fsS "${resolve_args[@]}" "${STOP_URL}")"
		local stop_status=$?
		if (( stop_status != 0 )); then
			log "failed to stop profiling"
			if (( final_exit_code == 0 )); then
				final_exit_code="${stop_status}"
			fi
			cleanup_exit_code="${final_exit_code}"
			return 0
		fi

		printf '%s\n' "${stop_response}"

		local dumped_files_text=""
		dumped_files_text="$(printf '%s' "${stop_response}" | parse_dumped_files)"
		local parse_status=$?
		if (( parse_status != 0 )); then
			if (( final_exit_code == 0 )); then
				final_exit_code="${parse_status}"
			fi
			cleanup_exit_code="${final_exit_code}"
			return 0
		fi

		if [[ -z "${dumped_files_text}" ]]; then
			log "stop response did not include dumped_files"
			if (( final_exit_code == 0 )); then
				final_exit_code=1
			fi
			cleanup_exit_code="${final_exit_code}"
			return 0
		fi

		local pod_name=""
		pod_name="$(discover_pod)"
		local pod_status=$?
		if (( pod_status != 0 )) || [[ -z "${pod_name}" ]]; then
			log "failed to resolve a running pod in namespace ${NAMESPACE} with selector ${LABEL_SELECTOR}"
			if (( final_exit_code == 0 )); then
				final_exit_code=1
			fi
			cleanup_exit_code="${final_exit_code}"
			return 0
		fi

		mkdir -p "${OUT_DIR}"

		local remote_file=""
		while IFS= read -r remote_file; do
			[[ -n "${remote_file}" ]] || continue

			local local_path="${OUT_DIR}/$(basename "${remote_file}")"
			log "copying ${pod_name}:${remote_file} -> ${local_path}"
			kubectl -n "${NAMESPACE}" cp "${pod_name}:${remote_file}" "${local_path}"
			local cp_status=$?
			if (( cp_status != 0 )) && (( final_exit_code == 0 )); then
				final_exit_code="${cp_status}"
			fi
		done <<< "${dumped_files_text}"
	fi

	cleanup_exit_code="${final_exit_code}"
	return 0
}

on_exit() {
	local exit_code=$?
	cleanup "${exit_code}"
	trap - EXIT
	exit "${cleanup_exit_code}"
}

on_signal() {
	local signal_name="$1"
	log "received ${signal_name}, forwarding to stress command"
	if [[ -n "${stress_pid}" ]] && kill -0 "${stress_pid}" 2>/dev/null; then
		kill -s "${signal_name}" "${stress_pid}" 2>/dev/null || true
	fi
}

trap on_exit EXIT
trap 'on_signal INT' INT
trap 'on_signal TERM' TERM

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
	usage
	exit 0
fi

if [[ "${1:-}" == "--" ]]; then
	shift
fi

if (( $# == 0 )); then
	usage >&2
	exit 2
fi

require_command curl
require_command kubectl

log "starting profiling via ${START_URL}"
start_response="$(curl -fsS "${resolve_args[@]}" "${START_URL}")"
profile_started=1
printf '%s\n' "${start_response}"

log "running stress command: $*"
"$@" &
stress_pid=$!

set +e
wait "${stress_pid}"
stress_exit_code=$?
set -e

stress_pid=""
exit "${stress_exit_code}"

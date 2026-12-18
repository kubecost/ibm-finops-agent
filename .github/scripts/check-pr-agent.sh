#!/usr/bin/env bash
# Static checks for .github/workflows/pr-agent.yml: image pin, token permissions, forwarded environment.
#
#   .github/scripts/check-pr-agent.sh [workflow-file]
#
# Without an argument it checks .github/workflows/pr-agent.yml, found relative to this script, so a
# CI job can run it from any directory without arguments. It needs bash, jq, yq (mikefarah, v4) and
# python3. It exits 0 when every check passes, 1 when a check fails and 2 when it cannot run.
#
#   1. The step that runs the container pins PR_AGENT_IMAGE by an @sha256: digest, and the
#      ACTION_REF label in the report job names the same image.
#   2. No job that runs the container holds statuses: write.
#   3. The step's environment forwarder is extracted from the workflow and run with a fake runner
#      environment and a stub docker. The docker arguments it builds must name the variables the
#      image reads, must not name ACTIONS_*, RUNNER_* or unrelated variables, and must carry no
#      values. The exit status of docker must be the exit status of the step.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
workflow=${1:-$here/../workflows/pr-agent.yml}

die() {
  echo "check-pr-agent: $*" >&2
  exit 2
}

for tool in jq yq python3 awk; do
  command -v "$tool" > /dev/null 2>&1 || die "$tool is not installed"
done
case $(yq --version 2>&1) in
  *mikefarah*) ;;
  *) die "yq must be mikefarah/yq v4 (found: $(yq --version 2>&1 | head -n 1))" ;;
esac
[ -f "$workflow" ] || die "$workflow does not exist"
python=$(command -v python3)

tmp=$(mktemp -d "${TMPDIR:-/tmp}/check-pr-agent.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

json=$tmp/workflow.json
yq -o=json '.' "$workflow" > "$json" || die "$workflow is not valid YAML"

failures=0
ok() { printf 'ok    %s\n' "$*"; }
fail() {
  printf 'FAIL  %s\n' "$*"
  failures=$((failures + 1))
}

# step_field <job id> <step index> <jq filter>: print a field of one step.
step_field() {
  jq -r --arg job "$1" --argjson idx "$2" ".jobs[\$job].steps[\$idx] | $3" "$json"
}

echo "check-pr-agent: $workflow"

# Steps that run the container are the ones whose env sets PR_AGENT_IMAGE. One line per step:
# "<job id> <step index>".
jq -r '
  .jobs | to_entries[] | .key as $job
  | (.value.steps // []) | to_entries[]
  | select((.value.env | objects | .PR_AGENT_IMAGE) != null)
  | "\($job) \(.key)"' "$json" > "$tmp/container-steps.txt"
if [ ! -s "$tmp/container-steps.txt" ]; then
  fail "no step sets PR_AGENT_IMAGE, so there is no container step to check (was it renamed?)"
fi

# 1. The image is pinned by digest, and the label in the report names the same image.
digest_re='^[^[:space:]@]+@sha256:[0-9a-f]{64}$'
pinned_image=
while read -r job idx; do
  image=$(step_field "$job" "$idx" '.env.PR_AGENT_IMAGE | tostring')
  # shellcheck disable=SC2016 # '${{' is the literal start of a workflow expression, not a variable
  if [[ $image =~ $digest_re && $image != *'${{'* ]]; then
    ok "PR_AGENT_IMAGE in $job is pinned by digest: $image"
  else
    fail "PR_AGENT_IMAGE in $job must be a literal name@sha256:<64 hex digits>, found: $image"
  fi
  [ -n "$pinned_image" ] || pinned_image=$image
done < "$tmp/container-steps.txt"

jq -r '.jobs[] | (.steps // [])[] | (.env | objects | .ACTION_REF) // empty' "$json" > "$tmp/action-refs.txt"
while IFS= read -r ref; do
  if [ "$ref" = "$pinned_image" ]; then
    ok "ACTION_REF equals PR_AGENT_IMAGE"
  else
    fail "ACTION_REF must equal PR_AGENT_IMAGE (the summary should name the image that ran): $ref"
  fi
done < "$tmp/action-refs.txt"

# 2. No job that runs the container holds statuses: write. A job's permissions replace the
# workflow's; with neither declared the job gets the repository default, which is not checkable here.
statuses_permission() { # <job id>: none, read, write or undeclared
  jq -r --arg job "$1" '
    . as $wf | $wf.jobs[$job] as $j
    | (if ($j | has("permissions")) then $j.permissions else $wf.permissions end) as $p
    | if $p == null then "undeclared"
      elif $p == "write-all" then "write"
      elif ($p | type) == "object" then ($p.statuses // "none")
      else "none" end' "$json"
}
checked_jobs=" "
while read -r job idx; do
  case $checked_jobs in *" $job "*) continue ;; esac
  checked_jobs="$checked_jobs$job "
  permission=$(statuses_permission "$job")
  case $permission in
    write) fail "job $job runs the container and holds statuses: write" ;;
    undeclared) fail "job $job runs the container and declares no permissions, so it gets the repository default" ;;
    *) ok "job $job runs the container and has statuses: $permission" ;;
  esac
done < "$tmp/container-steps.txt"

# 3. The forwarder. Fake runner environment: variables a step sees on GitHub-hosted runners, including
# the runner's own ACTIONS_* ones. Values that must never reach a docker command line contain "fake-".
workspace=/home/runner/work/repo/repo
runner_temp=/home/runner/work/_temp
runner_env=(
  "HOME=/home/runner"
  "CI=true"
  "LANG=C.UTF-8"
  "GITHUB_ACTIONS=true"
  "GITHUB_WORKSPACE=$workspace"
  "GITHUB_EVENT_NAME=pull_request"
  "GITHUB_EVENT_PATH=$runner_temp/_github_workflow/event.json"
  "GITHUB_OUTPUT=$runner_temp/_runner_file_commands/set_output_0"
  "GITHUB_STEP_SUMMARY=$runner_temp/_runner_file_commands/step_summary_0"
  "GITHUB_ENV=$runner_temp/_runner_file_commands/set_env_0"
  "GITHUB_PATH=$runner_temp/_runner_file_commands/add_path_0"
  "GITHUB_STATE=$runner_temp/_runner_file_commands/save_state_0"
  "GITHUB_REPOSITORY=octo/repo"
  "GITHUB_SERVER_URL=https://github.com"
  "GITHUB_API_URL=https://api.github.com"
  "GITHUB_RUN_ID=1"
  "GITHUB_SHA=0123456789abcdef0123456789abcdef01234567"
  "RUNNER_TEMP=$runner_temp"
  "RUNNER_OS=Linux"
  "RUNNER_NAME=fake-runner"
  "RUNNER_TOOL_CACHE=/opt/hostedtoolcache"
  "AWS_ACCESS_KEY_ID=fake-aws-access-key-id"
  "AWS_SECRET_ACCESS_KEY=fake-aws-secret-access-key"
  "AWS_SESSION_TOKEN=fake-aws-session-token"
  "AWS_DEFAULT_REGION=us-west-2"
  "ACTIONS_ID_TOKEN_REQUEST_TOKEN=fake-oidc-request-token"
  "ACTIONS_ID_TOKEN_REQUEST_URL=https://fake-oidc.invalid/token?api-version=2.0"
  "ACTIONS_RUNTIME_TOKEN=fake-runtime-token"
  "ACTIONS_RUNTIME_URL=https://fake-runtime.invalid/"
  "ACTIONS_CACHE_URL=https://fake-cache.invalid/"
  "ACTIONS_RESULTS_URL=https://fake-results.invalid/"
  "SECRET_THING=fake-unrelated-secret"
  "pythonLocation=/opt/hostedtoolcache/Python/3.12.0/x64"
  "Python3_ROOT_DIR=/opt/hostedtoolcache/Python/3.12.0/x64"
)
# Variables the image reads whatever the step's own env says, and variables it must not receive.
# ACTIONS_* and RUNNER_* are matched by prefix as well.
required_names="GITHUB_TOKEN GITHUB_EVENT_NAME GITHUB_EVENT_PATH GITHUB_OUTPUT GITHUB_STEP_SUMMARY
  GITHUB_WORKSPACE GITHUB_REPOSITORY GITHUB_SERVER_URL GITHUB_API_URL GITHUB_RUN_ID GITHUB_SHA
  AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_DEFAULT_REGION"
forbidden_names="SECRET_THING CI LANG HOME PATH PR_AGENT_IMAGE GITHUB_ENV GITHUB_PATH GITHUB_STATE
  pythonLocation Python3_ROOT_DIR"

# stderr_note <file>: ": <first lines of the file>", or nothing when the file is empty.
stderr_note() {
  local text
  text=$(head -n 3 "$1" | tr '\n' ' ')
  [ -z "$text" ] || printf ': %s' "$text"
}

# has_pair <flag> <value> <file>: the file has a line <flag> immediately followed by a line <value>.
has_pair() {
  awk -v flag="$1" -v value="$2" 'prev == flag && $0 == value { found = 1 } { prev = $0 } END { exit !found }' "$3"
}

check_forwarder() { # <job id> <step index>
  local job=$1 idx=$2 dir shell image name line status missing leaked bad failures_before=$failures
  dir=$tmp/forwarder-$job-$idx
  mkdir -p "$dir/bin"

  shell=$(step_field "$job" "$idx" '.shell // ""')
  if [ "$shell" != 'python3 {0}' ]; then
    fail "forwarder in $job: the step's shell is '$shell', but this check can only run a 'python3 {0}' step"
    return 0
  fi
  step_field "$job" "$idx" '.run' > "$dir/forward.py"
  image=$(step_field "$job" "$idx" '.env.PR_AGENT_IMAGE | tostring')
  step_field "$job" "$idx" '.env | keys[]' > "$dir/step-env-names.txt"

  # Stub docker: marks that it ran, prints its arguments one per line, exits with $STUB_EXIT.
  cat > "$dir/bin/docker" <<'EOF'
#!/bin/sh
: > "$STUB_CALLED"
printf '%s\n' "$@"
exit "${STUB_EXIT:-0}"
EOF
  chmod +x "$dir/bin/docker"

  # The environment is built by name only, so a step env name with a dot (GITHUB_ACTION_CONFIG.AUTO_*)
  # goes through env(1), which accepts it; bash itself could not export it.
  local env_args=("PATH=$dir/bin:/usr/bin:/bin" "STUB_CALLED=$dir/docker-called")
  for line in "${runner_env[@]}"; do env_args+=("$line"); done
  while IFS= read -r name; do
    [ "$name" = PR_AGENT_IMAGE ] || env_args+=("$name=fake-step-value-of-$name")
  done < "$dir/step-env-names.txt"
  env_args+=("PR_AGENT_IMAGE=$image")

  # The stub exits 7, so the same run shows whether the step reports docker's exit status.
  status=0
  env -i "${env_args[@]}" STUB_EXIT=7 "$python" "$dir/forward.py" < /dev/null > "$dir/docker-args.txt" 2> "$dir/stderr.txt" || status=$?
  if [ ! -e "$dir/docker-called" ]; then
    fail "forwarder in $job: the step did not call docker by name (exit $status)$(stderr_note "$dir/stderr.txt")"
    return 0
  fi
  if [ "$status" -ne 7 ]; then
    fail "forwarder in $job: docker exited 7 but the step exited $status$(stderr_note "$dir/stderr.txt")"
  fi

  awk 'prev == "-e" { print } { prev = $0 }' "$dir/docker-args.txt" > "$dir/forwarded.txt"

  # Every name the step sets (except the image) and every name the image reads must be forwarded.
  missing=
  while IFS= read -r name; do
    [ "$name" = PR_AGENT_IMAGE ] || grep -Fxq -- "$name" "$dir/forwarded.txt" || missing="$missing $name"
  done < "$dir/step-env-names.txt"
  for name in $required_names; do
    grep -Fxq -- "$name" "$dir/forwarded.txt" || missing="$missing $name"
  done
  if [ -n "$missing" ]; then
    fail "forwarder in $job: variables the container needs are not forwarded:$missing"
  fi

  leaked=$(awk -v exact=" $(printf '%s' "$forbidden_names" | tr -s '[:space:]' ' ') " '
    /^(ACTIONS_|RUNNER_)/ || index(exact, " " $0 " ") { printf " %s", $0 }' "$dir/forwarded.txt")
  if [ -n "$leaked" ]; then
    fail "forwarder in $job: variables the container must not receive are forwarded:$leaked"
  fi

  if grep -q 'fake-' "$dir/docker-args.txt"; then
    fail "forwarder in $job: a variable value appears on the docker command line"
  fi

  bad=
  [ "$(head -n 1 "$dir/docker-args.txt")" = run ] || bad="$bad run"
  has_pair --workdir "$workspace" "$dir/docker-args.txt" || bad="$bad --workdir"
  has_pair -v "$workspace:$workspace" "$dir/docker-args.txt" || bad="$bad workspace-mount"
  has_pair -v "$runner_temp:$runner_temp" "$dir/docker-args.txt" || bad="$bad runner-temp-mount"
  [ "$(tail -n 1 "$dir/docker-args.txt")" = "$image" ] || bad="$bad image-last"
  if [ -n "$bad" ]; then
    fail "forwarder in $job: the docker arguments lack:$bad"
  fi

  if [ "$failures" -eq "$failures_before" ]; then
    ok "forwarder in $job forwards $(wc -l < "$dir/forwarded.txt" | tr -d ' ') variables by name: all the step sets and the image reads, none of ACTIONS_*, RUNNER_* or the unrelated ones"
  fi
}

while read -r job idx; do
  check_forwarder "$job" "$idx"
done < "$tmp/container-steps.txt"

if [ "$failures" -ne 0 ]; then
  echo "check-pr-agent: $failures check(s) failed"
  exit 1
fi
echo "check-pr-agent: all checks passed"

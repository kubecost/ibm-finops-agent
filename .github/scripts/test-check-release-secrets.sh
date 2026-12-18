#!/usr/bin/env bash
#
# Tests check-release-secrets.sh.
#
#   1. Runs it on each fixture directory under testdata/check-release-secrets/ and compares the exit
#      status and the messages.
#   2. Applies each of the changes that the check exists to catch to a copy of the repository's real
#      workflows, and expects the check to fail: removing `environment: release` from a job,
#      removing the permission-* inputs from a token step, and giving an ungated job a release key.
#
# Usage: test-check-release-secrets.sh
# Needs bash, jq and yq (mikefarah v4). It only writes to a temporary directory.
#
# This file is not named check-*.sh on purpose: the workflow-lint job runs every check-*.sh against
# the repository and would run this one too.

set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
check=$here/check-release-secrets.sh
fixtures=$here/testdata/check-release-secrets
real=$(cd "$here/../workflows" && pwd)

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

total=0
failed=0
out=""
status=0

pass() {
  total=$((total + 1))
  echo "ok   $1"
}

fail() {
  total=$((total + 1))
  failed=$((failed + 1))
  echo "FAIL $1"
  [ -z "${2:-}" ] || printf '%s\n' "$2" | sed 's/^/     | /'
}

# Runs the check and leaves its output in $out and its exit status in $status.
run_check() {
  status=0
  out=$("$check" "$@" 2>&1) || status=$?
}

# expect <name> <directory> <exit status> <pattern>...
# A pattern starting with + must appear in the output, one starting with - must not. Matching is literal.
expect() {
  local name=$1 dir=$2 want=$3 pattern problems=""
  shift 3
  run_check "$dir"
  [ "$status" -eq "$want" ] || problems+="exit status is $status, expected $want"$'\n'
  for pattern in "$@"; do
    case "$pattern" in
      +*) printf '%s\n' "$out" | grep -qF -- "${pattern#+}" || problems+="missing from the output: ${pattern#+}"$'\n' ;;
      -*) ! printf '%s\n' "$out" | grep -qF -- "${pattern#-}" || problems+="unexpected in the output: ${pattern#-}"$'\n' ;;
    esac
  done
  if [ -z "$problems" ]; then pass "$name"; else fail "$name" "$problems$out"; fi
}

# expect_mutation_fails <name> <workflow file> <yq expression> <pattern>
# Applies the expression to a copy of the real workflows. The check must then fail with <pattern>.
expect_mutation_fails() {
  local name=$1 file=$2 expression=$3 pattern=$4
  rm -rf "$tmp/mutated"
  mkdir "$tmp/mutated"
  cp "$real"/*.y*ml "$tmp/mutated/"
  yq -i "$expression" "$tmp/mutated/$file"
  run_check "$tmp/mutated"
  if [ "$status" -eq 1 ] && printf '%s\n' "$out" | grep -qF -- "$pattern"; then
    pass "$name"
  else
    fail "$name (expected exit 1 and '$pattern')" "exit status $status"$'\n'"$out"
  fi
}

# --- fixtures ---------------------------------------------------------------------------------

expect "good: release keys only in jobs that run in environment 'release', tokens limited" "$fixtures/good" 0 \
  "+OK: 1 workflow file(s)" "+2 job(s) with a release key run in environment 'release'" \
  "+0 documented exception(s), 2 app token step(s)" "-ERROR" \
  "-KC_ACTIONS_BOT_APP_PRIVATE_KEY_BACKUP"

expect "missing environment" "$fixtures/missing-environment" 1 \
  "+job 'tag' references KC_ACTIONS_BOT_APP_PRIVATE_KEY but declares no environment; it must declare 'environment: release'" \
  "-permission-*" "+FAILED: 1 problem(s)"

expect "missing permission input" "$fixtures/missing-permission" 1 \
  "+job 'tag' step 'Generate app token' uses create-github-app-token without a permission-* input" \
  "-references" "+FAILED: 1 problem(s)"

expect "permission input that the action ignores or that cannot be checked" "$fixtures/empty-permission" 1 \
  "+job 'empty' step 'Generate app token with an empty permission' uses create-github-app-token without a permission-* input" \
  "+job 'expression' step 'Generate app token with a computed permission' uses create-github-app-token without a permission-* input" \
  "+FAILED: 2 problem(s)"

expect "another or computed environment is not 'release'" "$fixtures/wrong-environment" 1 \
  "+job 'other' references KC_ACTIONS_BOT_APP_PRIVATE_KEY but declares environment 'staging'" \
  "+job 'computed' references KC_ACTIONS_APPROVER_BOT_APP_PRIVATE_KEY but declares environment" \
  "+FAILED: 2 problem(s)"

expect "lower-case name, bracket syntax and a forked token action" "$fixtures/case-and-bracket" 1 \
  "+job 'lower' references KC_ACTIONS_BOT_APP_PRIVATE_KEY but declares no environment" \
  "+job 'bracket' references KC_ACTIONS_APPROVER_BOT_APP_PRIVATE_KEY but declares no environment" \
  "+job 'fork' step '#0' uses create-github-app-token without a permission-* input" \
  "+FAILED: 3 problem(s)"

expect "secrets: inherit, toJSON(secrets) and a computed secrets[...] index" "$fixtures/every-secret" 1 \
  "+job 'dump' can read every secret" "+job 'computed' can read every secret" \
  "+job 'caller' can read every secret" "+a job that calls a reusable workflow cannot declare an environment" \
  "-job 'shell-only'" "+FAILED: 3 problem(s)"

expect "key in a workflow-level env" "$fixtures/workflow-level-env" 1 \
  "+referenced outside any job" "+FAILED: 1 problem(s)"

expect "documented exceptions for the bot key pass and are reported" "$fixtures/exception-ok" 0 \
  "+NOTE  build-test.yaml: job 'trigger_pr_image' uses KC_ACTIONS_BOT_APP_PRIVATE_KEY outside environment 'release' (documented exception:" \
  "+NOTE  go-security-update.yaml: job 'update' uses KC_ACTIONS_BOT_APP_PRIVATE_KEY outside environment 'release' (documented exception:" \
  "+2 documented exception(s)" "-ERROR"

expect "an exception that no longer matches is an error" "$fixtures/exception-stale" 1 \
  "+stale exception build-test.yaml:trigger_pr_image: the job already runs in environment 'release'" \
  "+stale exception go-security-update.yaml:update: the workflow has no such job" \
  "+job 'open-pr' references KC_ACTIONS_BOT_APP_PRIVATE_KEY but declares no environment" \
  "+FAILED: 3 problem(s)"

expect "an exception does not cover the approver key" "$fixtures/exception-approver" 1 \
  "+job 'update' references KC_ACTIONS_BOT_APP_PRIVATE_KEY and KC_ACTIONS_APPROVER_BOT_APP_PRIVATE_KEY but declares no environment" \
  "+its documented exception covers only KC_ACTIONS_BOT_APP_PRIVATE_KEY" "-NOTE" "+FAILED: 1 problem(s)"

expect "a workflow that does not parse fails" "$fixtures/unparseable" 1 "+ERROR release.yaml: cannot parse"

expect "a directory without workflows fails" "$fixtures/no-workflows" 1 "+no workflow files"

expect "a missing directory cannot be checked" "$tmp/does-not-exist" 2 "+is not a directory"

run_check one two
if [ "$status" -eq 2 ] && printf '%s\n' "$out" | grep -qF "usage:"; then
  pass "more than one argument is a usage error"
else
  fail "more than one argument is a usage error" "exit status $status"$'\n'"$out"
fi

# The default directory is the repository's workflows directory, whatever the current directory is.
status=0
out=$(cd / && "$check" 2>&1) || status=$?
if printf '%s\n' "$out" | grep -qF "$real"; then
  pass "the default directory is this repository's .github/workflows"
else
  fail "the default directory is this repository's .github/workflows" "exit status $status"$'\n'"$out"
fi

# --- the repository's own workflows -----------------------------------------------------------

run_check "$real"
if [ "$status" -eq 0 ]; then
  pass "the repository's workflows pass"
else
  fail "the repository's workflows pass (the mutation tests below start from passing workflows)" "$out"
fi

mutations=0
for workflow in "$real"/*.y*ml; do
  name=$(basename "$workflow")
  json=$(yq -o=json 'explode(.)' "$workflow")

  # Each job that runs in environment 'release' loses it.
  while IFS= read -r job; do
    [ -n "$job" ] || continue
    mutations=$((mutations + 1))
    expect_mutation_fails "$name: job '$job' without 'environment: release'" "$name" \
      "del(.jobs[\"$job\"].environment)" "job '$job' references"
  done < <(printf '%s\n' "$json" | jq -r '
    (.jobs // {}) | to_entries[]
    | select((.value.environment // "") == "release" or (.value.environment.name? // "") == "release")
    | .key')

  # Each token step loses its permission-* inputs.
  while IFS=$'\t' read -r job index; do
    [ -n "$job" ] || continue
    mutations=$((mutations + 1))
    expect_mutation_fails "$name: job '$job' token step #$index without permission-* inputs" "$name" \
      "del(.jobs[\"$job\"].steps[$index].with.[] | select(key | test(\"^permission-\")))" \
      "job '$job' step"
  done < <(printf '%s\n' "$json" | jq -r '
    (.jobs // {}) | to_entries[] | .key as $job
    | (.value.steps // []) | to_entries[]
    | select((.value.uses // "") | test("create-github-app-token"))
    | [$job, (.key | tostring)] | @tsv')

  # The first job that has no release key gets the bot key in its env.
  if [ "$name" = "pr.yaml" ]; then
    job=$(printf '%s\n' "$json" | jq -r '.jobs | keys[0]')
    mutations=$((mutations + 1))
    expect_mutation_fails "$name: job '$job' reading the bot key without an environment" "$name" \
      ".jobs[\"$job\"].env.BOT_KEY = \"\${{ secrets.KC_ACTIONS_BOT_APP_PRIVATE_KEY }}\"" \
      "job '$job' references KC_ACTIONS_BOT_APP_PRIVATE_KEY"
  fi
done

if [ "$mutations" -gt 0 ]; then
  pass "found $mutations real jobs and token steps to mutate"
else
  fail "found real jobs and token steps to mutate (the workflows have no release job and no token step)"
fi

echo
if [ "$failed" -gt 0 ]; then
  echo "FAILED: $failed of $total test(s)"
  exit 1
fi
echo "PASSED: all $total test(s)"

#!/usr/bin/env bash
#
# Checks how the workflows use the release GitHub App credentials (H1).
#
# Applied to every workflow file in WORKFLOW_DIR:
#
#   1. A job that references KC_ACTIONS_BOT_APP_PRIVATE_KEY or KC_ACTIONS_APPROVER_BOT_APP_PRIVATE_KEY
#      must declare `environment: release`, so the key is released to the job only after the
#      environment's rules (reviewers, branch and tag filters) pass. A job that can read every
#      secret (`secrets: inherit`, `toJSON(secrets)` or a computed `secrets[...]` index) counts as
#      referencing both keys. Secret names are matched case-insensitively, as GitHub does.
#   2. Every create-github-app-token step (from any owner) must set at least one `permission-*` input to
#      `read` or `write`. The action ignores an empty input, and with none set the token carries
#      every permission of the app installation.
#   3. Neither key may be referenced outside a job (a workflow-level `env:` would reach every job).
#
# Rule 1 has the documented exceptions below. Rules 2 and 3 have none.
#
# Usage: check-release-secrets.sh [WORKFLOW_DIR]
#   WORKFLOW_DIR defaults to ../workflows next to this script. Point it elsewhere to check fixtures.
#   Exit status: 0 when every rule holds, 1 when a rule is broken, 2 when the check cannot run.
#
# Needs bash, jq and yq (mikefarah v4), all of which ubuntu-latest has.
# Tested by test-check-release-secrets.sh. That file is not named check-*.sh because CI runs every
# check-*.sh against the repository.

set -euo pipefail

BOT_KEY=KC_ACTIONS_BOT_APP_PRIVATE_KEY
APPROVER_KEY=KC_ACTIONS_APPROVER_BOT_APP_PRIVATE_KEY
REQUIRED_ENVIRONMENT=release

# Jobs that use the bot key for something other than release work. They cannot wait for a
# reviewer or be limited to develop and v* tags, so they stay outside `environment: release`.
# This list is known debt, not a design: while an entry exists, the bot key must stay readable
# from outside the environment, which defeats the environment for that key. Remove an entry when
# its job moves to a narrower credential.
#
# Each entry is "<workflow file>:<job id>|<reason>" and excuses rule 1 for the bot key only. The
# approver key can never be excepted. An entry that no longer matches a job using the bot key
# outside the environment is an error, so this list cannot go stale. A matching entry is reported
# as a NOTE on every run.
EXCEPTIONS=(
  "build-test.yaml:trigger_pr_image|runs on every same-repo pull_request to dispatch the PR image build; a reviewer-gated environment limited to develop and v* tags cannot serve it. Needs a narrower app or a different trigger."
  "go-security-update.yaml:update|runs unattended on a daily schedule to open the Go security PR; required reviewers would stop it. Needs a narrower app or another approval path."
)

usage() {
  echo "usage: ${0##*/} [WORKFLOW_DIR]" >&2
  exit 2
}

[ "$#" -le 1 ] || usage
case "${1:-}" in -h | --help) usage ;; esac

dir=${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../workflows" && pwd)}
[ -d "$dir" ] || {
  echo "ERROR ${0##*/}: $dir is not a directory" >&2
  exit 2
}

for tool in jq yq; do
  command -v "$tool" >/dev/null 2>&1 || {
    echo "ERROR ${0##*/}: $tool is not installed" >&2
    exit 2
  }
done
yq --version 2>&1 | grep -q mikefarah || {
  echo "ERROR ${0##*/}: yq must be mikefarah/yq v4 (https://github.com/mikefarah/yq), found: $(yq --version 2>&1 | head -n 1)" >&2
  exit 2
}

# (${EXCEPTIONS[@]+"${EXCEPTIONS[@]}"} lets the list be emptied on bash older than 4.4, which fails on an empty array under set -u.)
for entry in ${EXCEPTIONS[@]+"${EXCEPTIONS[@]}"}; do
  case "$entry" in
    *.y*ml:*"|"*) ;;
    *)
      echo "ERROR ${0##*/}: malformed EXCEPTIONS entry '$entry'; expected '<workflow file>:<job id>|<reason>'" >&2
      exit 2
      ;;
  esac
done
exceptions_json=$(printf '%s\n' ${EXCEPTIONS[@]+"${EXCEPTIONS[@]}"} |
  jq -R -s -c 'split("\n") | map(select(length > 0) | capture("^(?<id>[^|]+)\\|(?<reason>.*)$"))')

# Reads one workflow as JSON and prints one line per result: ERROR <message>, NOTE <message>,
# JOB_OK, JOB_EXCEPTED or STEP_OK.
JQ_PROGRAM=$(
  cat <<'JQ'
def strs: [.. | strings];

def mentions($name):
  any(strs[]; test("(?<![A-Za-z0-9_])" + $name + "(?![A-Za-z0-9_])"; "i"));

# The text of every ${{ }} expression.
def expressions:
  [.. | strings | match("\\$\\{\\{(.*?)\\}\\}"; "gs") | .captures[0].string];

# These reach every secret, so they reach both keys.
def reaches_every_secret:
  (type == "object" and .secrets? == "inherit")
  or any(expressions[]; test("tojson\\s*\\(\\s*secrets\\s*\\)|secrets\\s*\\[\\s*[^'\"\\s]"; "i"));

# The environment name when the job declares one literally, otherwise null.
def environment_name:
  (.environment? // null)
  | if type == "string" then . elif type == "object" then (.name? // null) else null end;

def is_app_token_step:
  type == "object"
  and ((.uses? // "") | type == "string" and test("^[^/@\\s]+/create-github-app-token(?:[@/]|$)"; "i"));

def literal_permission_inputs:
  [ ((.with? // {}) | if type == "object" then to_entries else [] end)[]
    | select((.key | test("^permission-"; "i")) and (.value | tostring | test("^(?:read|write|admin)$"))) ];

. as $wf
| if ($wf | type) != "object" or (($wf.jobs? // null) | type) != "object" then
    "ERROR is not a workflow: it has no jobs mapping"
  else
    ( if ($wf | del(.jobs) | mentions($bot) or mentions($approver) or reaches_every_secret) then
        "ERROR a release key (or every secret) is referenced outside any job, for example in a workflow-level env, so every job in the file receives it; reference it only in the job that needs it"
      else empty end ),

    ( $wf.jobs | to_entries[]
      | .key as $id | .value as $job
      | ([$bot, $approver] | map(. as $k | select($job | mentions($k)))) as $used
      | ($job | reaches_every_secret) as $all
      | ($job | environment_name) as $envname
      | ($exceptions | map(select(.id == ($file + ":" + $id))) | .[0] // null) as $exc
      | (if $envname == null then "declares no environment" else "declares environment '\($envname)'" end) as $declares
      | (if (($job.uses? // null) | type) == "string" then " (a job that calls a reusable workflow cannot declare an environment; declare it on the called workflow's job and do not pass the keys)" else "" end) as $reusable
      | (
          if ($used | length) == 0 and ($all | not) then
            ( if $exc != null then "ERROR stale exception \($file):\($id): the job no longer uses a release key; remove the entry from EXCEPTIONS" else empty end )
          elif $envname == $required then
            ( if $exc != null then "ERROR stale exception \($file):\($id): the job already runs in environment '\($required)'; remove the entry from EXCEPTIONS" else empty end ),
            "JOB_OK"
          elif $exc != null and $used == [$bot] and ($all | not) then
            "NOTE job '\($id)' uses \($bot) outside environment '\($required)' (documented exception: \($exc.reason))",
            "JOB_EXCEPTED"
          else
            ( if ($used | length) > 0 then
                "ERROR job '\($id)' references \($used | join(" and ")) but \($declares); it must declare 'environment: \($required)'"
                + (if $exc != null then " (its documented exception covers only \($bot))" else "" end) + $reusable
              else empty end ),
            ( if $all then
                "ERROR job '\($id)' can read every secret (secrets: inherit, toJSON(secrets) or a computed secrets[...] index), including both release keys, but \($declares); it must declare 'environment: \($required)'" + $reusable
              else empty end )
          end
        ),
        ( ($job.steps? // []) | (if type == "array" then . else [] end) | to_entries[]
          | .key as $i | .value as $step
          | select($step | is_app_token_step)
          | if ($step | literal_permission_inputs | length) > 0 then
              "STEP_OK"
            else
              "ERROR job '\($id)' step '\($step.name? // $step.id? // ("#" + ($i | tostring)))' uses create-github-app-token without a permission-* input set to read or write, so its token would carry every permission of the app installation"
            end )
    ),

    ( $exceptions[] | select(.id | startswith($file + ":"))
      | (.id | sub("^[^:]*:"; "")) as $jid
      | select(($wf.jobs | has($jid)) | not)
      | "ERROR stale exception \($file):\($jid): the workflow has no such job; remove the entry from EXCEPTIONS" )
  end
JQ
)

errors=0
files=0
jobs_ok=0
jobs_excepted=0
steps_ok=0

for file in "$dir"/*.yml "$dir"/*.yaml; do
  [ -e "$file" ] || continue
  files=$((files + 1))
  name=$(basename "$file")

  if ! json=$(yq -o=json 'explode(.)' "$file" 2>&1); then
    echo "ERROR $name: cannot parse: $json"
    errors=$((errors + 1))
    continue
  fi
  if ! results=$(printf '%s\n' "$json" | jq -r \
    --arg file "$name" --arg bot "$BOT_KEY" --arg approver "$APPROVER_KEY" \
    --arg required "$REQUIRED_ENVIRONMENT" --argjson exceptions "$exceptions_json" \
    "$JQ_PROGRAM" 2>&1); then
    echo "ERROR $name: cannot analyse: $results"
    errors=$((errors + 1))
    continue
  fi

  while IFS= read -r line; do
    case "$line" in
      "") ;;
      "ERROR "*)
        echo "ERROR $name: ${line#ERROR }"
        errors=$((errors + 1))
        ;;
      "NOTE "*) echo "NOTE  $name: ${line#NOTE }" ;;
      JOB_OK) jobs_ok=$((jobs_ok + 1)) ;;
      JOB_EXCEPTED) jobs_excepted=$((jobs_excepted + 1)) ;;
      STEP_OK) steps_ok=$((steps_ok + 1)) ;;
    esac
  done <<<"$results"
done

if [ "$files" -eq 0 ]; then
  echo "ERROR ${0##*/}: no workflow files (*.yml, *.yaml) in $dir"
  exit 1
fi

if [ "$errors" -gt 0 ]; then
  echo "FAILED: $errors problem(s) in $files workflow file(s) in $dir"
  exit 1
fi
echo "OK: $files workflow file(s) in $dir; $jobs_ok job(s) with a release key run in environment '$REQUIRED_ENVIRONMENT', $jobs_excepted documented exception(s), $steps_ok app token step(s) limited by permission-* inputs"

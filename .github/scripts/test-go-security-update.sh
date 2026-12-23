#!/bin/bash
set -euo pipefail

# Tests for go-security-update.sh: the Docker Hub digest lookup, the Dockerfile rewrite, and the
# order of the whole script's steps. It needs no network and never touches the repository: curl and
# go are replaced by stubs, and the whole script runs in a temporary directory.
# (Not named check-*.sh: CI runs every check-*.sh as a check of the workflows themselves.)
#
# Usage: .github/scripts/test-go-security-update.sh

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
script=$here/go-security-update.sh
# testdata/golang-stage.fixture is a Dockerfile excerpt. It is not named Dockerfile, because Renovate
# updates every file with that name and would rewrite the digests the tests assert on.
data=$here/testdata

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
# Everything below runs from here, so even a script that does not guard its body (an older one,
# say) can only change files in the temporary directory, never the repository.
cd "$tmp"
bin=$tmp/bin
stub=$tmp/stub # what the stub curl serves; each test sets it up
export STUB_DIR=$stub STUB_LOG=$tmp/calls.log
mkdir "$bin"
export PATH=$bin:$PATH # the stubs come first, so nothing below can reach the network

# curl and go stubs. Every call is appended to $STUB_LOG. A call the tests don't expect exits 99.
cat >"$bin/curl" <<'EOF'
#!/bin/bash
echo "curl $*" >>"$STUB_LOG"
url=${!#}
case $url in
https://auth.docker.io/token*)
    if [ -e "$STUB_DIR/unreachable" ]; then
        echo "curl: (7) Failed to connect to auth.docker.io port 443" >&2
        exit 7
    fi
    cat "$STUB_DIR/token.json"
    ;;
https://registry-1.docker.io/v2/library/golang/manifests/*)
    headers=$STUB_DIR/manifest-${url##*/}.headers
    if [ ! -e "$headers" ]; then
        echo "curl: (22) The requested URL returned error: 404" >&2
        exit 22
    fi
    awk '{ printf "%s\r\n", $0 }' "$headers" # real responses end their lines with CRLF
    ;;
https://go.dev/dl/*)
    cat "$STUB_DIR/go-releases.json"
    ;;
*)
    echo "stub curl: unexpected URL $url" >&2
    exit 99
    ;;
esac
EOF
cat >"$bin/go" <<'EOF'
#!/bin/bash
echo "go $*" >>"$STUB_LOG"
case "$1 $2" in
"mod edit") sed -E -i.bak "s/^go .*/go ${3#-go=}/" go.mod && rm go.mod.bak ;;
"mod tidy" | "get "*) ;;
"list -m") echo v0.63.0 ;;
"run golang.org/x/vuln/cmd/govulncheck@latest") cat "$STUB_DIR/govulncheck.jsonl" ;;
*)
    echo "stub go: unexpected command: go $*" >&2
    exit 99
    ;;
esac
EOF
chmod +x "$bin/curl" "$bin/go"

passed=0
failed=0

# check DESCRIPTION COMMAND...: counts the test as passed if COMMAND succeeds.
check() {
    local description=$1
    shift
    if "$@"; then
        passed=$((passed + 1))
        echo "ok   $description"
    else
        failed=$((failed + 1))
        echo "FAIL $description"
    fi
}

not() { ! "$@"; }
logged() { grep -qF -- "$1" "$STUB_LOG"; }
stderr_has() { grep -qF -- "$1" "$tmp/stderr"; }

# What the stub registry serves for golang:1.27.5-alpine. $1 edits the headers, e.g. 's/^etag.*//'.
serve_registry() {
    rm -rf "$stub" "$STUB_LOG"
    mkdir "$stub"
    cp "$data/token.json" "$data/go-releases.json" "$data/govulncheck.jsonl" "$stub/"
    sed -E "${1:-}" "$data/registry-index.headers" >"$stub/manifest-1.27.5-alpine.headers"
}

# Runs "$@" in a subshell with the script's functions defined. Sets $status, $out (stdout) and
# $tmp/stderr, and clears $STUB_LOG first.
call() {
    status=0
    : >"$STUB_LOG"
    out=$( (
        # shellcheck source=/dev/null
        source "$script"
        "$@"
    ) 2>"$tmp/stderr") || status=$?
}

index_digest=sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa

echo "== golang_alpine_digest"

serve_registry ''
call golang_alpine_digest 1.27.5
check "prints the digest of the OCI index" test "$status:$out" = "0:$index_digest"
check "asks for golang:1.27.5-alpine" logged '/v2/library/golang/manifests/1.27.5-alpine'
check "asks for the index media types" logged 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json'

serve_registry 's#application/vnd.oci.image.index.v1\+json#application/vnd.docker.distribution.manifest.list.v2+json#'
call golang_alpine_digest 1.27.5
check "accepts a Docker manifest list" test "$status:$out" = "0:$index_digest"

serve_registry 's/^docker-content-digest/Docker-Content-Digest/'
call golang_alpine_digest 1.27.5
check "reads the header whatever its case" test "$status:$out" = "0:$index_digest"

serve_registry 's#application/vnd.oci.image.index.v1\+json#application/vnd.docker.distribution.manifest.v2+json#'
call golang_alpine_digest 1.27.5
check "fails on a single-platform manifest" test "$status:$out" = "1:"
check "  and says why" stderr_has 'is not a multi-arch image index'

serve_registry '/^docker-content-digest/d'
call golang_alpine_digest 1.27.5
check "fails when the digest header is missing" test "$status:$out" = "1:"
check "  and says why" stderr_has 'no usable digest'

serve_registry 's/^(docker-content-digest:).*/\1 /'
call golang_alpine_digest 1.27.5
check "fails when the digest is empty" test "$status:$out" = "1:"

serve_registry 's/^(docker-content-digest: sha256:)8a75a689.*/\18a75a689/'
call golang_alpine_digest 1.27.5
check "fails when the digest is truncated" test "$status:$out" = "1:"

serve_registry ''
touch "$stub/unreachable"
call golang_alpine_digest 1.27.5
check "fails when Docker Hub is unreachable" test "$status:$out" = "1:"
check "  and says why" stderr_has 'cannot get a Docker Hub token'

serve_registry ''
echo '{"errors":[{"code":"UNAUTHORIZED"}]}' >"$stub/token.json"
call golang_alpine_digest 1.27.5
check "fails when no token comes back" test "$status:$out" = "1:"

serve_registry ''
call golang_alpine_digest 1.27.9
check "fails when the tag does not exist" test "$status:$out" = "1:"
check "  and says why" stderr_has 'cannot look up golang:1.27.9-alpine'

# shellcheck disable=SC2016 # '$(id)' must stay a literal
for bad in '' latest '1.27.5/../x' '1.27.5 ' '$(id)'; do
    call golang_alpine_digest "$bad"
    check "rejects the version '$bad' without a lookup" test "$status:$(wc -l <"$STUB_LOG" | tr -d ' ')" = "1:0"
done

echo "== set_dockerfile_golang_image"

work=$tmp/work
rm -rf "$work"
mkdir "$work"
cd "$work"
cp "$data/golang-stage.fixture" Dockerfile
call set_dockerfile_golang_image 1.27.5 "$index_digest"
check "succeeds" test "$status" = 0
check "writes tag and digest in the format Renovate writes" test "$(head -n 1 Dockerfile)" = "FROM golang:1.27.5-alpine@$index_digest AS build-env"
check "touches no other line" test "$(diff <(tail -n +2 "$data/golang-stage.fixture") <(tail -n +2 Dockerfile) | wc -l)" -eq 0
check "leaves no .bak file" test ! -e Dockerfile.bak
check "prints the change for the PR description" test "$out" = "- Dockerfile golang image golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 -> golang:1.27.5-alpine@$index_digest"

cp Dockerfile after-first-run
call set_dockerfile_golang_image 1.27.5 "$index_digest"
check "does nothing the second time" test "$status:$out" = "0:"
check "  and leaves the file alone" cmp -s Dockerfile after-first-run

sed -i.bak '1s/@sha256:[0-9a-f]*//' Dockerfile && rm Dockerfile.bak
call set_dockerfile_golang_image 1.27.5 "$index_digest"
check "adds the digest to a tag-only line" test "$(head -n 1 Dockerfile)" = "FROM golang:1.27.5-alpine@$index_digest AS build-env"

cp "$data/golang-stage.fixture" Dockerfile
call set_dockerfile_golang_image 1.27.5 sha256:abc
check "refuses a bad digest" test "$status" = 1
check "  and leaves the file alone" cmp -s Dockerfile "$data/golang-stage.fixture"

call set_dockerfile_golang_image '1.27.5/x' "$index_digest"
check "refuses a bad version" test "$status" = 1

grep -v '^FROM golang:' "$data/golang-stage.fixture" >Dockerfile
cp Dockerfile without-golang
call set_dockerfile_golang_image 1.27.5 "$index_digest"
check "fails when no golang FROM line exists" test "$status" = 1
check "  and leaves the file alone" cmp -s Dockerfile without-golang
cd "$tmp"

echo "== the whole script, in a temporary module"

# A module at Go 1.27.4 whose Dockerfile is pinned to the 1.27.4 image, and a go.dev list whose
# newest stable release is 1.27.5. $1 is the Go version in go.mod.
new_module() {
    rm -rf "$work"
    mkdir "$work"
    printf 'module example.com/test\n\ngo %s\n' "$1" >"$work/go.mod"
    cp "$data/golang-stage.fixture" "$work/Dockerfile"
    cp "$work/go.mod" "$work/go.mod.before"
    cp "$work/Dockerfile" "$work/Dockerfile.before"
}

# Runs the script in $work as the workflow does. Sets $status, $out and $tmp/stderr.
run_script() {
    status=0
    : >"$STUB_LOG"
    out=$( (
        cd "$work"
        "$script"
    ) 2>"$tmp/stderr") || status=$?
}

serve_registry ''
new_module 1.27.4
run_script
check "succeeds when everything answers" test "$status" = 0
check "go.mod moves to 1.27.5" grep -qx 'go 1.27.5' "$work/go.mod"
check "the Dockerfile moves to 1.27.5 and its digest in the same run" test "$(head -n 1 "$work/Dockerfile")" = "FROM golang:1.27.5-alpine@$index_digest AS build-env"
check "the PR description lists the Go change" grep -qxF -- '- Go 1.27.4 -> 1.27.5' <<<"$out"
check "the PR description lists the image change" grep -qF -- "-> golang:1.27.5-alpine@$index_digest" <<<"$out"
check "the PR description lists the module change" grep -qxF -- '- golang.org/x/net v0.63.0 -> v0.64.0' <<<"$out"
check "the module fix still runs" logged 'go get golang.org/x/net@v0.64.0'
check "go mod tidy still runs" logged 'go mod tidy'

for failure in unreachable empty-digest; do
    serve_registry ''
    if [ "$failure" = unreachable ]; then
        touch "$stub/unreachable"
    else
        sed -E -i.bak 's/^(docker-content-digest:).*/\1 /' "$stub/manifest-1.27.5-alpine.headers"
    fi
    new_module 1.27.4
    run_script
    check "$failure: exits non-zero" test "$status" -ne 0
    check "$failure: leaves the Dockerfile as it was" cmp -s "$work/Dockerfile" "$work/Dockerfile.before"
    check "$failure: leaves go.mod as it was" cmp -s "$work/go.mod" "$work/go.mod.before"
    check "$failure: prints nothing for the PR description" test -z "$out"
    check "$failure: runs no go command" not grep -q '^go ' "$STUB_LOG"
    check "$failure: says what failed" stderr_has 'golang:1.27.5-alpine'
done

serve_registry ''
cp "$stub/manifest-1.27.5-alpine.headers" "$stub/manifest-1.27.4-alpine.headers"
sed -i.bak 's/8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa/70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280/g' "$stub/manifest-1.27.4-alpine.headers"
new_module 1.27.5
sed -i.bak '1s/1\.27\.4/1.27.5/; 1s/sha256:[0-9a-f]*/'"$index_digest"'/' "$work/Dockerfile"
cp "$work/Dockerfile" "$work/Dockerfile.before"
: >"$stub/govulncheck.jsonl"
run_script
check "no change when go.mod and the Dockerfile are already current" test "$status:$out" = "0:"
check "  the Dockerfile is untouched" cmp -s "$work/Dockerfile" "$work/Dockerfile.before"
check "  go.mod is untouched" cmp -s "$work/go.mod" "$work/go.mod.before"

echo
echo "$passed passed, $failed failed"
[ "$failed" -eq 0 ]

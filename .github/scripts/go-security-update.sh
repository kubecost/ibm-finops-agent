#!/bin/bash
set -euo pipefail

# Applies Go security fixes to the Go module in the current directory, and keeps the Dockerfile's
# golang image (tag and digest) equal to the go.mod version.
# Prints each change as a markdown list item, which the workflow uses as the PR description.
# Needs network access to go.dev, Docker Hub and the Go module proxy.

# Prints the Go version in go.mod, e.g. "1.27.3".
go_mod_version() {
    awk '$1 == "go" { print $2 }' go.mod
}

# Succeeds if version $1 is older than version $2, e.g. is_older v0.59.0 v0.60.0.
is_older() {
    [ "$1" != "$2" ] && [ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -n 1)" = "$1" ]
}

# Prints the value of HTTP header $1 from the response headers on stdin. Header names are
# case-insensitive, and HTTP/2 sends them in lower case.
header_value() {
    awk -v name="$1" '
        { i = index($0, ":") }
        i > 0 && tolower(substr($0, 1, i - 1)) == name {
            value = substr($0, i + 1)
            gsub(/^[ \t]+|[ \t]+$/, "", value)
            print value
        }'
}

# Prints the digest of the multi-arch image index behind golang:$1-alpine on Docker Hub, e.g.
# "sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa". The index digest is
# the one Renovate pins (docker:pinDigests, see .whitesource) and the one that lets the amd64,
# arm64 and s390x image builds each pick their own platform.
# Fails, with the reason on stderr, if Docker Hub can't answer or the tag is not a multi-arch index.
# (Every failure is checked by hand: set -e does not reach into $(...), so it can't be relied on here.)
golang_alpine_digest() {
    local version=$1 tag token headers digest media_type
    local version_re='^[0-9]+\.[0-9]+[0-9a-z.]*$' digest_re='^sha256:[0-9a-f]{64}$'

    if ! [[ $version =~ $version_re ]]; then
        echo "unexpected Go version '$version'" >&2
        return 1
    fi
    tag="$version-alpine"

    # Docker Hub hands out anonymous tokens for pulling public images.
    token=$(curl -fsS --retry 3 --max-time 30 \
        'https://auth.docker.io/token?service=registry.docker.io&scope=repository:library/golang:pull' |
        jq -er '.token // .access_token') || {
        echo "cannot get a Docker Hub token to look up golang:$tag" >&2
        return 1
    }

    # A HEAD request returns the headers of a GET without the body. Because the Accept header names
    # only the index types, the registry answers with the index itself, and Docker-Content-Digest
    # is its digest. (Without them it could answer with the manifest of a single platform.)
    headers=$(curl -fsSI --retry 3 --max-time 30 \
        -H "Authorization: Bearer $token" \
        -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json' \
        "https://registry-1.docker.io/v2/library/golang/manifests/$tag" | tr -d '\r') || {
        echo "cannot look up golang:$tag on Docker Hub" >&2
        return 1
    }

    media_type=$(printf '%s\n' "$headers" | header_value content-type)
    media_type=${media_type%%;*}
    case $media_type in
    application/vnd.oci.image.index.v1+json | application/vnd.docker.distribution.manifest.list.v2+json) ;;
    *)
        echo "golang:$tag is not a multi-arch image index (Content-Type '$media_type')" >&2
        return 1
        ;;
    esac

    digest=$(printf '%s\n' "$headers" | header_value docker-content-digest)
    if ! [[ $digest =~ $digest_re ]]; then
        echo "Docker Hub sent no usable digest for golang:$tag (Docker-Content-Digest '$digest')" >&2
        return 1
    fi
    echo "$digest"
}

# Points the Dockerfile's golang image at golang:$1-alpine, pinned to digest $2, and prints the
# change as a markdown list item. Only the image reference is rewritten; the rest of the FROM
# line (" AS build-env") stays. That is the line Renovate writes, so the two never disagree.
# Fails, leaving the Dockerfile as it was, if the arguments are not a Go version and a digest, or
# if the Dockerfile has no golang FROM line to update.
set_dockerfile_golang_image() {
    local new="golang:$1-alpine@$2" old
    local new_re='^golang:[0-9]+\.[0-9]+[0-9a-z.]*-alpine@sha256:[0-9a-f]{64}$'

    if ! [[ $new =~ $new_re ]]; then
        echo "refusing to write '$new' into the Dockerfile" >&2
        return 1
    fi
    old=$(awk '/^FROM golang:/ { print $2; exit }' Dockerfile)
    if [ -z "$old" ]; then
        echo "the Dockerfile has no 'FROM golang:' line to update" >&2
        return 1
    fi

    # (-i.bak works with both GNU and macOS sed.)
    sed -E -i.bak "s/^FROM golang:[^ @]*-alpine(@sha256:[0-9a-f]+)?/FROM $new/" Dockerfile
    rm Dockerfile.bak

    if [ "$old" != "$new" ]; then
        echo "- Dockerfile golang image $old -> $new"
    fi
}

# Sourcing this file (the tests do) defines the functions above without running the update below.
if [ "${BASH_SOURCE[0]}" != "$0" ]; then
    return 0
fi

# 1. Upgrade Go. Standard library vulnerabilities are fixed by new Go releases.

current_go=$(go_mod_version)

# The newest stable Go release, e.g. "1.27.3".
latest_go=$(curl -fsSL 'https://go.dev/dl/?mode=json&include=all' |
    jq -r '.[] | select(.stable) | .version | ltrimstr("go")' |
    sort -V | tail -n 1)

new_go=$current_go
if is_older "$current_go" "$latest_go"; then
    new_go=$latest_go
fi

# The Dockerfile's golang image builds the agent, so keep it equal to go.mod. Docker builds from
# the digest when the FROM line has one, so the tag and the digest must change together. Look the
# digest up before editing anything: if Docker Hub can't answer, the script stops with go.mod and
# the Dockerfile untouched, instead of leaving them on different Go versions.
image_digest=$(golang_alpine_digest "$new_go")

if [ "$new_go" != "$current_go" ]; then
    # The go line in go.mod sets the Go version the module builds with.
    go mod edit -go="$new_go"
    echo "- Go $current_go -> $new_go"
fi
set_dockerfile_golang_image "$new_go" "$image_digest"

# 2. Upgrade vulnerable modules.

# govulncheck checks the standard library of the Go that runs it, so run it on the go.mod version.
GOTOOLCHAIN="go$(go_mod_version)"
export GOTOOLCHAIN

# For each vulnerability our code calls, print "<module> <fixed_version>",
# e.g. "golang.org/x/net v0.60.0". The standard library is skipped: the Go upgrade above fixes it.
# (Unpinned on purpose: the vulnerability database is always live anyway, and only the latest
# govulncheck is guaranteed to support the newest Go release, which this step may have just
# moved go.mod to. Its output only feeds a pull request that CI and a reviewer check. The check
# in pr.yaml, which gates merges, pins its govulncheck version instead.)
go run golang.org/x/vuln/cmd/govulncheck@latest -format json ./... |
    jq -r '.finding // empty
        | select(.trace[0].function and .trace[0].module != "stdlib" and .fixed_version)
        | "\(.trace[0].module) \(.fixed_version)"' |
    sort --unique --reverse --version-sort | # highest fix first, so lower fixes for the same module are skipped
    while read -r module fixed_version; do
        current=$(go list -m -f '{{.Version}}' "$module")
        # An earlier go get may already have upgraded this module past the fix. Skip it so we never downgrade.
        if is_older "$current" "$fixed_version"; then
            go get "$module@$fixed_version"
            echo "- $module $current -> $fixed_version"
        fi
    done

# go get leaves stale go.sum entries and can misplace requirements between the direct and
# indirect blocks; tidy cleans both up so the PR matches what a developer would commit.
go mod tidy

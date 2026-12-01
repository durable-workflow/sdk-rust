#!/usr/bin/env bash
set -euo pipefail

# Publishes the durable-workflow-laravel companion crate from an immutable tag.
# The phases mirror publish-rust-sdk.sh, so the publication credential never
# shares a job with crate code:
#   gate      (no credential): require CI's target branch qualification at the
#             tagged commit, reproduce the package with Cargo's full verify
#             build, and record whether the version is absent from crates.io.
#   preflight (publish job, before minting): reproduce the package with
#             --no-verify and require it to equal the gate's .crate.
#   publish   (publish job, only phase with the credential): cargo publish
#             --locked --no-verify. No build or test runs.
#   verify    (no credential): require crates.io's checksum, the downloaded
#             archive and the tag to match the gate, then build a fresh
#             consumer of the exact published version.
# Run it from the root of the tagged checkout.
phase="${1:-}"
case "$phase" in
    gate | preflight | publish | verify) ;;
    *)
        printf 'usage: %s gate|preflight|publish|verify\n' "$0" >&2
        exit 2
        ;;
esac
if [[ "$phase" == "publish" ]]; then
    if [[ -z "${CARGO_REGISTRY_TOKEN:-}" ]]; then
        printf 'the publish phase requires CARGO_REGISTRY_TOKEN\n' >&2
        exit 1
    fi
elif [[ -n "${CARGO_REGISTRY_TOKEN:-}${CARGO_REGISTRIES_CRATES_IO_TOKEN:-}" ]]; then
    printf 'the %s phase must not see a crates.io publication credential\n' "$phase" >&2
    exit 1
fi

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=crates-io-publish-lib.sh
source "$script_dir/crates-io-publish-lib.sh"

crate_name="durable-workflow-laravel"
manifest_path="integrations/laravel/Cargo.toml"
release_tag="${RELEASE_TAG:?RELEASE_TAG is required}"
release_commit="${RELEASE_COMMIT:?RELEASE_COMMIT is required}"
user_agent="durable-workflow-sdk-rust-release (https://github.com/durable-workflow/sdk-rust)"

for command in cargo curl git jq sha256sum; do
    if ! command -v "$command" >/dev/null 2>&1; then
        printf 'required command not found: %s\n' "$command" >&2
        exit 1
    fi
done
if [[ ! -f "$manifest_path" || -L "$manifest_path" ]]; then
    printf '%s must be a regular file in the release checkout\n' "$manifest_path" >&2
    exit 1
fi
if [[ "$(git rev-parse HEAD)" != "$release_commit" ]]; then
    printf 'checkout is not the release commit %s\n' "$release_commit" >&2
    exit 1
fi
if [[ -n "$(git status --porcelain --untracked-files=all)" ]]; then
    printf 'the release checkout must be clean\n' >&2
    exit 1
fi

metadata="$(cargo metadata --locked --no-deps --format-version 1 --manifest-path "$manifest_path")"
package_name="$(jq -er '.packages[0].name' <<<"$metadata")"
version="$(jq -er '.packages[0].version' <<<"$metadata")"
publish_registries="$(jq -c '.packages[0].publish' <<<"$metadata")"
if [[ "$package_name" != "$crate_name" ]]; then
    printf 'expected package %s, found %s\n' "$crate_name" "$package_name" >&2
    exit 1
fi
if [[ "$release_tag" != "${crate_name}-${version}" ]]; then
    printf 'release tag %s does not name %s %s\n' "$release_tag" "$crate_name" "$version" >&2
    exit 1
fi
if [[ "$publish_registries" == "[]" ]]; then
    printf '%s %s is marked publish = false\n' "$crate_name" "$version" >&2
    exit 1
fi

crate_file="integrations/laravel/target/package/${crate_name}-${version}.crate"
version_api="https://crates.io/api/v1/crates/${crate_name}/${version}"
version_response="$(mktemp)"
trap 'rm -f "$version_response"' EXIT

version_status() {
    crates_io_version_lookup "$version_api" "$version_response" "$user_agent"
}

digest() {
    local observed
    observed="$(sha256sum "$1")"
    printf '%s\n' "${observed%% *}"
}

output() {
    if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
        printf '%s=%s\n' "$1" "$2" >> "$GITHUB_OUTPUT"
    fi
    printf '%s=%s\n' "$1" "$2"
}

require_gated_package() {
    local gated="${LARAVEL_GATED_PACKAGE_FILE:?LARAVEL_GATED_PACKAGE_FILE is required}"
    local expected="${LARAVEL_GATED_SHA256:?LARAVEL_GATED_SHA256 is required}"
    if [[ ! "$expected" =~ ^[0-9a-f]{64}$ ]]; then
        printf 'gated package digest is not a SHA-256 digest\n' >&2
        exit 1
    fi
    # The artifact digest from the upload and the gate's own .crate digest must agree.
    if [[ "${LARAVEL_GATED_CRATE_SHA256:?LARAVEL_GATED_CRATE_SHA256 is required}" != "$expected" ]]; then
        printf 'the gated artifact digest differs from the gated .crate digest\n' >&2
        exit 1
    fi
    if [[ ! -f "$gated" || -L "$gated" || "$(digest "$gated")" != "$expected" ]]; then
        printf 'gated package does not match its recorded digest\n' >&2
        exit 1
    fi
    if [[ "$(cargo --version)" != "${LARAVEL_GATED_CARGO_VERSION:?LARAVEL_GATED_CARGO_VERSION is required}" ]]; then
        printf 'cargo %s differs from the gate'"'"'s %s\n' "$(cargo --version)" "$LARAVEL_GATED_CARGO_VERSION" >&2
        exit 1
    fi
}

case "$phase" in
    gate)
        repository="${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is required}"
        qualification="$(gh api \
            "repos/${repository}/commits/${release_commit}/check-runs?check_name=Target%20branch%20qualification" \
            --jq '[.check_runs[] | select(.app.slug == "github-actions" and .conclusion == "success")] | length')"
        if [[ "$qualification" == "0" ]]; then
            printf 'CI target branch qualification has not passed at %s\n' "$release_commit" >&2
            exit 1
        fi
        cargo package --locked --manifest-path "$manifest_path"
        crate_sha256="$(digest "$crate_file")"
        status="$(version_status)"
        case "$status" in
            404) publish_required=true ;;
            200) publish_required=false ;;
            *)
                printf 'crates.io version lookup returned HTTP %s\n' "$status" >&2
                exit 1
                ;;
        esac
        cp "$crate_file" "${LARAVEL_GATED_PACKAGE_FILE:?LARAVEL_GATED_PACKAGE_FILE is required}"
        output crate_sha256 "$crate_sha256"
        output cargo_version "$(cargo --version)"
        output publish_required "$publish_required"
        ;;
    preflight)
        require_gated_package
        cargo package --locked --no-verify --manifest-path "$manifest_path"
        if [[ "$(digest "$crate_file")" != "$LARAVEL_GATED_SHA256" ]]; then
            printf 'the reproduced package differs from the gated package\n' >&2
            exit 1
        fi
        status="$(version_status)"
        if [[ "$status" != "404" ]]; then
            printf '%s %s is no longer absent from crates.io (HTTP %s)\n' "$crate_name" "$version" "$status" >&2
            exit 1
        fi
        ;;
    publish)
        status="$(version_status)"
        if [[ "$status" != "404" ]]; then
            printf '%s %s is no longer absent from crates.io (HTTP %s)\n' "$crate_name" "$version" "$status" >&2
            exit 1
        fi
        cargo publish --locked --no-verify --manifest-path "$manifest_path" --registry crates-io
        ;;
    verify)
        expected="${LARAVEL_GATED_SHA256:?LARAVEL_GATED_SHA256 is required}"
        for attempt in $(seq 1 30); do
            status="$(version_status)"
            [[ "$status" == "200" ]] && break
            if ((attempt == 30)); then
                printf '%s %s is not visible on crates.io (HTTP %s)\n' "$crate_name" "$version" "$status" >&2
                exit 1
            fi
            sleep 10
        done
        registry_sha256="$(jq -er '.version.checksum' "$version_response")"
        if [[ "$registry_sha256" != "$expected" ]]; then
            printf 'crates.io checksum %s differs from the gated package %s\n' "$registry_sha256" "$expected" >&2
            exit 1
        fi
        download="$(mktemp)"
        crates_io_request --silent --show-error --fail --location \
            --header "User-Agent: ${user_agent}" --output "$download" \
            "https://static.crates.io/crates/${crate_name}/${crate_name}-${version}.crate"
        if [[ "$(digest "$download")" != "$expected" ]]; then
            printf 'the downloaded archive differs from the gated package\n' >&2
            exit 1
        fi
        rm -f "$download"
        remote_commit="$(git ls-remote origin "refs/tags/${release_tag}^{}" | cut -f1)"
        if [[ -z "$remote_commit" ]]; then
            remote_commit="$(git ls-remote origin "refs/tags/${release_tag}" | cut -f1)"
        fi
        if [[ "$remote_commit" != "$release_commit" ]]; then
            printf 'tag %s on origin resolves to %s, not %s\n' "$release_tag" "$remote_commit" "$release_commit" >&2
            exit 1
        fi
        consumer="$(mktemp -d)"
        (
            cd "$consumer"
            cargo new --quiet --vcs none fresh-consumer
            cd fresh-consumer
            cargo add --quiet "${crate_name}@=${version}"
            cat > src/main.rs <<'RUST'
use durable_workflow_laravel::{DurableWorkflowServiceProvider, StartOptions};

fn main() {
    let _provider = DurableWorkflowServiceProvider::new();
    let _options = StartOptions::new().id("fresh-consumer");
}
RUST
            cargo build --quiet
            cargo tree --quiet --depth 1 --prefix none | grep -F "${crate_name} v${version}"
        )
        rm -rf "$consumer"
        printf 'verified %s %s: crates.io checksum, archive, tag and fresh consumer\n' "$crate_name" "$version"
        ;;
esac

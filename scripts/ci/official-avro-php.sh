#!/usr/bin/env bash
set -euo pipefail
umask 077

root="$(cd "$(dirname "$(realpath -- "$0")")/../.." && pwd -P)"
project="$root/scripts/ci/official-avro-consumers"
image=docker.io/library/php:8.3.37-cli-bookworm@sha256:ab657f49471efd8ec265ce14ee20a855e19aee3f3ed3c55910528dab9fa3ffd8
composer_sha256=7a2d379d5b8ffdaa028580ef26494c36d2feef4b178d3dd1473a4dbc5e17c8d6
unzip_package_sha256=1c27c879f4f7f056499c5393d422fd6c77ff6fbfa450c3f91f2f205ca788cc36
unzip_sha256=fa4b862a50784b6630259e50d5c4fd85d59006aa2190b23e840d2747e46f0484
guard_sha256=d7eea290e04e4eef382cc977584a736b1781b18994c5f462f600c0c47e8c5371

check_hash() {
    printf '%s  %s\n' "$1" "$2" | sha256sum --check --strict
}

download() {
    curl --fail --silent --show-error --proto '=https' --connect-timeout 8 --max-time 45 "$1" -o "$2"
    check_hash "$3" "$2"
}

if [[ "${0##*/}" == official-avro-php.sh ]]; then
    [[ "$#" == 1 && "$1" == setup ]]
    state="$(mktemp -d "${RUNNER_TEMP:?}/official-avro-php.XXXXXX")"
    mkdir -p "$state/tools" "$state/bin" "$state/data/home" "$state/data/cache" "$state/data/tmp"
    download https://getcomposer.org/download/2.10.3/composer.phar "$state/tools/composer.phar" "$composer_sha256"
    download https://security.debian.org/debian-security/pool/updates/main/u/unzip/unzip_6.0-28+deb12u1_amd64.deb \
        "$state/unzip.deb" "$unzip_package_sha256"
    dpkg-deb --extract "$state/unzip.deb" "$state/debian"
    install -m 0555 "$state/debian/usr/bin/unzip" "$state/tools/unzip"
    check_hash "$unzip_sha256" "$state/tools/unzip"
    test -f "$project/composer.lock"
    test ! -L "$project/vendor"
    mkdir -p "$project/vendor"
    ln -s "$root/scripts/ci/official-avro-php.sh" "$state/bin/php"
    ln -s "$root/scripts/ci/official-avro-php.sh" "$state/bin/composer"
    docker image inspect "$image" >/dev/null 2>&1 || docker pull --platform linux/amd64 "$image"
    {
        printf 'OFFICIAL_AVRO_PHP_STATE=%s\n' "$state"
        printf 'COMPOSER_HOME=%s/data/home\n' "$state"
        printf 'COMPOSER_CACHE_DIR=%s/data/cache\n' "$state"
        printf 'TMPDIR=%s/data/tmp\n' "$state"
    } >> "${GITHUB_ENV:?}"
    printf '%s\n' "$state/bin" >> "${GITHUB_PATH:?}"
    exit
fi

state="${OFFICIAL_AVRO_PHP_STATE:?}"
check_hash "$composer_sha256" "$state/tools/composer.phar" >/dev/null
check_hash "$unzip_sha256" "$state/tools/unzip" >/dev/null
bundle="${COMPOSER_CAFILE:?The verified Composer trust bundle is required}"
roots="${COMPOSER_CAPATH:?The verified empty trust-root directory is required}"
: "${DW_CI_CA_SHA256:?The verified Composer trust digest is required}"
program="${0##*/}"
network=none
mounts=()
case "$program" in
    composer)
        [[ "$(pwd -P)" == "$project" && "$#" -eq 4 ]]
        [[ "$1" == install && "$2" == --no-interaction && "$3" == --no-progress && "$4" == --prefer-dist ]]
        network=bridge
        mounts+=(--mount "type=bind,src=$project/vendor,dst=$project/vendor")
        set -- /tools/composer.phar "$@"
        ;;
    php)
        if [[ -n "${GITHUB_ACTION_PATH:-}" && "${1:-}" == "$GITHUB_ACTION_PATH/verify.php" ]]; then
            [[ "$#" -eq 3 && "$2" == "$state/bin/composer" && "$3" == scripts/ci/official-avro-consumers ]]
            check_hash "$guard_sha256" "$1" >/dev/null
            mounts+=(--mount "type=bind,src=$1,dst=/verify-composer.php,readonly")
            set -- /verify-composer.php /tools/composer.phar "$3"
        else
            [[ "$#" -eq 4 && "$1" == "$project/consume.php" && "$2" == "$project/vendor/autoload.php" &&
                "$3" == "$state/data/tmp/"* && -f "$3" && "$4" == "$root/schema/durable_workflow.protocol.Value.v1.avsc" ]]
        fi
        ;;
    *) echo 'Invoke this launcher as php or composer.' >&2; exit 2 ;;
esac

trust=()
for variable in DW_CI_CA_SHA256 SSL_CERT_FILE CURL_CA_BUNDLE GIT_SSL_CAINFO COMPOSER_CAFILE \
    SSL_CERT_DIR GIT_SSL_CAPATH COMPOSER_CAPATH REQUESTS_CA_BUNDLE PIP_CERT; do
    if [[ -v "$variable" ]]; then
        trust+=(--env "$variable")
    fi
done

exec docker run --rm --init --pull never --platform linux/amd64 --read-only --tmpfs /tmp:rw,nosuid,nodev,size=64m \
    --name "${OFFICIAL_AVRO_CONTAINER_PREFIX:-sdk-rust-official-avro}-$program-$BASHPID" \
    --cpus 1 --memory 512m --pids-limit 96 --network "$network" --cap-drop ALL \
    --security-opt no-new-privileges --user "$(id -u):$(id -g)" \
    --mount "type=bind,src=$root,dst=$root,readonly" \
    --mount "type=bind,src=$state/tools,dst=/tools,readonly" \
    --mount "type=bind,src=$state/data,dst=$state/data" \
    --mount "type=bind,src=$bundle,dst=$bundle,readonly" \
    --mount "type=bind,src=$roots,dst=$roots,readonly" \
    --env PHPRC=/usr/local/etc/php/php.ini-production \
    --env PATH=/tools:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    --env "HOME=$COMPOSER_HOME" --env COMPOSER_HOME --env COMPOSER_CACHE_DIR --env TMPDIR \
    --workdir "$(pwd -P)" "${trust[@]}" "${mounts[@]}" --entrypoint php "$image" "$@"

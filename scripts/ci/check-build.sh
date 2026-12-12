#!/usr/bin/env bash
# Run from the prepared source tree on the Jenkins build agent.
set -euo pipefail

maven_image=maven:3.9.12-eclipse-temurin-25@sha256:4f82a03a7d6679281952d628131299b1be88d7030a49c6a2b7d2ba2642e44e3e
coverage_checker="${BASH_SOURCE[0]%/*}/../../testing/jasdb-coverage/check.py"
image_tag="jasdb:${BUILD_TAG:?}"
container_id=
mkdir -p .ci-home

cleanup() {
    if [[ -n "$container_id" ]]; then
        docker rm -fv "$container_id" >/dev/null
    fi
    docker image rm "$image_tag" >/dev/null 2>&1 || true
    rm -rf .ci-home
}
trap cleanup EXIT

limits=(
    --rm --user "$(id -u):$(id -g)" --cpus=2 --memory=4g --memory-swap=4g
    --read-only --cap-drop=ALL --security-opt=no-new-privileges --pids-limit=1024
    --tmpfs /tmp:rw,nosuid,nodev,size=512m
)
maven() {
    docker run "${limits[@]}" \
        --mount "type=bind,src=$PWD,dst=/workspace" \
        --mount "type=bind,src=$PWD/.git,dst=/workspace/.git,readonly" \
        --mount "type=bind,src=$PWD/.ci-home,dst=/agent-home" \
        --env HOME=/agent-home --env MAVEN_CONFIG=/agent-home/.m2 \
        --env 'MAVEN_OPTS=-Xmx512m -Duser.home=/agent-home -XX:ActiveProcessorCount=2' \
        --workdir /workspace --entrypoint mvn "$maven_image" \
        -B -ntp -Dmaven.repo.local=/agent-home/.m2/repository "$@"
}

status=0
docker run "${limits[@]}" --env HOME=/tmp \
    --mount "type=bind,src=$PWD/jasdb_console,dst=/console" \
    --workdir /console node:22-bookworm-slim sh -ec 'npm ci && npm test && npm audit' || status=1

maven -Pcoverage clean install
python3 -I "$coverage_checker" testing/jasdb-coverage/target/site/jacoco-aggregate/jacoco.xml || status=1
maven org.owasp:dependency-check-maven:13.0.0:aggregate -DfailBuildOnCVSS=7 || status=1

docker build --pull -t "$image_tag" .
container_id=$(docker run -d --cpus=2 --memory=4g --memory-swap=4g --pids-limit=1024 \
    --cap-drop=ALL --security-opt=no-new-privileges -p 127.0.0.1::7050 "$image_tag")
address=$(docker port "$container_id" 7050/tcp)
curl --fail --silent --show-error --retry 30 --retry-connrefused --retry-delay 1 "http://$address/Instances" >/dev/null
docker exec "$container_id" sh -ec 'test "$(id -u)" = 10001 && test -w "$JASDB_HOME"'
exit "$status"

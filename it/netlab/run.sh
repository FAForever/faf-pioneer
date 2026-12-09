#!/usr/bin/env bash
# Runs the network lab tests (it/netlab*.go, build tags integration+netlab) in a privileged Linux container, where the
# lab may build namespaces, NAT and netem. Arguments go to `go test`; the default runs every lab test:
#
#   it/netlab/run.sh                              # all of TestLab*
#   it/netlab/run.sh -run 'TestLabOutage/40s'     # one scenario
#
# The checkout is mounted read-only and copied inside, so the container's build never touches yours. The run
# directories (it/.runs layout) and go-test.log land in it/.netlab/ (NETLAB_OUT).
#
# The icebreaker stack of it/compose.yaml must run (or is started here); the container joins its network
# (NETLAB_NETWORK, default pioneer-it_default) and talks to faf-icebreaker:8080 directly. PIONEER_IT_API_ROOT
# overrides that, e.g. http://host.containers.internal:18080 with NETLAB_NETWORK=podman.
#
# Environment: PIONEER_IT_CONTAINER_CLI (podman by default, docker works too), NETLAB_OUT, NETLAB_NETWORK,
# PIONEER_IT_API_ROOT, NETLAB_CONTAINER_ARGS (extra `run` arguments, e.g. "--cpus=2"); passed into the container:
# PIONEER_IT_KNOWN_ISSUES, PIONEER_IT_LOG_LEVEL, PIONEER_IT_LAB_REPEAT, PIONEER_IT_LAB_CAPTURE.
set -euo pipefail

repo="$(cd "$(dirname "$0")/../.." && pwd)"
cli="${PIONEER_IT_CONTAINER_CLI:-podman}"
image="faf-pioneer-netlab"
out="${NETLAB_OUT:-$repo/it/.netlab}"
network="${NETLAB_NETWORK:-pioneer-it_default}"
api_root="${PIONEER_IT_API_ROOT:-http://faf-icebreaker:8080}"

"$cli" build --file "$repo/it/netlab/Containerfile" --tag "$image" "$repo/it/netlab"
mkdir -p "$out"

if [ "$network" = "pioneer-it_default" ] && ! "$cli" network inspect "$network" > /dev/null 2>&1; then
    echo "Starting the icebreaker stack (it/compose.yaml)"
    "$cli" compose -f "$repo/it/compose.yaml" up -d --wait mariadb rabbitmq faf-icebreaker eturnal
fi
if [ "$network" = "pioneer-it_default" ]; then
    # Registers the TURN server with the icebreaker (idempotent): the lab's coturn uses its shared secret.
    "$cli" compose -f "$repo/it/compose.yaml" run --rm turn-server-entry > /dev/null
fi

read -r -a extra_args <<< "${NETLAB_CONTAINER_ARGS:-}"
# Go's module and build caches live in volumes, so only the first run downloads and compiles everything.
# The entrypoint runs from a copy: the checkout is mounted live, and bash reads a script as it goes.
exec "$cli" run --rm --privileged --pids-limit=-1 --network "$network" ${extra_args[@]+"${extra_args[@]}"} \
    -e PIONEER_IT_NETLAB=1 \
    -e PIONEER_IT_API_ROOT="$api_root" \
    -e PIONEER_IT_RUNS=/out/runs \
    -e PIONEER_IT_KNOWN_ISSUES \
    -e PIONEER_IT_LOG_LEVEL \
    -e PIONEER_IT_LAB_REPEAT \
    -e PIONEER_IT_LAB_CAPTURE \
    --volume "$repo:/src:ro" \
    --volume "faf-pioneer-netlab-gomod:/go/pkg/mod" \
    --volume "faf-pioneer-netlab-gocache:/root/.cache/go-build" \
    --volume "$out:/out" \
    "$image" bash -c 'cp /src/it/netlab/entrypoint.sh /tmp/entrypoint.sh && exec bash /tmp/entrypoint.sh "$@"' \
    entrypoint "$@"

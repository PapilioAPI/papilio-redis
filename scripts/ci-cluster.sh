#!/usr/bin/env bash
set -euo pipefail

image=${1:?Pass a server image.}
cli=${2:?Pass its CLI binary.}
ports=(17379 17380 17381)
containers=()
nodes=()

cleanup() {
    if (( ${#containers[@]} )); then
        docker stop -t 2 "${containers[@]}" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

for port in "${ports[@]}"; do
    container=$(docker run --detach --rm --network host "$image" \
        --port "$port" --bind 127.0.0.1 --cluster-enabled yes \
        --cluster-announce-ip 127.0.0.1 --cluster-announce-port "$port" \
        --cluster-node-timeout 5000 --save '' --appendonly no)
    containers+=("$container")
    nodes+=("127.0.0.1:$port")
    if ! timeout 30 bash -c 'until [[ $(docker exec "$1" "$2" -p "$3" ping 2>/dev/null) == PONG ]]; do sleep 1; done' \
        bash "$container" "$cli" "$port"; then
        docker logs "$container"
        exit 1
    fi
done

docker exec "${containers[0]}" "$cli" --cluster create "${nodes[@]}" --cluster-yes
for port in "${ports[@]}"; do
    if ! timeout 30 bash -c 'until docker exec "$1" "$2" -p "$3" cluster info | grep -q "^cluster_state:ok"; do sleep 1; done' \
        bash "${containers[0]}" "$cli" "$port"; then
        docker exec "${containers[0]}" "$cli" -p "$port" cluster info
        exit 1
    fi
done
export PAPILIO_TEST_REDIS_CLUSTER_URL="redis://${nodes[0]}"
python -m pytest -q tests/test_store.py -k cluster_key_scope

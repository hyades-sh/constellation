#!/bin/bash
# Two real clusters set up with constellation init, token, join and leave (test only): A = k3s-pc, B and the hub = agx15.
# They find each other through a Headscale server, not through this machine. A may run two workers and not more. The
# application is not in B: the agent there installs it when the hub needs it.
#   up https://headscale.example.com   asks for a pre-auth key: --reusable, not --ephemeral
#   down                               saves the logs and deletes everything of ours
set -euo pipefail
cd "$(dirname "$0")/../.."

A=constellation-next
B=constellation-remote
PC=${PC:-pc}   # ssh alias of the machine that runs k3s-pc
LAB=192.168.50.16:30500
NETWORK=tailscale/tailscale:stable
home() { kubectl --context k3s-pc "$@"; }
lab() { kubectl --context agx15 "$@"; }

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
go build -o "$work/cli" ./cmd/constellation
cst() { "$work/cli" "$@"; }

# images HOST TAG ARCH... builds both images there and pushes them to its registry on port 30500
images() {
  local host=$1
  shift
  COPYFILE_DISABLE=1 tar -czf - -C "$work/build" . | ssh "$host" "rm -rf constellation-build && mkdir constellation-build && tar -xzf - -C constellation-build"
  ssh "$host" bash -s "$@" <<'REMOTE'
set -euo pipefail
cd constellation-build
export DOCKER_BUILDKIT=1 BUILDX_NO_DEFAULT_ATTESTATIONS=1
registry=localhost:30500
tag=$1
shift
for image in constellation-agent constellation-testconsumer; do
  file=Dockerfile
  [ "$image" = constellation-agent ] || file=examples/testapp/consumer/Dockerfile
  name=$registry/$image:$tag
  if [ $# = 1 ]; then
    docker build -q --platform "linux/$1" -f "$file" -t "$name" .
    docker push -q "$name"
    continue
  fi
  parts=()
  for arch in "$@"; do
    docker build -q --platform "linux/$arch" -f "$file" -t "$name-$arch" .
    docker push -q "$name-$arch"
    parts+=("$name-$arch")
  done
  docker manifest create --insecure "$name" "${parts[@]}"
  docker manifest push --insecure --purge "$name"
  docker rmi "${parts[@]}" > /dev/null
done
cd .. && rm -rf constellation-build
REMOTE
}

up() {
  url=${1:?usage: $0 up https://headscale.example.com}
  if [ -z "${HEADSCALE_KEY:-}" ]; then
    read -rsp "pre-auth key (not shown): " HEADSCALE_KEY
    echo
  fi
  export HEADSCALE_KEY
  read -r node ip < <(home get nodes -l node-role.kubernetes.io/control-plane \
    -o jsonpath='{.items[0].metadata.name} {.items[0].status.addresses[?(@.type=="InternalIP")].address}{"\n"}')

  tag=$(date +%s)
  mkdir -p "$work/build/bundles/seed1" "$work/build/examples/testapp/consumer"
  cp bundles/seed1/bundle.json "$work/build/bundles/seed1/"
  cp examples/testapp/consumer/{Dockerfile,consumer.py} "$work/build/examples/testapp/consumer/"
  for arch in amd64 arm64; do
    mkdir "$work/build/$arch"
    CGO_ENABLED=0 GOOS=linux GOARCH=$arch go build -ldflags="-s -w" -o "$work/build/$arch/constellation" ./cmd/constellation
  done
  awk '/^COPY constellation / {print "ARG TARGETARCH"; $2 = "${TARGETARCH}/constellation"} {print}' deploy/Dockerfile > "$work/build/Dockerfile"
  images "$PC" "$tag" amd64 arm64
  images agx15 "$tag" arm64
  # Not every node there reaches Docker Hub.
  ssh agx15 "for i in redis:7 $NETWORK; do docker pull -q \$i && docker tag \$i localhost:30500/\$i && docker push -q localhost:30500/\$i || exit 1; done"

  echo "== agx15: init"
  lab delete ns "$B" --ignore-not-found
  cst --context agx15 init --namespace "$B" --headscale "$url" --image "constellation-agent:$tag" --registry "$LAB"
  for c in agx15 k3s-pc; do
    cst --context agx15 token --namespace "$B" --name "$c" --out "$work/$c.token"
  done
  echo "== agx15: join"
  cst --context agx15 join --namespace "$B" --token-file "$work/agx15.token" --image "constellation-agent:$tag" --registry "$LAB" --install-apps
  echo "== k3s-pc: join"
  cst --context k3s-pc join --namespace "$A" --token-file "$work/k3s-pc.token" --image "$ip:30500/constellation-agent:$tag"

  sed -e "s|NODE|$node|" -e "s|IMAGE|$ip:30500/constellation-testconsumer:$tag|" examples/testapp/app.yaml | home -n "$A" apply -f -
  home -n "$A" rollout status deploy/redis --timeout=180s
  home -n "$A" wait pod/feeder --for=condition=Ready --timeout=180s
  # The application reads its batch size from the Redis of its cluster.
  home -n "$A" exec deploy/redis -- redis-cli HSET testapp:control batch_size 5
  lab -n "$B" exec deploy/constellation-redis -- redis-cli HSET "constellation:$A/testconsumer:control" batch_size 5
  sleep 45   # until the hub has decided on complete reports
  lab -n "$B" logs deploy/constellation-hub -c hub
  cst --context agx15 clusters --namespace "$B"
  cst --context agx15 apps --namespace "$B"
}

down() {
  logs=logs/joined_$(date +%Y%m%d-%H%M)
  mkdir -p "$logs"
  home -n "$A" logs deploy/constellation-agent -c agent > "$logs/a_agent.log" || true
  home -n "$A" logs deploy/constellation-agent -c network --tail=300 > "$logs/a_network.log" || true
  home -n "$A" get consumers.constellation.io -o json > "$logs/a_consumers.json" || true
  lab -n "$B" logs deploy/constellation-agent -c agent > "$logs/b_agent.log" || true
  lab -n "$B" logs deploy/constellation-agent -c network --tail=300 > "$logs/b_network.log" || true
  lab -n "$B" logs deploy/constellation-hub -c hub > "$logs/hub.log" || true
  lab -n "$B" get consumers.constellation.io -o json > "$logs/b_consumers.json" || true
  lab -n "$B" get events --sort-by=.lastTimestamp > "$logs/b_events.txt" || true
  cst --context k3s-pc leave --namespace "$A" --wait 2m || cst --context k3s-pc leave --namespace "$A" --force
  cst --context agx15 leave --namespace "$B" --hub --wait 2m || cst --context agx15 leave --namespace "$B" --hub --force
  home delete ns "$A" --ignore-not-found
  home delete -f deploy/cluster-role.yaml -f deploy/consumer-crd.yaml --ignore-not-found
  lab delete ns "$B" --ignore-not-found
  echo "logs in $logs"
}

case "${1:-}" in
  up | down) "$@" ;;
  *) echo "usage: $0 up https://headscale.example.com | down" >&2; exit 2 ;;
esac

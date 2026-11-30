#!/usr/bin/env bash
# Checks the images the Dockerfile builds: each binary is on PATH under its
# own name and is the entrypoint, and /app still runs the same binary.
#
#   image-test.sh <scaler image> <heartbeat image>
set -euo pipefail

scaler=$1 heartbeat=$2
failed=0

fail() {
  echo "FAIL: $*" >&2
  failed=1
}

# same <description> <got> <want> compares two values.
same() {
  if [[ $2 == "$3" ]]; then
    echo "ok: $1 is $2"
  else
    fail "$1 is '$2', want '$3'"
  fi
}

# runs <description> <docker run arguments...> succeeds when the container
# exits zero, and says what it ran either way.
runs() {
  local what=$1 out
  shift
  if out=$(docker run --rm "$@" 2>&1); then
    echo "ok: $what"
  else
    fail "$what: $(tail -n 3 <<<"$out")"
  fi
}

# check <image> <name> <command...>: <command> is how the binary is started
# without its flags failing (status -h, beat -h).
check() {
  local image=$1 name=$2 entrypoint link
  shift 2
  entrypoint=$(docker image inspect -f '{{json .Config.Entrypoint}}' "$image")
  same "$image: the entrypoint" "$entrypoint" "[\"$name\"]"
  runs "$image: $name $* by name" --entrypoint "$name" "$image" "$@"
  runs "$image: $* from the entrypoint" "$image" "$@"
  runs "$image: /app $*" --entrypoint /app "$image" "$@"
  # The image has no shell: read the link from its file system.
  local id
  id=$(docker create "$image")
  link=$(docker export "$id" | tar -tvf - app | awk '{ print $NF }')
  docker rm "$id" >/dev/null
  same "$image: the target of /app" "$link" "/usr/local/bin/$name"
}

check "$scaler" kfklease-scaler status -h
check "$heartbeat" heartbeat beat -h

exit "$failed"

#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "usage: $0 postgres|mysql" >&2
  exit 2
}

[[ "$#" -eq 1 ]] || usage
database=$1
case "$database" in
  postgres)
    image=postgres:17
    mirror=public.ecr.aws/docker/library/postgres:17
    name=panewire-ci-postgres
    port=55432:5432
    health='pg_isready -U postgres'
    version=(psql -U postgres -d panewire -Atc 'SHOW server_version')
    env_args=(-e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=panewire)
    health_retries=10
    ;;
  mysql)
    image=mysql:8.4
    mirror=public.ecr.aws/docker/library/mysql:8.4
    name=panewire-ci-mysql
    port=127.0.0.1:53306:3306
    health='mysqladmin ping -h 127.0.0.1'
    version=(mysql -uroot -Nse 'SELECT VERSION()')
    env_args=(-e MYSQL_ALLOW_EMPTY_PASSWORD=yes -e MYSQL_DATABASE=panewire)
    health_retries=20
    ;;
  *) usage ;;
esac

docker rm -f "$name" >/dev/null 2>&1 || true

served_image=
registry=
for round in 1 2 3; do
  if docker pull "$image" >/dev/null 2>&1; then
    served_image=$image
    registry="Docker Hub"
    break
  fi
  if docker pull "$mirror" >/dev/null 2>&1; then
    served_image=$mirror
    registry="AWS public mirror"
    break
  fi
  if [ "$round" -lt 3 ]; then
    delay=10
    [ "$round" -eq 2 ] && delay=30
    "${CI_DB_SLEEP:-sleep}" "$delay"
  fi
done

if [ -z "$served_image" ]; then
  echo "failed to pull $image from Docker Hub or the AWS public mirror" >&2
  exit 1
fi
echo "pulled $image from $registry"

docker run -d --name "$name" "${env_args[@]}" -p "$port" \
  --health-cmd "$health" --health-interval 5s --health-timeout 5s \
  --health-retries "$health_retries" \
  "$served_image" >/dev/null

for attempt in $(seq 1 50); do
  status=$(docker inspect --format '{{.State.Health.Status}}' "$name" 2>/dev/null || true)
  if [ "$status" = healthy ]; then
    docker exec "$name" "${version[@]}"
    exit 0
  fi
  if [ "$attempt" -lt 50 ]; then
    "${CI_DB_SLEEP:-sleep}" 2
  fi
done

echo "$image did not become healthy within 100 seconds; last container logs:" >&2
docker logs --tail 20 "$name" >&2 || true
exit 1

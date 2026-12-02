#!/usr/bin/env bash
set -euo pipefail
set -a
source /opt/valkyrie/deployment.env
set +a
python3 /opt/valkyrie/configure.py
registry=${TRACKER_IMAGE%%/*}
aws ecr get-login-password --region "$AWS_REGION" | docker login --username AWS --password-stdin "$registry"
docker pull "$TRACKER_IMAGE" & tracker_pull=$!
docker pull "$PROJECTS_IMAGE" & projects_pull=$!
docker pull "$POSTGRES_IMAGE" & postgres_pull=$!
for pid in "$tracker_pull" "$projects_pull" "$postgres_pull"; do wait "$pid"; done
private=/srv/valkyrie/private
common=(--network host --restart unless-stopped --log-driver local --log-opt max-size=10m --log-opt max-file=3 --security-opt no-new-privileges)
for name in tracker control projects postgres projects-postgres; do
    docker container inspect "valkyrie-$name" >/dev/null 2>&1 && docker rm -f "valkyrie-$name"
done
docker run -d "${common[@]}" --name valkyrie-postgres --memory 384m --cpus .25 \
    --env-file "$private/postgres.env" -v /srv/valkyrie/postgres:/var/lib/postgresql/data \
    "$POSTGRES_IMAGE" -c listen_addresses=127.0.0.1 -c max_connections=40 -c shared_buffers=128MB
docker run -d "${common[@]}" --name valkyrie-projects-postgres --memory 256m --cpus .25 \
    --env-file "$private/projects-postgres.env" -e PGPORT=5433 -v /srv/valkyrie/projects-postgres:/var/lib/postgresql/data \
    "$POSTGRES_IMAGE" -c listen_addresses=127.0.0.1 -c max_connections=20 -c shared_buffers=64MB
for name in postgres projects-postgres; do
    for attempt in $(seq 1 120); do
        docker exec "valkyrie-$name" sh -c 'pg_isready -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' && break
        [ "$attempt" -lt 120 ]
        sleep 1
    done
done
docker run --rm --network host --env-file "$private/projects.env" "$PROJECTS_IMAGE" alembic upgrade head
docker run -d "${common[@]}" --name valkyrie-projects --memory 384m --cpus .25 --cap-drop ALL \
    --env-file "$private/projects.env" "$PROJECTS_IMAGE" uvicorn projects.main:app --host 127.0.0.1 --port 8010
runtime=(--network host --env-file "$private/tracker.env" -v /srv/valkyrie:/srv/valkyrie)
docker run --rm "${runtime[@]}" "$TRACKER_IMAGE" alembic upgrade head
docker run -d "${common[@]}" --name valkyrie-control --memory 512m --cpus .25 --cap-drop ALL \
    --env-file "$private/tracker.env" -v /srv/valkyrie:/srv/valkyrie \
    "$TRACKER_IMAGE" uvicorn tracker.executor.control_app:app --host 127.0.0.1 --port 8002
docker run -d "${common[@]}" --name valkyrie-tracker --memory 2048m --cpus 1 --cap-drop ALL \
    --env-file "$private/tracker.env" -v /srv/valkyrie:/srv/valkyrie \
    "$TRACKER_IMAGE" python -m tracker.serve --config "$private/local.yaml"
for port in 8010 8002 8000; do
    for attempt in $(seq 1 120); do
        curl -fsS "http://127.0.0.1:$port/health" && break
        [ "$attempt" -lt 120 ]
        sleep 1
    done
done

#!/usr/bin/env bash
set -euo pipefail
assets_stack=${1:?Pass the customer assets stack name}
release=${2:?Pass a unique immutable release tag}
output=${3:?Pass an output directory outside the repository}
directory=$(cd "$(dirname "$0")" && pwd)
repository=$(cd "$directory/../.." && pwd)
mkdir -p "$output"
aws cloudformation deploy --stack-name "$assets_stack" --template-file "$directory/assets.yaml"
aws cloudformation describe-stacks --stack-name "$assets_stack" --query 'Stacks[0].Outputs' > "$output/assets.json"
value() {
    python3 -c 'import json,sys; print(next(item["OutputValue"] for item in json.load(open(sys.argv[1])) if item["OutputKey"] == sys.argv[2]))' "$output/assets.json" "$1"
}
tracker=$(value TrackerRepository)
projects=$(value ProjectsRepository)
postgres=$(value PostgresRepository)
registry=${tracker%%/*}
aws ecr get-login-password | docker login --username AWS --password-stdin "$registry"
build_tracker() {
    docker build --target server --platform linux/amd64 -t "$tracker:$release-base" -f "$repository/services/tracker/Dockerfile" "$repository"
    docker build --platform linux/amd64 --build-arg "TRACKER_IMAGE=$tracker:$release-base" -t "$tracker:$release" -f "$repository/internal/valkyrie-sandboxes/docker/tracker.Dockerfile" "$repository/internal/valkyrie-sandboxes"
}
build_tracker & tracker_build=$!
docker build --platform linux/amd64 -t "$projects:$release" "$repository/services/projects" & projects_build=$!
docker pull --platform linux/amd64 postgres:16-alpine & postgres_pull=$!
for pid in "$tracker_build" "$projects_build" "$postgres_pull"; do wait "$pid"; done
docker tag postgres:16-alpine "$postgres:$release"
docker push "$tracker:$release" & tracker_push=$!
docker push "$projects:$release" & projects_push=$!
docker push "$postgres:$release" & postgres_push=$!
for pid in "$tracker_push" "$projects_push" "$postgres_push"; do wait "$pid"; done
tar -czf "$output/bootstrap.tgz" -C "$directory" bootstrap.sh configure.py start.sh
digest=$(sha256sum "$output/bootstrap.tgz" | cut -d ' ' -f 1)
bucket=$(value ArtifactBucket)
key="bootstrap/$digest.tgz"
aws s3 cp "$output/bootstrap.tgz" "s3://$bucket/$key"
image() {
    local uri=$1
    local image_digest
    image_digest=$(aws ecr describe-images --repository-name "${uri#*/}" --image-ids "imageTag=$release" --query 'imageDetails[0].imageDigest' --output text) || return
    printf '%s@%s' "$uri" "$image_digest"
}
tracker_image=$(image "$tracker")
projects_image=$(image "$projects")
postgres_image=$(image "$postgres")
python3 - "$output/parameters.json" "$bucket" "$key" "$digest" "$(value RegistryRepositoryPrefix)" "$tracker_image" "$projects_image" "$postgres_image" <<'PY'
import json
import sys
from pathlib import Path

names = ["ArtifactBucket", "ArtifactKey", "ArtifactSha256", "RegistryRepositoryPrefix", "TrackerImage", "ProjectsImage", "PostgresImage"]
Path(sys.argv[1]).write_text(json.dumps([{"ParameterKey": key, "ParameterValue": value} for key, value in zip(names, sys.argv[2:], strict=True)], indent=2) + "\n")
PY
printf 'Pinned deployment parameters: %s/parameters.json\n' "$output"

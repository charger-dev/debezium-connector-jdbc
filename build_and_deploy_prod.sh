#!/usr/bin/env bash
set -euo pipefail

ECR_REGISTRY=114512187555.dkr.ecr.us-west-2.amazonaws.com
SERVICE=dart/debezium-sink-connector
BASE_IMAGE="$ECR_REGISTRY/$SERVICE"
TAG=latest
APP_ENV=prod
DEBEZIUM_CORE_REF=ef5eda4342e0bbe408411385c865215f62528153

if [[ -n "$(git status --porcelain)" ]]; then
  echo "Refusing to publish from a dirty Git worktree." >&2
  exit 1
fi

GIT_SHA=$(git rev-parse HEAD)

aws ecr get-login-password --region us-west-2 \
  | docker login --username AWS --password-stdin "$ECR_REGISTRY"

docker buildx build \
  --platform linux/arm64,linux/amd64 \
  --build-context "debezium-core=https://github.com/debezium/debezium.git#$DEBEZIUM_CORE_REF" \
  --tag "$BASE_IMAGE:$TAG" \
  --tag "$BASE_IMAGE:$GIT_SHA" \
  --label "org.opencontainers.image.revision=$GIT_SHA" \
  --build-arg "APP_ENV=$APP_ENV" \
  --push \
  .

echo "Published $BASE_IMAGE:$TAG and $BASE_IMAGE:$GIT_SHA"

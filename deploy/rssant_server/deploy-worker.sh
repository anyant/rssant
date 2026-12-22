#!/bin/bash

set -e

if [ -z "$1" ] || [[ "$1" == -* ]]; then
    echo "usage: $0 <build-id> [ezfaas options...]" >&2
    exit 1
fi

BUILD_ID="$1"
shift

# shellcheck disable=SC2068
ezfaas deploy-aliyun \
    --repository registry.ap-northeast-1.aliyuncs.com/rssant/rssant-server \
    --dockerfile deploy/rssant_server/Dockerfile \
    --function rssant-worker-qa \
    --envfile "$RSSANT_ENV_DIR/rssant-worker-qa.env" \
    --build-id "$BUILD_ID" \
    $@

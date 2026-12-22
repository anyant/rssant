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
    --repository registry.ap-northeast-1.aliyuncs.com/rssant/rssant-asyncapi \
    --dockerfile deploy/rssant_asyncapi/Dockerfile \
    --function rssant-asyncapi-qa \
    --build-id "$BUILD_ID" \
    $@

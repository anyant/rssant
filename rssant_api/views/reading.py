import hmac
import time

from django.contrib.auth import get_user_model
from django_rest_validr import RestRouter, T
from rest_framework.authtoken.models import Token
from rest_framework.permissions import AllowAny
from rest_framework.response import Response

from rssant_api.activity import record_reading_mark_read
from rssant_api.ai_reading_kit.rssant_kit.reading_token import sign_reading_token
from rssant_api.models import UnionStory, UserFeed, UserStory
from rssant_common.unionid import encode as encode_unionid


ReadingView = RestRouter(permission_classes=[AllowAny])

TOKEN_INVALID_MESSAGE = (
    '已读同步已失效：请到蚁阅「用 AI 阅读」重新复制提示词给 AI，'
    '更新令牌后重新生成精选页'
)


def _invalid_token():
    return Response({'message': TOKEN_INVALID_MESSAGE}, status=401)


@ReadingView.get('reading.mark_read')
def reading_mark_read(
    request,
    feed_id: T.feed_unionid.object,
    offset: T.int.min(0),
    token: T.str,
) -> T.dict(num_updated=T.int):
    """本地精选页打开文章时同步已读（单篇 HMAC 令牌，无 Cookie/长期令牌）。"""
    t_begin = time.monotonic()
    user_id, feed_id_value = feed_id
    feed_unionid = encode_unionid(user_id, feed_id_value)
    user = get_user_model().objects.filter(
        pk=user_id, is_active=True
    ).only('id').first()
    auth_token = Token.objects.filter(user_id=user_id).only('key').first()
    if not user or not auth_token:
        return _invalid_token()
    expected = sign_reading_token(auth_token.key, feed_unionid, offset)
    if not hmac.compare_digest(expected, token):
        return _invalid_token()
    user_feed = UserFeed.objects.filter(
        user_id=user_id, feed_id=feed_id_value
    ).only('story_offset').first()
    already_read = False
    if user_feed is not None:
        already_read = offset < user_feed.story_offset or UserStory.objects.filter(
            user_id=user_id, feed_id=feed_id_value, offset=offset, is_read=True
        ).exists()
    if already_read:
        count = 0
    else:
        count = UnionStory.set_read_batch(
            user_id, {(feed_id_value, offset)}, is_read=True
        )
    record_reading_mark_read(
        request,
        user_id=user_id,
        num_updated=count,
        duration_ms=round((time.monotonic() - t_begin) * 1000),
    )
    return dict(num_updated=count)

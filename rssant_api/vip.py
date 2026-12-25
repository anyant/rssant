from collections import defaultdict
from datetime import datetime, timedelta, timezone

from django.db import transaction
from django.utils.timezone import now
from rest_framework.exceptions import APIException, NotFound
from rest_framework.permissions import IsAuthenticated

from rssant_api.activity import CLIENT_AI, detect_client
from rssant_api.models import UnionFeed, UnionStory, UserFeed, UserStory
from rssant_api.models.union_story import visible_stories
from rssant_api.models.errors import StoryNotFoundError
from rssant_api.models.user_profile import UserProfile
from rssant_config import CONFIG


class VipExpired(APIException):
    status_code = 402

    def __init__(self, profile):
        info = profile.vip_info or {}
        self.detail = {
            'code': 'vip_expired',
            'message': 'VIP 已到期',
            'url': (info.get('home_link') or {}).get('url'),
        }


def expired_profile(user):
    if CONFIG.ezrevenue_enable:
        profile = UserProfile.get(user_id=user.id)
        if profile and not profile.is_vip():
            return profile


class ReadingPermission(IsAuthenticated):
    """在订阅、文章接口执行前检查，避免被拒绝的 AI 请求已经写入数据。"""

    def has_permission(self, request, view):
        if not super().has_permission(request, view):
            return False
        profile = expired_profile(request.user)
        if profile and detect_client(request) == CLIENT_AI:
            # 会员页链接有时效，重新获取也能识别刚完成的续费。
            profile = UserProfile.sync_vip_info(request.user)
            if profile and not profile.is_vip():
                raise VipExpired(profile)
            profile = None
        request.expired_profile = profile
        return True


def vip_cutoff(request):
    profile = getattr(request, 'expired_profile', None)
    if profile:
        expiry = datetime.fromtimestamp(profile.vip_balance, timezone.utc)
        return max(expiry, now() - timedelta(days=7))


def check_story(request, feed_id, offset):
    cutoff = vip_cutoff(request)
    if cutoff:
        try:
            story = UnionStory.get_by_feed_offset(feed_id, offset)
        except StoryNotFoundError:
            raise NotFound("does not exist")
        if story.dt_published > cutoff:
            raise VipExpired(request.expired_profile)


def feed_dicts(request, feeds):
    cutoff = vip_cutoff(request)
    if not cutoff:
        return [x.to_dict() for x in feeds]
    result = []
    for start in range(0, len(feeds), 100):
        result.extend(_visible_feed_dicts(request.user.id, feeds[start:start + 100], cutoff))
    return result


def _visible_feed_dicts(user_id, feeds, cutoff):
    visible = visible_stories([x._feed for x in feeds], cutoff)
    read = defaultdict(set)
    marks = UserStory.objects.filter(user_id=user_id, feed_id__in=list(visible), is_read=True)
    for fid, offset in marks.values_list('feed_id', 'offset'):
        read[fid].add(offset)
    result = []
    for feed in feeds:
        fid = feed.id.feed_id
        rows = visible.get(fid, {})
        cursor = feed.story_offset
        unread = sum(k >= cursor and k not in read[fid] for k in rows)
        item = feed.to_dict()
        # 截止线滚动或续费不会改变源的更新时间，裁剪结果不能作为增量同步依据。
        item.pop('dt_updated', None)
        item.update(
            total_storys=len(rows), story_offset=sum(k < cursor for k in rows),
            num_unread_storys=unread, dt_latest_story_published=max(rows.values(), default=None),
        )
        result.append(item)
    return result


def set_story_offset(request, feed_id, offset):
    if not vip_cutoff(request):
        return UnionFeed.set_story_offset(feed_id, offset)
    mark_visible(request, [feed_id], offset)
    return UnionFeed.get_by_id(feed_id)


@transaction.atomic
def mark_visible(request, ids, end=None):
    """游标不能越过隐藏文章。乱序收录的可见文章单独标读。"""
    subs = UserFeed.objects.select_related('feed').filter(user_id=request.user.id)
    if ids is not None:
        subs = subs.filter(feed_id__in=[x.feed_id for x in ids])
    subs = list(subs.only('feed_id', 'story_offset', 'feed__retention_offset', 'feed__total_storys'))
    cutoff = vip_cutoff(request)
    count = 0
    for start in range(0, len(subs), 100):
        count += _mark_batch(request.user.id, subs[start:start + 100], cutoff, end)
    return count


def _mark_batch(user_id, feeds, cutoff, end):
    visible = visible_stories([x.feed for x in feeds], cutoff)
    count = 0
    for sub in feeds:
        fid = sub.feed_id
        rows = visible.get(fid, {})
        cursor = max(sub.story_offset, sub.feed.retention_offset or 0)
        stop = end or sub.feed.total_storys
        offsets = {k for k in rows if cursor <= k < stop}
        if not offsets:
            continue
        count += 1
        while cursor in offsets:
            offsets.remove(cursor)
            cursor += 1
        if cursor > sub.story_offset:
            UnionFeed.set_story_offset((user_id, fid), cursor)
        if offsets:
            UnionStory.set_read_batch(user_id, {(fid, k) for k in offsets}, True)
    return count

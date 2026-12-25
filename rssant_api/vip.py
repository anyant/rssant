from datetime import datetime, timedelta

from django.utils.timezone import now
from django.http import JsonResponse

from rssant_api.models.user_profile import UserProfile

VIP_NOTICE_VERSION = '2026.12.25'
VIP_NOTICE_HEADER = 'X-Rssant-Notice'


def vip_expired(user):
    if not user or not user.is_authenticated:
        return False
    profile = UserProfile.get(user_id=user.id)
    return bool(profile and profile.vip_balance is not None and profile.vip_balance < now().timestamp())


def vip_cutoff(user):
    if not user or not user.is_authenticated:
        return None
    profile = UserProfile.get(user_id=user.id)
    if not profile or profile.vip_balance is None:
        return None
    expiry = profile.vip_balance
    if expiry >= now().timestamp():
        return None
    return max(expiry, (now() - timedelta(days=7)).timestamp())


def filter_story_dicts(user, storys):
    cutoff = vip_cutoff(user)
    if cutoff is None:
        return storys
    result = []
    for story in storys:
        published = story.get('dt_published') or story.get('dt_created')
        if published is None or published.timestamp() <= cutoff:
            result.append(story)
    return result


def expired_response(user):
    profile = UserProfile.get(user_id=user.id)
    info = (profile.vip_info or {}) if profile else {}
    return JsonResponse({
        'code': 'vip_expired',
        'message': 'VIP 已到期',
        'url': (info.get('home_link') or {}).get('url'),
    }, status=402)


def visible_story_count(feed_id, cutoff):
    if cutoff is None:
        from rssant_api.models import Story
        return Story.objects.filter(feed_id=feed_id).count()
    from django.db.models import Q
    from django.utils.timezone import make_aware, utc
    from rssant_api.models import Story
    cutoff_dt = make_aware(datetime.fromtimestamp(cutoff), utc)
    return Story.objects.filter(feed_id=feed_id).filter(
        Q(dt_published__lte=cutoff_dt) | Q(dt_published__isnull=True)
    ).count()


def filter_union_feed_dicts(user, union_feeds):
    cutoff = vip_cutoff(user)
    if cutoff is None:
        return [x.to_dict() for x in union_feeds]
    from django.db.models import Count, Q
    from django.utils.timezone import make_aware, utc
    from rssant_api.models import Story, UserStory
    cutoff_dt = make_aware(datetime.fromtimestamp(cutoff), utc)
    result = []
    for union_feed in union_feeds:
        visible = Story.objects.filter(feed_id=union_feed._feed.id).filter(
            Q(dt_published__lte=cutoff_dt) | Q(dt_published__isnull=True)
        )
        total = visible.count()
        read = UserStory.objects.filter(
            user_id=user.id, feed_id=union_feed._feed.id, is_read=True,
            story__in=visible, offset__gte=union_feed.story_offset,
        ).count()
        item = union_feed.to_dict()
        hidden = max(0, union_feed._feed.total_storys - total)
        visible_offset = max(0, union_feed.story_offset - hidden)
        item['total_storys'] = total
        item['num_unread_storys'] = max(0, total - visible_offset - read)
        item['dt_latest_story_published'] = visible.exclude(
            dt_published__isnull=True
        ).order_by('-dt_published').values_list('dt_published', flat=True).first()
        result.append(item)
    return result

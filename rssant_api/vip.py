from datetime import timedelta

from django.utils.timezone import now
from rest_framework.response import Response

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
        if published is None or published.timestamp() >= cutoff:
            result.append(story)
    return result


def expired_response(user):
    profile = UserProfile.get(user_id=user.id)
    info = (profile.vip_info or {}) if profile else {}
    return Response({
        'code': 'vip_expired',
        'message': 'VIP 已到期',
        'url': (info.get('home_link') or {}).get('url'),
    }, status=402)

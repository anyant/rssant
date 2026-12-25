import logging
import time

from rssant_api.vip import (
    VIP_NOTICE_HEADER, VIP_NOTICE_VERSION, expired_response, vip_expired,
)

from rssant_api.activity import (
    CLIENT_AI,
    READING_MARK_READ_PATH,
    detect_client,
    get_real_ip,
    is_api_v1_path,
    is_publish_api,
    log_access,
    record_daily_activity,
)

LOG = logging.getLogger(__name__)


class RssantAccessLogMiddleware:
    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        t_begin = time.monotonic()
        response = self.get_response(request)
        if (response.status_code == 200 and detect_client(request) == CLIENT_AI
                and self.is_ai_read_path(request.path)
                and getattr(request, "user", None) is not None
                and vip_expired(request.user)):
            response = expired_response(request.user)
        self.add_upgrade_notice(request, response)
        try:
            self.record(request, response, t_begin)
        except Exception:
            LOG.exception('access log middleware failed')
        return response


    @staticmethod
    def is_ai_read_path(path):
        return path.startswith('/api/v1/story.query') or path in {
            '/api/v1/story.get', '/api/v1/story.fetch_fulltext',
            '/api/v1/feed.query',
        }

    @staticmethod
    def add_upgrade_notice(request, response):
        client = request.META.get('HTTP_X_RSSANT_CLIENT', '')
        if not client or 'version=' not in client:
            return
        fields = {}
        for part in client.split(';'):
            if '=' in part:
                key, value = part.strip().split('=', 1)
                fields[key] = value
        version = fields.get('version')
        if version and version < VIP_NOTICE_VERSION:
            response[VIP_NOTICE_HEADER] = f'type=upgrade; version={VIP_NOTICE_VERSION}'

    @staticmethod
    def record(request, response, t_begin):
        # DRF Token 认证在视图层才把用户写回底层 HttpRequest，需在响应后读取
        user = getattr(request, 'user', None)
        if user is None or not user.is_authenticated:
            return
        path = request.path
        if not is_api_v1_path(path):
            return
        if is_publish_api(path) or path == READING_MARK_READ_PATH:
            return
        client = detect_client(request)
        ip = get_real_ip(request)
        duration_ms = round((time.monotonic() - t_begin) * 1000)
        log_access(
            user_id=user.id, client=client, ip=ip, method=request.method,
            path=path, status=response.status_code, duration_ms=duration_ms,
        )
        if client == CLIENT_AI:
            record_daily_activity(user.id, ai_request=1)
        else:
            record_daily_activity(user.id, last_ip=ip)

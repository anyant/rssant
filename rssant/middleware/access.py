import logging
import time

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

from rssant_api.ai_reading_kit.rssant_kit.client import CLIENT_VERSION, header_version

LOG = logging.getLogger(__name__)


class RssantAccessLogMiddleware:
    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        t_begin = time.monotonic()
        response = self.get_response(request)
        client = request.META.get('HTTP_X_RSSANT_CLIENT')
        if client and response.status_code == 200 and is_api_v1_path(request.path):
            version = header_version(client)
            if version and version < CLIENT_VERSION:
                response['X-Rssant-Notice'] = f'type=upgrade; version={CLIENT_VERSION}'
        try:
            self.record(request, response, t_begin)
        except Exception:
            LOG.exception('access log middleware failed')
        return response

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

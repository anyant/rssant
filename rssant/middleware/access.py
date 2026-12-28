import logging
import json
import time

from rssant_api.activity import (
    CLIENT_AI,
    READING_MARK_READ_PATH,
    detect_client,
    get_real_ip,
    is_api_v1_path,
    is_publish_api,
    log_access,
    log_api_error,
    record_daily_activity,
)
from rssant_api.toolkit_upgrade import client_info, upgrade_notice

LOG = logging.getLogger(__name__)


class RssantAccessLogMiddleware:
    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        t_begin = time.monotonic()
        response = self.get_response(request)
        if response.status_code == 200 and is_api_v1_path(request.path):
            notice = upgrade_notice(request)
            if notice:
                response['X-Rssant-Notice'] = notice
        try:
            self.record(request, response, t_begin)
        except Exception:
            LOG.exception('access log middleware failed')
        try:
            self.record_error(request, response, t_begin)
        except Exception:
            LOG.exception('error log middleware failed')
        return response

    @staticmethod
    def _error_data(response):
        if not hasattr(response, 'content'):
            return None
        content_type = response.get('Content-Type', '')
        if 'json' not in content_type.lower():
            return None
        content = response.content
        if not content:
            return None
        try:
            return json.loads(content.decode('utf-8'))
        except (UnicodeDecodeError, ValueError):
            return None

    @staticmethod
    def record_error(request, response, t_begin):
        if not is_api_v1_path(request.path):
            return
        if response.status_code < 400:
            return
        user = getattr(request, 'user', None)
        if user is not None and user.is_authenticated:
            user_id = user.id
        else:
            user_id = '-'
        client = detect_client(request)
        ip = get_real_ip(request)
        duration_ms = round((time.monotonic() - t_begin) * 1000)
        errors = RssantAccessLogMiddleware._error_data(response)
        if errors is not None:
            errors = json.dumps(
                errors, ensure_ascii=False, separators=(',', ':'), default=str,
            )
        log_api_error(
            user_id=user_id, client=client, ip=ip, method=request.method,
            path=request.path, status=response.status_code,
            duration_ms=duration_ms, errors=errors,
        )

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
            info = client_info(request)
            record_daily_activity(user.id, ai_request=1, ai_app=info.ai_app)
        else:
            record_daily_activity(user.id, last_ip=ip)

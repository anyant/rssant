import ipaddress
import logging
import re

from django.db import connection

from rssant_api.models import UserDailyActivity
from rssant_common.timezone import CST, now as utcnow

LOG = logging.getLogger(__name__)

CLIENT_WEB = 'web'
CLIENT_AI = 'ai'

READING_MARK_READ_PATH = '/api/v1/reading.mark_read'
RE_PUBLISH_API = re.compile(r'^/api/[^/]+/publish\.', re.I)


def current_dt():
    """北京时间自然日"""
    return utcnow().astimezone(CST).date()


def is_api_v1_path(path):
    return path.startswith('/api/v1/')


def is_publish_api(path):
    return bool(RE_PUBLISH_API.match(path))


def detect_client(request):
    """已认证 API 请求：UA 含 Mozilla 为 web，其余为 ai"""
    ua = request.META.get('HTTP_USER_AGENT') or ''
    if 'Mozilla' in ua:
        return CLIENT_WEB
    return CLIENT_AI


def _parse_ip(value):
    value = (value or '').strip()
    if not value:
        return None
    try:
        return str(ipaddress.ip_address(value))
    except ValueError:
        return None


def get_real_ip(request):
    """Ali-Cdn-Real-Ip -> X-Forwarded-For 第一段 -> X-Real-IP -> REMOTE_ADDR"""
    meta = request.META
    candidates = []
    cdn_ip = meta.get('HTTP_ALI_CDN_REAL_IP')
    if cdn_ip:
        candidates.append(cdn_ip)
    xff = meta.get('HTTP_X_FORWARDED_FOR')
    if xff:
        candidates.append(xff.split(',')[0])
    x_real_ip = meta.get('HTTP_X_REAL_IP')
    if x_real_ip:
        candidates.append(x_real_ip)
    candidates.append(meta.get('REMOTE_ADDR'))
    for candidate in candidates:
        ip = _parse_ip(candidate)
        if ip:
            return ip
    return None


def log_access(*, user_id, client, ip, method, path, status, duration_ms):
    LOG.info(
        'ACCESS user_id=%s client=%s ip=%s method=%s path=%s status=%s '
        'duration_ms=%s',
        user_id, client, ip or '-', method, path, status, duration_ms,
    )


def log_api_error(*, user_id, client, ip, method, path, status, duration_ms, errors):
    message = (
        'API_ERROR user_id=%s client=%s ip=%s method=%s path=%s status=%s '
        'duration_ms=%s errors=%s'
    )
    args = (
        user_id, client, ip or '-', method, path, status, duration_ms,
        errors or '-',
    )
    if status >= 500:
        LOG.error(message, *args)
    else:
        LOG.warning(message, *args)


def record_daily_activity(user_id, *, web_read=0, ai_request=0, ai_article=0,
                          ai_read=0, last_ip=None, ai_app=None, dt=None):
    """按 (user_id, dt) 累加每日活动计数；写表失败只记错误日志，不影响接口响应。"""
    dt = dt or current_dt()
    table = UserDailyActivity._meta.db_table
    sql = f'''
        INSERT INTO {table}
            (user_id, dt, web_read_count, ai_request_count, ai_article_count,
             ai_read_count, last_ip, ai_app)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (user_id, dt) DO UPDATE SET
            web_read_count = {table}.web_read_count + EXCLUDED.web_read_count,
            ai_request_count = {table}.ai_request_count + EXCLUDED.ai_request_count,
            ai_article_count = {table}.ai_article_count + EXCLUDED.ai_article_count,
            ai_read_count = {table}.ai_read_count + EXCLUDED.ai_read_count,
            last_ip = COALESCE(EXCLUDED.last_ip, {table}.last_ip),
            ai_app = COALESCE(EXCLUDED.ai_app, {table}.ai_app)
    '''
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, [
                user_id, dt, web_read, ai_request, ai_article, ai_read, last_ip, ai_app,
            ])
    except Exception:
        LOG.exception(
            'record_daily_activity failed user_id=%s dt=%s', user_id, dt,
        )


def record_reading_mark_read(request, *, user_id, num_updated, duration_ms):
    ip = get_real_ip(request)
    log_access(
        user_id=user_id, client=CLIENT_AI, ip=ip, method=request.method,
        path=READING_MARK_READ_PATH, status=200, duration_ms=duration_ms,
    )
    record_daily_activity(
        user_id, ai_request=1, ai_read=num_updated, last_ip=ip,
    )

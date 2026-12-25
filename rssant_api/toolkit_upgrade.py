import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional

from rest_framework.exceptions import APIException
from rest_framework.permissions import IsAuthenticated

from rssant_api.activity import CLIENT_AI, detect_client
from rssant_api.ai_reading_kit.rssant_kit.client import (
    CLIENT_PUBLISHED_AT,
    CLIENT_VERSION,
)
from rssant_common import timezone as _timezone

UPGRADE_GRACE_DAYS = 7
# 没有 X-Rssant-Client 请求头的旧客户端，到这个时间后强制升级。
LEGACY_UPGRADE_DEADLINE = datetime(2027, 1, 8, tzinfo=timezone.utc)
ACTION_NONE = 'none'
ACTION_HINT = 'hint'
ACTION_REQUIRED = 'required'

_CLIENT_HEADER_META = 'HTTP_X_RSSANT_CLIENT'
_VERSION_RE = re.compile(r'^\d{4}\.\d{2}\.\d{2}$')
_AI_APP_RE = re.compile(r'^[a-z][a-z0-9_]{0,31}$')


@dataclass(frozen=True)
class ClientInfo:
    has_header: bool = False
    version: Optional[str] = None
    ai_app: Optional[str] = None


def _parse_version(value):
    if _VERSION_RE.fullmatch(value) is None:
        return None
    try:
        datetime.strptime(value, '%Y.%m.%d')
    except ValueError:
        return None
    return value


def parse_client_header(raw):
    """宽容解析 X-Rssant-Client：未知 key、坏片段和非法字段忽略。"""
    if raw is None:
        return ClientInfo()
    fields = {}
    for part in raw.split(';'):
        if '=' not in part:
            continue
        key, value = part.split('=', 1)
        key = key.strip().lower()
        value = value.strip()
        if not key or key in fields:
            continue
        fields[key] = value
    version = _parse_version(fields.get('version', ''))
    ai_app = fields.get('ai_app')
    if ai_app is not None and _AI_APP_RE.fullmatch(ai_app) is None:
        ai_app = None
    return ClientInfo(has_header=True, version=version, ai_app=ai_app)


def client_info(request):
    return parse_client_header(request.META.get(_CLIENT_HEADER_META))


def utc_now():
    return _timezone.now()


def _published_at():
    return datetime.strptime(
        CLIENT_PUBLISHED_AT, '%Y-%m-%dT%H:%M:%SZ',
    ).replace(tzinfo=timezone.utc)


def decide_upgrade(info, now=None):
    now = utc_now() if now is None else now
    if not info.has_header:
        if now >= LEGACY_UPGRADE_DEADLINE:
            return ACTION_REQUIRED
        return ACTION_NONE
    if info.version is None or info.version >= CLIENT_VERSION:
        return ACTION_NONE
    if now < _published_at() + timedelta(days=UPGRADE_GRACE_DAYS):
        return ACTION_HINT
    return ACTION_REQUIRED


def upgrade_required_message():
    return (
        f'蚁阅工具包有新版本 {CLIENT_VERSION}，必须升级。'
        '请重新下载工具包和阅读指南，替换本地文件后重试。\n'
        '工具包路径 /docs/ai-reading/rssant.pyz\n'
        '阅读指南路径 /docs/ai-reading.md'
    )


def upgrade_notice(request):
    """200 响应上的升级提醒，仅宽限期内的旧版本 AI 客户端返回。"""
    if detect_client(request) != CLIENT_AI:
        return None
    if decide_upgrade(client_info(request)) != ACTION_HINT:
        return None
    return f'type=upgrade; version={CLIENT_VERSION}'


class ToolkitUpgradeRequired(APIException):
    status_code = 426

    def __init__(self):
        self.detail = {
            'code': 'upgrade_required',
            'message': upgrade_required_message(),
        }


class ToolkitUpgradePermission(IsAuthenticated):
    """在 AI 阅读业务接口执行前检查工具包版本，避免被拒绝的请求产生写入。"""

    def has_permission(self, request, view):
        if not super().has_permission(request, view):
            return False
        if detect_client(request) != CLIENT_AI:
            return True
        if decide_upgrade(client_info(request)) == ACTION_REQUIRED:
            raise ToolkitUpgradeRequired()
        return True

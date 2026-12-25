import io
import os
import zipapp
from functools import lru_cache

from django.http import HttpResponse

from rssant_api.ai_reading_kit.rssant_kit.client import CLIENT_VERSION
from rssant.settings import BASE_DIR

AGENT_DOC_PATH = os.path.join(BASE_DIR, 'rssant_api', 'resources', 'agent.md')
AI_READING_DOC_PATH = os.path.join(
    BASE_DIR, 'rssant_api', 'resources', 'ai-reading.md')


def _read_doc(path: str) -> str:
    with open(path, encoding='utf-8') as f:
        return f.read()


def _doc_response(request, path: str) -> HttpResponse:
    origin = request.build_absolute_uri('/').rstrip('/')
    content = _read_doc(path).replace('{origin}', origin).replace('{version}', CLIENT_VERSION)
    response = HttpResponse(content, content_type='text/markdown; charset=utf-8')
    response['Cache-Control'] = 'public, max-age=300'
    return response


def agent_doc(request):
    """公开的 AI 接入说明，不需要登录，只含只读信息和接口说明。"""
    return _doc_response(request, AGENT_DOC_PATH)


def ai_reading_doc(request):
    """公开的 AI 阅读与每日精选指令，给用户的 AI 读取，不包含用户数据。"""
    return _doc_response(request, AI_READING_DOC_PATH)


def daily_digest_doc(request):
    """兼容旧提示词链接，与 /docs/ai-reading.md 返回同一份指令内容。"""
    return _doc_response(request, AI_READING_DOC_PATH)


@lru_cache(maxsize=1)
def _reading_archive():
    buffer = io.BytesIO()
    zipapp.create_archive(
        os.path.join(BASE_DIR, 'rssant_api', 'ai_reading_kit'),
        buffer, compressed=True,
        filter=lambda path: path.suffix in {'.py', '.html'},
    )
    return buffer.getvalue()


def ai_reading_pyz(request):
    response = HttpResponse(_reading_archive(), content_type='application/octet-stream')
    response['Content-Disposition'] = 'attachment; filename="rssant.pyz"'
    response['Cache-Control'] = 'public, max-age=300'
    return response

import json
import os
import platform
import sys
import time
from datetime import datetime
from functools import lru_cache
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from .reading_token import sign_reading_token

try:
    import httpx
except ImportError:
    httpx = None


CLIENT_VERSION = "2026.12.26"
CLIENT_PUBLISHED_AT = "2026-12-25T16:00:00Z"

AI_APP_PREFIXES = (
    ("deepseek_harness", ("DSH_",)),
    ("workbuddy", ("WORKBUDDY_", "CODEBUDDY_")),
    ("doubao", ("DOUBAO_",)),
    ("claude_code", ("CLAUDECODE", "CLAUDE_CODE_")),
    ("codex", ("CODEX_",)),
    ("cursor", ("CURSOR_",)),
    ("kimi", ("KIMI_",)),
    ("trae", ("TRAE_",)),
    ("gemini_cli", ("GEMINI_CLI",)),
    ("opencode", ("OPENCODE_",)),
)

_upgrade_notified = False


def detect_ai_app(environ=None):
    """按环境变量名前缀识别 AI 应用，不区分大小写，返回 slug 或空字符串。"""
    names = [
        str(name).strip().upper()
        for name in (os.environ if environ is None else environ)
    ]
    for app, prefixes in AI_APP_PREFIXES:
        for prefix in prefixes:
            if any(name.startswith(prefix) for name in names):
                return app
    return ""


@lru_cache(maxsize=1)
def ai_app():
    return detect_ai_app()


def _print_upgrade_notice(version):
    global _upgrade_notified
    if _upgrade_notified:
        return
    _upgrade_notified = True
    print(
        f"蚁阅工具包有新版本 {version}，请同时升级工具包和阅读指南。\n"
        "工具包路径 /docs/ai-reading/rssant.pyz\n"
        "阅读指南路径 /docs/ai-reading.md",
        file=sys.stderr,
    )


def client_platform():
    system = platform.system().lower()
    machine = platform.machine().lower()
    known = {
        ('linux', 'x86_64'): 'linux-x86_64',
        ('linux', 'amd64'): 'linux-x86_64',
        ('darwin', 'x86_64'): 'darwin-x86_64',
        ('darwin', 'amd64'): 'darwin-x86_64',
        ('darwin', 'arm64'): 'darwin-arm64',
        ('windows', 'x86_64'): 'windows-x86_64',
        ('windows', 'amd64'): 'windows-x86_64',
    }
    return known.get((system, machine), 'other')


def header_version(header):
    fields = {}
    for part in header.split(";"):
        key, sep, value = part.strip().partition("=")
        if not sep or key in fields:
            return None
        fields[key] = value
    version = fields.get("version", "")
    if len(version) != 10:
        return None
    try:
        datetime.strptime(version, "%Y.%m.%d")
    except ValueError:
        return None
    return version


class RssantClient:
    def __init__(self, origin, token):
        self.base = origin.rstrip("/") + "/api/v1/"
        self.token = token
        header = "version=%s; python=%s; platform=%s" % (
            CLIENT_VERSION, platform.python_version(),
            client_platform(),
        )
        app = ai_app()
        if app:
            header += "; ai_app=" + app
        self.headers = {
            "Authorization": "Token " + token,
            "X-Rssant-Client": header,
        }

    def sign_reading_token(self, feed_id, offset):
        return sign_reading_token(self.token, feed_id, offset)

    def _request(self, method, path, body, content_type):
        url = self.base + path.lstrip("/")
        headers = self.headers.copy()
        if content_type:
            headers["Content-Type"] = content_type
        if httpx:
            try:
                response = httpx.request(
                    method, url, content=body, headers=headers, timeout=65
                )
            except httpx.HTTPError as exc:
                raise RuntimeError(f"{path} {exc}") from exc
            return response.status_code, response.content, response.headers
        req = Request(url, method=method, data=body, headers=headers)
        try:
            with urlopen(req, timeout=65) as response:
                return response.status, response.read(), response.headers
        except HTTPError as exc:
            return exc.code, exc.read(), exc.headers or {}

    def request(self, method, path, body=None, content_type=None):
        """原始字节请求，支持 GET 文件导出和 multipart 上传。"""
        for attempt in range(3):
            status, result, headers = self._request(method, path, body, content_type)
            if status == 401:
                raise PermissionError(
                    "401 令牌已失效，请到蚁阅「用 AI 阅读」重新复制提示词"
                )
            if status in (429, 503) and attempt < 2:
                time.sleep(attempt + 1)
                continue
            if status != 200:
                message = result.decode("utf8", "replace")
                if status != 402:
                    message = message[:300]
                raise RuntimeError(f"{path} HTTP {status} {message}")
            notice = headers.get("X-Rssant-Notice", "")
            if notice.startswith("type=upgrade;"):
                version = header_version(notice)
                if version and version > CLIENT_VERSION:
                    _print_upgrade_notice(version)
            return result

    def post(self, path, **payload):
        data = self.request(
            "POST", path, json.dumps(payload).encode(), "application/json"
        )
        return json.loads(data)

    def candidates(self, days, limit):
        return self.post(
            "story.query_recent", days=days, limit=limit, unread_only=True
        )["storys"]

    def unread_candidates(self, limit):
        feeds = self.post("feed.query")["feeds"]
        items = []
        for i in range(0, len(feeds), 50):
            batch = [{"feed_id": f["id"], "limit": 3} for f in feeds[i : i + 50]]
            items.extend(self.post("story.query_unread_batch", storys=batch)["storys"])
            if len(items) >= limit:
                break
        return items[:limit]

    def fetch(self, keys, fulltext=False):
        if fulltext and len(keys) != 1:
            raise ValueError("--fulltext 仅支持单篇")
        for i in range(0, len(keys), 15):
            batch = keys[i : i + 15]
            result = self.post(
                "story.query_batch",
                storys=batch,
                content=True,
                detail=True,
                content_format="html",
            )
            # 过期 offset 可能被接口改到保留窗口起点，不能拿其他文章代替。
            found = {(s["feed"]["id"], s["offset"]): s for s in result["storys"]}
            for key in batch:
                item = found.get((key["feed_id"], key["offset"]))
                if not item:
                    raise ValueError(f"找不到文章 {key}")
                if fulltext:
                    response = self.post("story.fetch_fulltext", **key)
                    item = response.get("story") or item
                    item["accept"] = response.get("accept")
                    item["response_status"] = response["response_status"]
                yield item

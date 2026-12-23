import html
import json
import pkgutil
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

from .store import BEIJING


def _story(row, rank, sign=None):
    s = dict(row)
    s["rank"] = rank
    if s.get("dt_published"):
        dt = datetime.fromisoformat(s["dt_published"].replace("Z", "+00:00"))
        s["published_text"] = dt.astimezone(BEIJING).strftime("%m月%d日 %H:%M")
    if not s.get("content_html"):
        s["content_html"] = html.escape(s.get("summary") or "")
        s["summary_only"] = True
    if s.get("title_zh") and s.get("content_zh_html") and not s.get("summary_only"):
        s["title_orig"], s["title"] = s["title"], s["title_zh"]
        s["content_orig_html"], s["content_html"] = (
            s["content_html"],
            s["content_zh_html"],
        )
    for field in ("link", "audio_url"):
        if urlsplit(s.get(field) or "").scheme not in ("https", "http"):
            s.pop(field, None)
    s["takeaways"] = s.get("takeaways") or json.loads(s.get("takeaways_json") or "[]")
    s["digest_html"] = html.escape(s.get("digest_md") or "").replace("\n", "<br>")
    result = {
        k: s.get(k)
        for k in (
            "rank",
            "feed_id",
            "offset",
            "title_orig",
            "content_orig_html",
            "title",
            "feed_title",
            "link",
            "audio_url",
            "author",
            "published_text",
            "category",
            "one_liner",
            "why_pick",
            "takeaways",
            "quote",
            "digest_html",
            "summary_only",
            "content_html",
            "read_minutes",
        )
    }
    if sign is not None and s.get("feed_id") is not None and s.get("offset") is not None:
        result["read_token"] = sign(s["feed_id"], s["offset"])
    return result


def render_custom_digest(
    meta, featured, quick_reads=(), *, template_html=None, digests=(), others=None,
    reading=None,
):
    """返回单页 HTML。正文与译文须为可信的 HTML，others 兼容一期 SDK。"""
    if others is not None:
        quick_reads = others
    sign = None
    if reading is not None:
        api = reading.get("api")
        sign = reading.get("sign")
        if not api or not callable(sign):
            raise ValueError("reading 需要 api 和 sign")
    data = dict(
        date=meta.get("date", meta.get("digest_date", "")),
        title=meta.get("title", "蚁阅·每日精选"),
        digests=digests,
        candidate_count=int(
            meta.get("candidate_count", len(featured) + len(quick_reads))
        ),
        featured=[_story(s, i, sign) for i, s in enumerate(featured, 1)],
        quick_reads=[_story(s, i, sign) for i, s in enumerate(quick_reads, 1)],
    )
    if reading is not None:
        data["reading_api"] = reading["api"]
    template = template_html or pkgutil.get_data(__package__, "template.html").decode()
    encoded = json.dumps(data, ensure_ascii=False, separators=(",", ":")).replace(
        "</", "<\\/"
    )
    return template.replace("__PAGE_TITLE__", html.escape(data["title"])).replace(
        "__DIGEST_JSON__", encoded
    )


def render_digest(
    store, digest_date, *, standalone=False, template_html=None, index=False,
    reading=None,
):
    meta = store.conn.execute(
        "SELECT * FROM digests WHERE digest_date=?", (digest_date,)
    ).fetchone()
    if not meta:
        raise ValueError(f"没有 {digest_date} 的精选")
    nav = []
    if not standalone:
        prefix = "digests/" if index else ""
        nav = [
            {"date": d, "current": d == digest_date, "href": f"{prefix}{d}.html"}
            for d in dates(store)
        ]
    rows = store.conn.execute(
        "SELECT * FROM stories WHERE digest_date=? ORDER BY digest_rank", (digest_date,)
    ).fetchall()
    return render_custom_digest(
        dict(meta),
        [r for r in rows if r["digest_type"] == "featured"],
        [r for r in rows if r["digest_type"] in ("quick", "others")],
        template_html=template_html,
        digests=nav,
        reading=reading,
    )


def dates(store):
    return [
        r[0]
        for r in store.conn.execute(
            "SELECT digest_date FROM digests ORDER BY digest_date DESC"
        )
    ]


def render_all(store, out_dir=".", *, digest_date=None, standalone=False, reading=None):
    root = Path(out_dir)
    days = dates(store)
    if not days:
        raise ValueError("尚无精选，请先指定 --input")
    folder = root if standalone else root / "digests"
    folder.mkdir(parents=True, exist_ok=True)
    paths = []
    for day in [digest_date] if digest_date else days:
        page = render_digest(store, day, standalone=standalone, reading=reading)
        path = folder / f"{day}.html"
        path.write_text(page, encoding="utf8")
        paths.append(str(path))
    if not standalone:
        path = root / "index.html"
        path.write_text(
            render_digest(store, days[0], index=True, reading=reading), encoding="utf8"
        )
        paths.append(str(path))
    return paths

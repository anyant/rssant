import html
import json
import pkgutil
from datetime import datetime
from pathlib import Path
from string import Template
from urllib.parse import urlsplit

from .prose import Prose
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


def _esc(value):
    return html.escape(str(value)) if value is not None else ""


def _switcher(data):
    date = _esc(data["date"])
    if len(data["digests"]) < 2:
        return f'<span class="digest-date-static">{date}</span>'
    links = []
    for item in data["digests"]:
        current = ' aria-current="page"' if item["current"] else ""
        links.append(f'<a href="{_esc(item["href"])}"{current}>{_esc(item["date"])}</a>')
    return f'<details class="digest-select"><summary>{date}</summary><div>{"".join(links)}</div></details>'


def _entry(story, key, featured):
    if featured:
        card, row, source, prefix, summary = "list-item", "item-top", "item-feed", "item", "item-sub"
        short = story["one_liner"] or story["why_pick"]
    else:
        card, row, source, prefix, summary = "quick-card", "quick-meta", "quick-source", "quick", "quick-summary"
        short = story["one_liner"]
    badge = '<span class="lang-tag">译</span>' if story["content_orig_html"] else ""
    return (
        f'<a class="{card}" data-item="{key}" href="#story-{key}">'
        f'<div class="{row}"><span class="{source}">'
        f'<span class="feed-name">{_esc(story["feed_title"])}</span>{badge}</span>'
        f'<span class="{prefix}-time">{_esc(story["published_text"])}</span></div>'
        f'<div class="{prefix}-title">{_esc(story["title"])}</div>'
        f'<div class="{summary}">{_esc(short)}</div></a>'
    )


def _guide(s, featured):
    if not featured:
        if not s["one_liner"]:
            return ""
        return (
            '<section class="quick-note-block"><div class="digest-label">AI 摘要</div>'
            f'<p class="digest-why">{_esc(s["one_liner"])}</p></section>'
        )
    parts = []
    if s["why_pick"]:
        parts.append(f'<p class="digest-why">{_esc(s["why_pick"])}</p>')
    if s["takeaways"]:
        points = "".join(f"<li>{_esc(p)}</li>" for p in s["takeaways"])
        parts.append(f'<ul class="digest-points">{points}</ul>')
    if s["digest_html"]:
        parts.append(f'<div>{s["digest_html"]}</div>')
    if s["quote"]:
        parts.append(f'<blockquote class="digest-quote">{_esc(s["quote"])}</blockquote>')
    if not parts:
        return ""
    return '<section class="digest-block"><div class="digest-label">AI 导读</div>' + "".join(parts) + "</section>"


def _article(key, kind, s, following):
    attrs = ""
    if s.get("read_token"):
        attrs = (
            f' data-feed-id="{_esc(s["feed_id"])}" data-offset="{_esc(s["offset"])}"'
            f' data-read-token="{_esc(s["read_token"])}"'
        )
    meta = [s["feed_title"], s["author"], s["published_text"]]
    if s["read_minutes"]:
        meta.append(f'约 {s["read_minutes"]} 分钟')
    byline = "".join(f"<span>{_esc(value)}</span>" for value in meta if value)
    parts = [
        f'<article id="story-{key}"{attrs}><a class="return-list" href="#sidebarList">‹ 列表</a><header class="article-head">',
        '<div class="article-top-row"><div class="article-source">',
    ]
    if s["category"]:
        parts.append(f'<span class="source-cat">{_esc(s["category"])}</span>')
    parts.append(f'<span class="source-kind">{kind}</span></div>')
    if s["link"]:
        parts.append(
            f'<a class="origin" href="{_esc(s["link"])}" target="_blank" rel="noopener noreferrer">访问原站 ↗</a>'
        )
    label = "原文摘要" if s["summary_only"] else "完整正文"
    if s["content_orig_html"]:
        label = "中文全文（AI 翻译）"
        parts.append(
            '<div class="lang-switch" role="group" aria-label="语言切换">'
            '<button type="button" data-lang="zh" class="active">中文</button>'
            '<button type="button" data-lang="orig">英文</button></div>'
        )
    parts.extend([
        f'</div><h1 class="article-title">{_esc(s["title"])}</h1>',
        f'<div class="article-meta">{byline}</div></header>',
        _guide(s, kind == "精选"),
        f'<div class="section-rule body-label">{label}</div>',
    ])
    if s["audio_url"]:
        parts.append(f'<audio controls preload="none" src="{_esc(s["audio_url"])}"></audio>')
    body = Prose(key, s["link"]).render(s["content_html"])
    parts.append(f'<div class="prose">{body}</div>')
    if s["content_orig_html"]:
        original = Prose("orig-" + key, s["link"]).render(s["content_orig_html"])
        parts.append(
            '<details class="original"><summary>英文原文</summary>'
            f'<h1 class="article-title">{_esc(s["title_orig"])}</h1>'
            f'<div class="prose">{original}</div></details>'
        )
    if following:
        next_key, next_kind, other = following
        parts.append(
            '<div class="next-story"><div class="section-rule">下一篇</div>'
            f'<a class="next-story-btn" data-next="{next_key}" href="#story-{next_key}">'
            f'<div class="next-story-feed">{next_kind} · {_esc(other["feed_title"])}</div>'
            f'<div class="next-story-title">{_esc(other["title"])}</div></a></div>'
        )
    parts.append("</article>")
    return "".join(parts)


def _render_page(template, data):
    sidebar, stories = [], []
    for group, name, hint in (("featured", "精选", "值得细读"), ("quick", "速读", "快速浏览")):
        items = data["featured" if group == "featured" else "quick_reads"]
        if not items:
            continue
        sidebar.append(
            f'<div class="group-head" id="grp-{group}"><span class="group-left">'
            f'<span class="group-name">{name}</span><span class="group-count">{len(items)}</span>'
            f'</span><span class="group-hint">{hint}</span></div>'
        )
        for story in items:
            key = f'{group[0]}-{story["rank"]}'
            sidebar.append(_entry(story, key, group == "featured"))
            stories.append((key, name, story))
    if not stories:
        sidebar.append('<div class="empty-state empty-mobile">本期暂无入选文章</div>')
    if data["candidate_count"]:
        sidebar.append(f'<div class="sidebar-footer">本期共从 {data["candidate_count"]} 篇更新中筛选</div>')
    articles = '<a class="return-list shared-return" href="#sidebarList">‹ 列表</a>' + "".join(
        _article(*story, following) for story, following in zip(stories, stories[1:] + [None])
    )
    api = data.get("reading_api")
    return Template(template).substitute(
        PAGE_TITLE=_esc(data["title"]),
        READING_API=f' data-reading-api="{_esc(api)}"' if api else "",
        RETURN_LIST="",
        SWITCHER=_switcher(data),
        SIDEBAR="".join(sidebar),
        ARTICLES=articles or '<div class="empty-state"><h1 class="empty-title">本期暂无入选文章</h1></div>',
    )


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
    if not template_html:
        return _render_page(pkgutil.get_data(__package__, "template.html").decode(), data)
    encoded = json.dumps(data, ensure_ascii=False, separators=(",", ":")).replace(
        "</", "<\\/"
    )
    return template_html.replace("__PAGE_TITLE__", html.escape(data["title"])).replace(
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

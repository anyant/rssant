"""Scope a trusted article fragment to its own part of the static digest."""
import html
import re
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

# Keep reading markup, without importing the source page's CSS or active elements.
_TAGS = set("""
    a abbr address article aside audio b bdi bdo blockquote br caption cite code
    col colgroup data dd del details dfn div dl dt em figcaption figure footer
    h1 h2 h3 h4 h5 h6 header hr i img ins kbd li main mark nav ol p picture pre
    q rp rt ruby s samp section small source span strong sub summary sup table
    tbody td tfoot th thead time tr u ul var video wbr
""".split())
_VOID = {"br", "col", "hr", "img", "source", "wbr"}
_ATTRS = {
    "alt", "title", "lang", "dir", "colspan", "rowspan", "start", "reversed",
    "datetime", "open", "media", "type", "scope", "value", "width", "height", "sizes",
}


def _url(base, value):
    try:
        url = urljoin(base, value)
        if urlsplit(url).scheme.lower() in ("http", "https", "mailto", "tel"):
            return url
    except ValueError:
        return ""  # Ignore a malformed source URL without losing the article.
    return ""


def _srcset(base, value):
    # A comma within a URL (e.g. a CDN resize parameter) is not a separator.
    candidates = []
    for match in re.finditer(r"([^\s,]\S*)(?:\s+([0-9.]+[wx])(?=,|\s|$))?", value):
        url = _url(base, match[1].rstrip(","))
        if url:
            candidates.append(url + (" " + match[2] if match[2] else ""))
    return ", ".join(candidates)


class Prose(HTMLParser):
    def __init__(self, prefix, link):
        super().__init__()
        self.prefix = prefix + "-"
        self.link = link or ""
        self.parts = []
        self.stack = []

    def handle_starttag(self, tag, attrs):
        if tag not in _TAGS:
            return
        source = dict(attrs)
        out = {k: v or "" for k, v in attrs if k in _ATTRS}
        for key in ("id", "name"):
            if source.get(key) and (key == "id" or tag == "a"):
                out[key] = self.prefix + source[key]
        if tag == "a" and source.get("href"):
            href = source["href"].strip()
            if href.startswith("#"):
                out["href"] = "#" + self.prefix + href[1:]
            else:
                url = _url(self.link, href)
                if url:
                    out.update(href=url, target="_blank", rel="noopener noreferrer")
        if tag in ("img", "source", "audio", "video"):
            if source.get("src"):
                src = source["src"].strip()
                if tag != "img" or not src.lower().startswith("data:image/"):
                    src = _url(self.link, src)
                if src:
                    out["src"] = src
            if tag in ("img", "source") and source.get("srcset"):
                srcset = _srcset(self.link, source["srcset"])
                if srcset:
                    out["srcset"] = srcset
            if tag == "img":
                out.update(loading="lazy", referrerpolicy="no-referrer")
            if tag in ("audio", "video"):
                out.update(controls="", preload="none")
        attributes = "".join(f' {k}="{html.escape(v)}"' for k, v in out.items())
        self.parts.append(f"<{tag}{attributes}>")
        if tag not in _VOID:
            self.stack.append((tag, bool(out.get("id"))))

    def handle_endtag(self, tag):
        if any(current == tag for current, _ in self.stack):
            while self.stack:
                current, has_id = self.stack.pop()
                self.parts.append(f"</{current}>")
                if current == tag:
                    if has_id:
                        self.parts.append('<a class="return-list" href="#sidebarList">‹ 列表</a>')
                    break

    def handle_data(self, data):
        if not self.cdata_elem:
            self.parts.append(html.escape(data, quote=False))

    def render(self, content):
        self.feed(content)
        self.close()
        # An unclosed tag must never wrap the next story or the reader controls.
        for tag, has_id in reversed(self.stack):
            self.parts.append(f"</{tag}>")
            if has_id:
                self.parts.append('<a class="return-list" href="#sidebarList">‹ 列表</a>')
        return "".join(self.parts) or "<p>暂无正文。</p>"

import json
import re
import sqlite3
from datetime import date, datetime, timedelta, timezone
from html.parser import HTMLParser

BEIJING = timezone(timedelta(hours=8))


def tokens(value):
    return re.sub(r"([\u3400-\u9fff\U00020000-\U000323af])", r" \1 ", value)


class Text(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []

    def handle_data(self, data):
        self.parts.append(data)


def plain_text(content):
    parser = Text()
    parser.feed(content or "")
    parser.close()
    return " ".join(" ".join(parser.parts).split())


SCHEMA = """
CREATE TABLE IF NOT EXISTS feeds (
    feed_id TEXT PRIMARY KEY, title TEXT, url TEXT, group_name TEXT, status TEXT,
    dryness INTEGER, dt_latest_story_published TEXT, synced_at TEXT DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS stories (
    id INTEGER PRIMARY KEY AUTOINCREMENT, feed_id TEXT NOT NULL, offset INTEGER NOT NULL,
    title TEXT, feed_title TEXT, feed_group TEXT, author TEXT, link TEXT,
    image_url TEXT, audio_url TEXT, iframe_url TEXT, dt_published TEXT, dt_created TEXT,
    summary TEXT, content_html TEXT, content_text TEXT, is_favorited INTEGER,
    first_seen_at TEXT DEFAULT CURRENT_TIMESTAMP, digest_date TEXT, digest_type TEXT,
    digest_rank INTEGER, category TEXT, why_pick TEXT, takeaways_json TEXT, digest_md TEXT,
    quote TEXT, one_liner TEXT, read_minutes INTEGER, summary_only INTEGER,
    UNIQUE(feed_id, offset)
);
CREATE INDEX IF NOT EXISTS by_digest ON stories(digest_date, digest_rank);
CREATE TABLE IF NOT EXISTS digests (
    digest_date TEXT PRIMARY KEY, title TEXT, candidate_count INTEGER, selected_count INTEGER,
    read_minutes INTEGER, overview TEXT, themes_json TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
"""


class ReadingStore:
    def __init__(self, db_path="reading.db"):
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)
        columns = {r["name"] for r in self.conn.execute("PRAGMA table_info(stories)")}
        for name in ("title_zh", "content_zh_html"):
            if name not in columns:
                self.conn.execute(f"ALTER TABLE stories ADD COLUMN {name} TEXT")
        self.fts = True
        try:
            self.conn.execute(
                "CREATE VIRTUAL TABLE IF NOT EXISTS stories_fts "
                "USING fts5(title, body, tokenize='unicode61')"
            )
        except sqlite3.OperationalError as exc:
            if "no such module: fts5" not in str(exc):
                raise
            self.fts = False

    def sync_feeds(self, feeds):
        with self.conn:
            self.conn.execute("DELETE FROM feeds")
            self.conn.executemany(
                """
                INSERT INTO feeds(
                    feed_id,title,url,group_name,status,dryness,dt_latest_story_published
                )
                VALUES(?,?,?,?,?,?,?)
            """,
                [
                    tuple(
                        f.get(k)
                        for k in (
                            "id",
                            "title",
                            "url",
                            "group",
                            "status",
                            "dryness",
                            "dt_latest_story_published",
                        )
                    )
                    for f in feeds
                ],
            )

    def noise_sources(self):
        """仅统计本地记录的近 30 天候选。"""
        return [
            dict(row)
            for row in self.conn.execute("""
            SELECT feed_id, feed_title, count(*) AS candidates FROM stories
            WHERE first_seen_at >= datetime('now','-30 days')
            GROUP BY feed_id HAVING count(digest_type)=0
            ORDER BY candidates DESC
        """)
        ]

    def _index(self, key):
        if not self.fts:
            return
        row = self.conn.execute(
            "SELECT * FROM stories WHERE feed_id=? AND offset=?", key
        ).fetchone()
        body = "\n".join(
            row[k] or ""
            for k in (
                "summary",
                "content_text",
                "why_pick",
                "takeaways_json",
                "digest_md",
                "quote",
                "one_liner",
            )
        )
        title = (row["title"] or "") + "\n" + (row["title_zh"] or "")
        if row["content_zh_html"]:
            body += "\n" + plain_text(row["content_zh_html"])
        self.conn.execute(
            "INSERT OR REPLACE INTO stories_fts(rowid,title,body) VALUES(?,?,?)",
            (row["id"], tokens(title), tokens(body)),
        )

    def save_stories(self, stories):
        with self.conn:
            for item in stories:
                feed = item["feed"]
                key = feed["id"], item["offset"]
                data = {
                    k: item[k]
                    for k in (
                        "title",
                        "author",
                        "link",
                        "image_url",
                        "audio_url",
                        "iframe_url",
                        "dt_published",
                        "dt_created",
                        "summary",
                        "is_favorited",
                    )
                    if k in item
                }
                data.update(feed_title=feed.get("title"), feed_group=feed.get("group"))
                if "content" in item:
                    content = item["content"] or ""
                    data.update(content_html=content, content_text=plain_text(content))
                fields = ",".join(data)
                values = ",".join("?" for _ in data)
                updates = ",".join(f"{k}=excluded.{k}" for k in data)
                # 只比较本次返回的原文字段，元数据同步不能清掉未变化的译文。
                changed = " OR ".join(
                    f"{k} IS NOT excluded.{k}" for k in ("title", "content_html") if k in data
                )
                if changed:
                    for field in ("title_zh", "content_zh_html"):
                        updates += f",{field}=CASE WHEN {changed} THEN NULL ELSE {field} END"
                self.conn.execute(
                    f"""INSERT INTO stories(feed_id,offset,{fields}) VALUES(?,?,{values})
                    ON CONFLICT(feed_id,offset) DO UPDATE SET {updates}""",
                    (*key, *data.values()),
                )
                self._index(key)

    def save_translation(self, feed_id, offset, title_zh, content_zh_html):
        if not title_zh.strip() or not plain_text(content_zh_html):
            raise ValueError("请提供中文标题和正文译文")
        key = feed_id, offset
        with self.conn:
            result = self.conn.execute(
                """UPDATE stories SET title_zh=?, content_zh_html=?
                WHERE feed_id=? AND offset=? AND content_text<>''""",
                (title_zh.strip(), content_zh_html, *key),
            )
            if not result.rowcount:
                raise ValueError(f"{key} 缺少原文，请先 fetch")
            self._index(key)

    def candidates(self, stories):
        since = (datetime.now(BEIJING).date() - timedelta(days=6)).isoformat()
        # 每篇仅归属一期，不能让新一期覆盖往期导读。不同文章的同一链接只在近七天去重。
        links = {
            row[0]
            for row in self.conn.execute(
                "SELECT link FROM stories WHERE digest_date>=?",
                (since,),
            )
        }
        keys = set()
        result = []
        for item in stories:
            key = item["feed"]["id"], item["offset"]
            link = item.get("link")
            if key in keys or (link and link in links):
                continue
            if self.conn.execute(
                "SELECT 1 FROM stories WHERE feed_id=? AND offset=? AND digest_date IS NOT NULL",
                key,
            ).fetchone():
                continue
            keys.add(key)
            links.add(link)
            result.append(item)
        self.save_stories(result)
        return result

    def search(self, keyword, limit=20):
        words = keyword.split()
        if not words or limit < 1:
            raise ValueError("请输入关键词并使用正数上限")
        if self.fts:
            query = " AND ".join(
                '"' + tokens(w).replace('"', '""') + '"' for w in words
            )
            rows = self.conn.execute(
                """SELECT s.* FROM stories_fts JOIN stories s
                ON s.id=stories_fts.rowid WHERE stories_fts MATCH ?
                ORDER BY bm25(stories_fts,5.0,1.0) LIMIT ?""",
                (query, limit),
            )
        else:
            body = " || ' ' || ".join(
                f"coalesce({k},'')"
                for k in (
                    "title",
                    "title_zh",
                    "content_zh_html",
                    "summary",
                    "content_text",
                    "why_pick",
                    "takeaways_json",
                    "digest_md",
                    "quote",
                    "one_liner",
                )
            )
            where = " AND ".join(f"instr(lower({body}),lower(?))>0" for _ in words)
            rows = self.conn.execute(
                f"SELECT * FROM stories WHERE {where} LIMIT ?", (*words, limit)
            )
        return [dict(row) for row in rows]

    def save_digest(self, payload):
        day = date.fromisoformat(payload["date"]).isoformat()
        picks = payload["featured"]
        with self.conn:
            self.conn.execute(
                """INSERT OR REPLACE INTO digests
                (digest_date,title,candidate_count,selected_count,read_minutes,overview,themes_json)
                VALUES(?,?,?,?,?,?,?)""",
                (
                    day,
                    payload.get("title", "蚁阅·每日精选"),
                    int(payload["candidate_count"]),
                    len(picks),
                    int(payload.get("read_minutes", 0)),
                    payload.get("overview"),
                    json.dumps(payload.get("themes", []), ensure_ascii=False),
                ),
            )
            old = self.conn.execute(
                "SELECT feed_id,offset FROM stories WHERE digest_date=?", (day,)
            ).fetchall()
            self.conn.execute(
                """UPDATE stories SET digest_date=NULL,digest_type=NULL,digest_rank=NULL,
                category=NULL,why_pick=NULL,takeaways_json=NULL,digest_md=NULL,quote=NULL,one_liner=NULL,
                read_minutes=NULL,summary_only=NULL WHERE digest_date=?""",
                (day,),
            )
            for key in old:
                self._index(key)
            quick = payload.get("quick_reads", payload.get("others", []))
            for kind, items in (("featured", picks), ("quick", quick)):
                for rank, item in enumerate(items, 1):
                    if (
                        kind == "quick" and "quick_reads" in payload
                        and not (item.get("one_liner") or "").strip()
                    ):
                        raise ValueError("速读需要提供摘要 one_liner")
                    if item.get("summary_only"):
                        raise ValueError("仅有摘要，请补抓完整正文")
                    key = item["feed_id"], item["offset"]
                    result = self.conn.execute(
                        """UPDATE stories SET digest_date=?,digest_type=?,
                        digest_rank=?,category=?,why_pick=?,takeaways_json=?,digest_md=?,quote=?,
                        one_liner=?,read_minutes=? WHERE feed_id=? AND offset=?
                        AND digest_date IS NULL AND content_text<>''""",
                        (
                            day,
                            kind,
                            rank,
                            item.get("category"),
                            item.get("why_pick"),
                            json.dumps(item.get("takeaways", []), ensure_ascii=False),
                            item.get("digest_md"),
                            item.get("quote"),
                            item.get("one_liner"),
                            int(item.get("read_minutes", 0)),
                            *key,
                        ),
                    )
                    if not result.rowcount:
                        raise ValueError(
                            f"{key} 缺少文章或正文，或已归入其他条目。请检查 fetch 结果及往期记录"
                        )
                    self._index(key)
        return day

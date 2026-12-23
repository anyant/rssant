import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta
from pathlib import Path

from rssant_kit import ReadingStore, RssantClient, render_all
from rssant_kit.render import dates
from rssant_kit.store import BEIJING, plain_text


def story_key(value):
    feed_id, offset = value.rsplit(":", 1)
    return {"feed_id": feed_id, "offset": int(offset)}


def arguments():
    parser = argparse.ArgumentParser(prog="rssant.pyz")
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init", help="初始化阅读工作区")
    init.add_argument("--origin", required=True)
    init.add_argument("--token", required=True)
    commands.add_parser("feeds", help="更新订阅健康快照")
    candidates = commands.add_parser("candidates", help="获取近期未读候选")
    candidates.add_argument("--days", type=int, default=1)
    candidates.add_argument("--limit", type=int, default=200)
    candidates.add_argument("--fallback-unread", action="store_true")
    fetch = commands.add_parser("fetch", help="下载正文到 reading.db")
    fetch.add_argument("keys", type=story_key, nargs="+", metavar="feed_id:offset")
    fetch.add_argument("--fulltext", action="store_true")
    translate = commands.add_parser("translate", help="保存文章的中文译文")
    translate.add_argument("key", type=story_key, metavar="feed_id:offset")
    translate.add_argument("--title-zh", required=True)
    translate.add_argument("--html-file", type=Path, required=True)
    render = commands.add_parser("render", help="生成静态阅读页")
    source = render.add_mutually_exclusive_group()
    source.add_argument("--input", type=Path)
    source.add_argument("--date")
    source.add_argument("--all", action="store_true")
    render.add_argument("--out-dir", default=".")
    render.add_argument("--standalone", action="store_true")
    read = commands.add_parser("mark-read", help="批量标记已读")
    read.add_argument("keys", type=story_key, nargs="+", metavar="feed_id:offset")
    read.add_argument("--unread", action="store_true")
    favorite = commands.add_parser("favorite", help="收藏文章")
    favorite.add_argument("key", type=story_key, metavar="feed_id:offset")
    favorite.add_argument("--off", action="store_true")
    search = commands.add_parser("search", help="搜索本地文章")
    search.add_argument("keyword")
    search.add_argument("--limit", type=int, default=20)
    return parser.parse_args()


def feeds(client, store):
    items = client.post("feed.query")["feeds"]
    store.sync_feeds(items)
    cutoff = (datetime.now(BEIJING) - timedelta(days=180)).timestamp()
    counts = {"error": 0, "stale": 0, "normal": 0}
    result = []
    for f in items:
        latest = f.get("dt_latest_story_published")
        health = "normal"
        if f["status"] == "error" or not latest or not f.get("total_storys"):
            health = "error"
        elif datetime.fromisoformat(latest.replace("Z", "+00:00")).timestamp() < cutoff:
            health = "stale"
        counts[health] += 1
        result.append(
            {
                "id": f["id"],
                "title": f.get("title"),
                "group": f.get("group"),
                "health": health,
                "status": f["status"],
                "response_status": f.get("response_status"),
                "dt_latest_story_published": latest,
            }
        )
    return {"total": len(items), "counts": counts, "feeds": result}


def run(args):
    command = args.command
    config = Path("config.json")
    store = ReadingStore()
    if command == "init":
        settings = {"origin": args.origin.rstrip("/"), "token": args.token}
        if config.exists():
            previous = json.loads(config.read_text(encoding="utf8"))
            if previous["origin"] != settings["origin"]:
                raise ValueError("不同站点请使用独立工作区")
        with os.fdopen(
            os.open(config, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w"
        ) as fp:
            json.dump(settings, fp)
        Path("preferences.md").touch(exist_ok=True)
        return {"origin": settings["origin"], "fts5": store.fts}
    if command == "translate":
        store.save_translation(
            **args.key,
            title_zh=args.title_zh,
            content_zh_html=args.html_file.read_text(encoding="utf8"),
        )
        return args.key
    if command == "search":
        rows = store.search(args.keyword, args.limit)
        return {
            "stories": [
                {k: r[k] for k in ("feed_id", "offset", "title", "link", "digest_date")}
                for r in rows
            ]
        }
    if command == "render":
        reading = None
        sync_error = None
        if config.exists():
            try:
                signer = RssantClient(**json.loads(config.read_text(encoding="utf8")))
                reading = {"api": signer.base, "sign": signer.sign_reading_token}
            except (OSError, ValueError, KeyError, TypeError) as exc:
                sync_error = str(exc)
        day = args.date
        if args.input:
            day = store.save_digest(json.loads(args.input.read_text(encoding="utf8")))
        if not day and not args.all:
            day = next(iter(dates(store)), None)
        if args.input and not args.standalone:
            day = None  # 新的一期也要出现在每个往期页的导航中
        result = {
            "files": render_all(
                store, args.out_dir, digest_date=day, standalone=args.standalone,
                reading=reading,
            ),
            "sync": reading is not None,
        }
        if sync_error:
            result["sync_error"] = sync_error
        return result
    client = RssantClient(**json.loads(config.read_text(encoding="utf8")))
    if command == "feeds":
        return feeds(client, store)
    if command == "candidates":
        items = store.candidates(client.candidates(args.days, args.limit))
        if not items and args.fallback_unread:
            items = store.candidates(client.unread_candidates(args.limit))
        return {"total": len(items), "storys": items}
    if command == "fetch":
        items = list(client.fetch(args.keys, args.fulltext))
        store.save_stories(items)
        result = []
        for item in items:
            text = plain_text(item.get("content"))
            fields = ("feed", "offset", "title", "summary", "accept", "response_status")
            entry = {k: item[k] for k in fields if k in item}
            entry.update(content_length=len(text), content_preview=text[:600])
            result.append(entry)
        return {"storys": result}
    if command == "mark-read":
        return client.post(
            "story.set_read_batch", storys=args.keys, is_read=not args.unread
        )
    if command == "favorite":
        result = client.post(
            "story.set_favorited", **args.key, is_favorited=not args.off
        )
        with store.conn:
            store.conn.execute(
                "UPDATE stories SET is_favorited=? WHERE feed_id=? AND offset=?",
                (result["is_favorited"], args.key["feed_id"], args.key["offset"]),
            )
        return result


if __name__ == "__main__":
    try:
        print(json.dumps(run(arguments()), ensure_ascii=False, separators=(",", ":")))
    except (ValueError, KeyError, OSError, RuntimeError, sqlite3.Error) as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        sys.exit(1)

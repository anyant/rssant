import json
import sqlite3
import subprocess
import sys
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from django.test import SimpleTestCase

from rssant_api.ai_reading_kit.rssant_kit import (
    ReadingStore,
    RssantClient,
    render_digest,
)
from rssant_api.ai_reading_kit.rssant_kit.reading_token import sign_reading_token


class ReadingTests(SimpleTestCase):
    def test_package(self):
        response = self.client.get('/docs/ai-reading/rssant.pyz')
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response['Content-Type'], 'application/octet-stream')
        with TemporaryDirectory() as folder:
            package = Path(folder) / 'rssant.pyz'
            package.write_bytes(response.content)
            with ZipFile(package) as archive:
                self.assertIn('rssant_kit/template.html', archive.namelist())
                self.assertNotIn('config.json', archive.namelist())
            result = subprocess.check_output([
                sys.executable, str(package), 'init', '--origin', 'https://example.org',
                '--token', 'test',
            ], cwd=folder)
            self.assertEqual(json.loads(result)['origin'], 'https://example.org')

    def test_digest(self):
        store = ReadingStore(':memory:')
        day = date.today().isoformat()
        story = dict(feed=dict(id='abc', title='周刊'), offset=1, title='SQLite 中文检索',
                     link='https://example.org', content='<p>全表扫描</p>')
        store.save_stories([story])
        item = dict(feed_id='abc', offset=1, why_pick='缓存</script>')
        payload = dict(date=day, candidate_count=1, featured=[item])
        other = dict(story, offset=3, title='周报', content='要闻', link='https://example.org/3')
        store.save_stories([other])
        payload.update(others=[dict(feed_id='abc', offset=3)])
        store.save_digest(payload)
        self.assertFalse(store.candidates([other]))
        store.save_digest(payload)
        self.assertFalse(store.candidates([story, dict(story, offset=2)]))
        for term in ['中', '缓存', '全表扫', 'SQLite 中文']:
            self.assertEqual(len(store.search(term)), 1)
        self.assertFalse(store.search('中检'))
        page = render_digest(store, day, standalone=True)
        self.assertIn(r'<p>全表扫描<\/p>', page)
        self.assertNotIn('缓存</script>', page)
        with self.assertRaises(ValueError):
            store.save_digest(dict(payload, featured=[dict(item, offset=99)]))
        self.assertEqual(render_digest(store, day, standalone=True), page)
        store.save_digest(dict(payload, featured=[]))
        self.assertFalse(store.search('缓存'))
        self.assertIn('"featured":[]', render_digest(store, day))

    def test_translation_and_quick_reads(self):
        store = ReadingStore(':memory:')
        item = dict(feed_id='abc', offset=1, one_liner='短讯')
        story = dict(feed=dict(id='abc'), offset=1, title='Cloud',
                     content='<p>Network</p>')
        store.save_stories([story])
        store.save_translation('abc', 1, '云端', '<p>数据传输</p>')
        store.save_stories([story])
        for term in ('Cloud', 'Network', '云端', '数据传输'):
            self.assertEqual(len(store.search(term)), 1)
        day = store.save_digest(dict(date='2026-12-21', featured=[],
                                     candidate_count=1, quick_reads=[item]))
        with self.assertRaisesRegex(ValueError, 'one_liner'):
            store.save_digest(dict(date=day, featured=[], candidate_count=1,
                                   quick_reads=[dict(item, one_liner=' ')]))
        self.assertFalse(store.noise_sources())
        page = render_digest(store, day)
        self.assertIn('data-theme="sepia"', page)
        self.assertLess(
            page.index('data-theme-btn="sepia"'),
            page.index('data-theme-btn="light"'),
        )
        self.assertIn('"quick_reads":[{', page)
        self.assertIn('"title":"云端"', page)
        self.assertIn('"title_orig":"Cloud"', page)
        self.assertIn(r'"content_orig_html":"<p>Network<\/p>"', page)
        self.assertIn(r'"content_html":"<p>数据传输<\/p>"', page)
        store.save_stories([dict(story, content='<p>Changed</p>')])
        self.assertFalse(store.search('数据传输'))
        self.assertNotIn('"title":"云端"', render_digest(store, day))

    def test_missing_body(self):
        store = ReadingStore(':memory:')
        item = dict(feed_id='abc', offset=1, one_liner='摘要')
        story = dict(feed=dict(id='abc'), offset=1, summary='摘要')
        for content in (None, '', '<p> &nbsp; </p>'):
            store.save_stories([dict(story, content=content)])
            for kind in ('featured', 'quick_reads'):
                payload = dict(date='2026-12-21', featured=[], candidate_count=1)
                payload[kind] = [item]
                with self.assertRaises(ValueError):
                    store.save_digest(payload)
            with self.assertRaises(ValueError):
                store.save_translation('abc', 1, '标题', '<p>译文</p>')
        self.assertFalse(store.conn.execute('SELECT * FROM digests').fetchall())

    def test_upgrade_legacy_digest(self):
        from rssant_api.ai_reading_kit.rssant_kit.store import SCHEMA

        with TemporaryDirectory() as folder:
            db = Path(folder) / 'old.db'
            conn = sqlite3.connect(db)
            conn.executescript(SCHEMA)
            conn.executescript("""
                INSERT INTO digests(digest_date,title,candidate_count)
                    VALUES('2026-12-20','旧刊',1);
                INSERT INTO stories(feed_id,offset,title,summary,digest_type,digest_date)
                    VALUES('a',2,'旧文章','仅有摘要','others','2026-12-20');
            """)
            conn.close()
            for _ in range(2):
                store = ReadingStore(db)
                page = render_digest(store, '2026-12-20')
                self.assertIn('"quick_reads":[{', page)
                self.assertIn('"summary_only":true', page)
                self.assertIn('"content_html":"仅有摘要"', page)
                store.conn.close()

    def test_reading_sync_render(self):
        store = ReadingStore(':memory:')
        story = dict(feed=dict(id='abc', title='周刊'), offset=1, title='文章',
                     link='https://example.org', content='<p>正文</p>')
        store.save_stories([story])
        store.save_digest(dict(date='2026-12-23', candidate_count=1,
                               featured=[dict(feed_id='abc', offset=1)]))
        token = sign_reading_token('user-token', 'abc', 1)
        page = render_digest(store, '2026-12-23', reading={
            'api': 'https://rssant.test/api/v1/',
            'sign': lambda feed_id, offset: sign_reading_token(
                'user-token', feed_id, offset),
        })
        self.assertIn('"reading_api":"https://rssant.test/api/v1/"', page)
        self.assertIn(f'"read_token":"{token}"', page)
        self.assertIn('"feed_id":"abc"', page)
        self.assertIn('"offset":1', page)
        self.assertNotIn('user-token', page)
        plain = render_digest(store, '2026-12-23')
        self.assertNotIn('"reading_api":', plain)
        self.assertNotIn('"read_token":', plain)
        with self.assertRaises(ValueError):
            render_digest(store, '2026-12-23', reading={'api': 'https://x/'})

    def test_candidates_api(self):
        class FakeClient(RssantClient):
            def __init__(self, recent=(), feeds=()):
                super().__init__('https://example.org', 'token')
                self.recent = list(recent)
                self.feeds = list(feeds)
                self.calls = []

            def post(self, path, **payload):
                self.calls.append((path, payload))
                if path == 'story.query_recent':
                    return {'storys': self.recent}
                if path == 'feed.query':
                    return {'feeds': self.feeds}
                if path == 'story.query_unread_batch':
                    return {'storys': [
                        {'feed': {'id': x['feed_id']}, 'offset': i}
                        for i, x in enumerate(payload['storys'])
                    ]}
                raise AssertionError(path)

        client = FakeClient()
        self.assertEqual(client.candidates(1, 200), [])
        self.assertEqual([c[0] for c in client.calls], ['story.query_recent'])
        feeds = [{'id': f'feed-{i}'} for i in range(51)]
        client = FakeClient(feeds=feeds)
        items = client.unread_candidates(3)
        self.assertEqual(len(items), 3)
        batch_calls = [c for c in client.calls if c[0] == 'story.query_unread_batch']
        self.assertEqual(len(batch_calls), 1)
        self.assertEqual(len(batch_calls[0][1]['storys']), 50)
        client = FakeClient(feeds=feeds)
        self.assertEqual(len(client.unread_candidates(60)), 51)
        self.assertEqual(
            [len(c[1]['storys']) for c in client.calls
             if c[0] == 'story.query_unread_batch'],
            [50, 1],
        )

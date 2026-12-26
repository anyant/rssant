import json
import sqlite3
import subprocess
import sys
from datetime import datetime
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from zipfile import ZipFile

from django.test import SimpleTestCase

from rssant_api.ai_reading_kit.rssant_kit import (
    ReadingStore,
    RssantClient,
    render_custom_digest,
    render_digest,
)
from rssant_api.ai_reading_kit.rssant_kit import client as client_module
from rssant_api.ai_reading_kit.rssant_kit.client import (
    CLIENT_PUBLISHED_AT,
    CLIENT_VERSION,
)
from rssant_api.ai_reading_kit.rssant_kit.reading_token import sign_reading_token
from rssant_api.toolkit_upgrade import upgrade_required_message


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
        self.assertIn(r'<p>全表扫描</p>', page)
        self.assertNotIn('缓存</script>', page)
        with self.assertRaises(ValueError):
            store.save_digest(dict(payload, featured=[dict(item, offset=99)]))
        self.assertEqual(render_digest(store, day, standalone=True), page)
        store.save_digest(dict(payload, featured=[]))
        self.assertFalse(store.search('缓存'))
        self.assertNotIn('id="grp-featured"', render_digest(store, day))

    def test_static_articles(self):
        body = (
            '</div><style>body {display:none}</style><script>alert(1)</script>'
            '<a href="#note">注</a><a name="note">内容</a>'
            '<img src="../pic.jpg" onerror="alert(1)"><a href="javascript:alert(1)">链接</a>'
            '<img srcset="/a,w_400.jpg 400w, /b.jpg 800w">'
            '<div><b>未闭合'
        )
        story = dict(title='A&B', link='https://example.org/a/b', content_html=body)
        translated = dict(story, title_zh='译文', content_zh_html=body)
        page = render_custom_digest({}, [translated], [story])
        self.assertNotIn('alert(1)', page)
        self.assertNotIn('body {display:none}', page)
        self.assertNotIn('digest-data', page)
        self.assertIn('href="#story-q-1"', page)
        self.assertIn('A&amp;B', page)
        for prefix in ('f-1', 'orig-f-1', 'q-1'):
            self.assertIn(f'href="#{prefix}-note"', page)
            self.assertIn(f'name="{prefix}-note"', page)
        self.assertEqual(page.count('未闭合</b></div>'), 3)
        self.assertEqual(page.count('src="https://example.org/pic.jpg" loading="lazy"'), 3)
        self.assertIn('srcset="https://example.org/a,w_400.jpg 400w, https://example.org/b.jpg 800w"', page)
        self.assertIn('本期暂无入选文章', render_custom_digest({}, []))
        custom = render_custom_digest({}, [], others=[story], template_html='__DIGEST_JSON__')
        self.assertEqual(json.loads(custom)['quick_reads'][0]['content_html'], body)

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
        self.assertIn('id="story-q-1"', page)
        self.assertIn('>云端</', page)
        self.assertIn('>Cloud</', page)
        self.assertIn(r'<p>Network</p>', page)
        self.assertIn(r'<p>数据传输</p>', page)
        store.save_stories([dict(story, content='<p>Changed</p>')])
        self.assertFalse(store.search('数据传输'))
        self.assertNotIn('>云端</', render_digest(store, day))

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
                self.assertIn('id="story-q-1"', page)
                self.assertIn('>原文摘要</', page)
                self.assertIn('>仅有摘要</', page)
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
        self.assertIn('data-reading-api="https://rssant.test/api/v1/"', page)
        self.assertIn(f'data-read-token="{token}"', page)
        self.assertIn('data-feed-id="abc"', page)
        self.assertIn('data-offset="1"', page)
        self.assertNotIn('user-token', page)
        plain = render_digest(store, '2026-12-23')
        self.assertNotIn('data-reading-api=', plain)
        self.assertNotIn('data-read-token=', plain)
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


class ToolkitUpgradeTests(SimpleTestCase):
    def setUp(self):
        client_module.ai_app.cache_clear()
        client_module._upgrade_notified = False

    def tearDown(self):
        client_module.ai_app.cache_clear()
        client_module._upgrade_notified = False

    def test_constants_format(self):
        self.assertRegex(CLIENT_VERSION, r'^\d{4}\.\d{2}\.\d{2}$')
        datetime.strptime(CLIENT_VERSION, '%Y.%m.%d')
        self.assertRegex(
            CLIENT_PUBLISHED_AT, r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$')
        datetime.strptime(CLIENT_PUBLISHED_AT, '%Y-%m-%dT%H:%M:%SZ')

    def test_detect_ai_app_prefixes(self):
        cases = {
            'DSH_HOME': 'deepseek_harness',
            'WORKBUDDY_APP': 'workbuddy',
            'CODEBUDDY_X': 'workbuddy',
            'DOUBAO_X': 'doubao',
            'CLAUDECODE': 'claude_code',
            'CLAUDE_CODE_X': 'claude_code',
            'CODEX_X': 'codex',
            'CURSOR_X': 'cursor',
            'KIMI_X': 'kimi',
            'TRAE_X': 'trae',
            'GEMINI_CLI_X': 'gemini_cli',
            'OPENCODE_X': 'opencode',
        }
        for name, expected in cases.items():
            self.assertEqual(client_module.detect_ai_app({name: '1'}), expected, name)
        self.assertEqual(client_module.detect_ai_app({'PATH': '/bin'}), '')
        self.assertEqual(client_module.detect_ai_app({'PATH': 'DSH_'}), '')
        self.assertEqual(client_module.detect_ai_app({'dsh_shell': '1'}), 'deepseek_harness')
        self.assertEqual(
            client_module.detect_ai_app({'DOUBAO_X': '1', 'DSH_HOME': '/x'}),
            'deepseek_harness',
        )

    def test_client_header_fields_and_ai_app(self):
        with patch.object(client_module, 'ai_app', return_value=''):
            client = RssantClient('https://example.org', 'token')
        header = client.headers['X-Rssant-Client']
        self.assertNotIn('ai_app=', header)
        fields = dict(part.split('=', 1) for part in header.split('; '))
        self.assertEqual(fields['version'], CLIENT_VERSION)
        self.assertIn('python', fields)
        self.assertIn('platform', fields)
        with patch.object(client_module, 'ai_app', return_value='deepseek_harness'):
            client = RssantClient('https://example.org', 'token')
        self.assertIn('ai_app=deepseek_harness', client.headers['X-Rssant-Client'])

    def test_ai_app_detected_once_per_process(self):
        with patch.object(client_module, 'detect_ai_app', return_value='doubao') as detect:
            first = RssantClient('https://example.org', 'a')
            second = RssantClient('https://example.org', 'b')
        self.assertEqual(detect.call_count, 1)
        self.assertIn('ai_app=doubao', first.headers['X-Rssant-Client'])
        self.assertIn('ai_app=doubao', second.headers['X-Rssant-Client'])

    def test_upgrade_notice_printed_once_per_process(self):
        client = RssantClient('https://example.org', 'token')
        headers = {'X-Rssant-Notice': 'type=upgrade; version=2099.01.01'}
        with patch.object(client, '_request', return_value=(200, b'{}', headers)), \
                patch('sys.stderr') as stderr:
            self.assertEqual(client.post('feed.query'), {})
            self.assertEqual(client.post('feed.query'), {})
        output = ''.join(call.args[0] for call in stderr.write.call_args_list)
        self.assertEqual(output.count('蚁阅工具包有新版本'), 1)
        self.assertIn('蚁阅工具包有新版本 2099.01.01', output)
        self.assertIn('工具包路径 /docs/ai-reading/rssant.pyz', output)
        self.assertIn('阅读指南路径 /docs/ai-reading.md', output)

    def test_upgrade_required_error_message_not_truncated(self):
        client = RssantClient('https://example.org', 'token')
        message = upgrade_required_message()
        body = json.dumps(
            {'code': 'upgrade_required', 'message': message},
            ensure_ascii=False,
        ).encode()
        with patch.object(client, '_request', return_value=(426, body, {})):
            with self.assertRaises(RuntimeError) as ctx:
                client.post('feed.query')
        error = str(ctx.exception)
        self.assertIn('feed.query HTTP 426', error)
        self.assertLessEqual(len(body.decode('utf8')), 300)
        payload = json.loads(error.split('HTTP 426 ', 1)[1])
        self.assertEqual(payload['code'], 'upgrade_required')
        self.assertEqual(payload['message'], message)

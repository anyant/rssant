import json
import subprocess
import sys
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from django.test import SimpleTestCase

from rssant_api.ai_reading_kit.rssant_kit import ReadingStore, render_digest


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

from datetime import timedelta

from django.test import SimpleTestCase
from django.utils.timezone import now

from rssant_api.vip import filter_story_dicts


class VipCutoffTests(SimpleTestCase):
    def test_filter_keeps_storys_without_publish_date(self):
        storys = [{'id': 1}, {'id': 2, 'dt_published': now() - timedelta(days=1)}]
        self.assertEqual(len(filter_story_dicts(None, storys)), 2)

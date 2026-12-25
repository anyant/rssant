from datetime import timedelta

from django.test import RequestFactory, SimpleTestCase
from django.utils.timezone import now
from rest_framework.response import Response

from rssant.middleware.access import RssantAccessLogMiddleware
from rssant_api.vip import filter_story_dicts


class VipCutoffTests(SimpleTestCase):
    def test_filter_keeps_storys_without_publish_date(self):
        storys = [{'id': 1}, {'id': 2, 'dt_published': now() - timedelta(days=1)}]
        self.assertEqual(len(filter_story_dicts(None, storys)), 2)

    def test_old_client_gets_upgrade_notice(self):
        request = RequestFactory().get(
            '/api/v1/feed.query',
            HTTP_X_RSSANT_CLIENT='version=2026.12.24; python=3.8.12; platform=linux-x86_64',
        )
        middleware = RssantAccessLogMiddleware(lambda request: Response({}))
        response = middleware(request)
        self.assertEqual(
            response['X-Rssant-Notice'],
            'type=upgrade; version=2026.12.25',
        )

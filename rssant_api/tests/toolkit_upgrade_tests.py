import json
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from django.contrib.auth.models import User
from django.test import TestCase
from django.utils import timezone as django_timezone
from rest_framework.authtoken.models import Token

from rssant_api import toolkit_upgrade
from rssant_api.activity import current_dt
from rssant_api.ai_reading_kit.rssant_kit.client import (
    CLIENT_PUBLISHED_AT,
    CLIENT_VERSION,
)
from rssant_api.models import Feed, FeedStatus, UserDailyActivity, UserFeed
from rssant_api.models.user_profile import UserProfile
from rssant_common.unionid import encode
from rssant_config import CONFIG

AI_UA = 'python-httpx/0.27.0'
WEB_UA = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36'
PUBLISHED_AT = datetime.strptime(
    CLIENT_PUBLISHED_AT, '%Y-%m-%dT%H:%M:%SZ',
).replace(tzinfo=timezone.utc)
GRACE_END = PUBLISHED_AT + timedelta(days=toolkit_upgrade.UPGRADE_GRACE_DAYS)
DEADLINE = toolkit_upgrade.LEGACY_UPGRADE_DEADLINE


def at(moment):
    return patch.object(toolkit_upgrade, 'utc_now', return_value=moment)


class ToolkitUpgradeUnitTestCase(TestCase):
    def test_parse_client_header(self):
        info = toolkit_upgrade.parse_client_header(None)
        self.assertFalse(info.has_header)
        self.assertIsNone(info.version)
        self.assertIsNone(info.ai_app)
        info = toolkit_upgrade.parse_client_header('')
        self.assertTrue(info.has_header)
        self.assertIsNone(info.version)
        info = toolkit_upgrade.parse_client_header(
            ' Version=2026.12.25 ; python=3.11.9; platform=linux-x86_64; '
            'junk; =bad; unknown=1; ai_app=doubao; ai_app=workbuddy'
        )
        self.assertTrue(info.has_header)
        self.assertEqual(info.version, '2026.12.25')
        self.assertEqual(info.ai_app, 'doubao')
        for value in ('', 'bad', '2024.02.31', '2026.1.1', '2026.12.250', '2026.12.25x'):
            info = toolkit_upgrade.parse_client_header('version=' + value)
            self.assertTrue(info.has_header)
            self.assertIsNone(info.version)
        for value in ('', 'Bad', '1abc', 'a-b', 'a' * 33):
            info = toolkit_upgrade.parse_client_header('ai_app=' + value)
            self.assertIsNone(info.ai_app)
        info = toolkit_upgrade.parse_client_header('ai_app=deepseek_harness')
        self.assertEqual(info.ai_app, 'deepseek_harness')

    def test_decide_upgrade_boundaries(self):
        old = toolkit_upgrade.ClientInfo(has_header=True, version='2026.12.25')
        current = toolkit_upgrade.ClientInfo(
            has_header=True, version=CLIENT_VERSION)
        newer = toolkit_upgrade.ClientInfo(has_header=True, version='2099.01.01')
        invalid = toolkit_upgrade.ClientInfo(has_header=True, version=None)
        legacy = toolkit_upgrade.ClientInfo()
        decide = toolkit_upgrade.decide_upgrade
        self.assertEqual(decide(old, GRACE_END - timedelta(seconds=1)), 'hint')
        self.assertEqual(decide(old, GRACE_END), 'required')
        for info in (current, newer, invalid):
            self.assertEqual(decide(info, GRACE_END + timedelta(days=1)), 'none')
        self.assertEqual(decide(legacy, DEADLINE - timedelta(seconds=1)), 'none')
        self.assertEqual(decide(legacy, DEADLINE), 'required')
        self.assertEqual(decide(legacy, DEADLINE + timedelta(days=1)), 'required')

    def test_upgrade_required_message(self):
        message = toolkit_upgrade.upgrade_required_message()
        self.assertLessEqual(len(message), 300)
        self.assertIn('蚁阅工具包有新版本 ' + CLIENT_VERSION, message)
        self.assertIn('必须升级', message)
        self.assertIn('工具包路径 /docs/ai-reading/rssant.pyz', message)
        self.assertIn('阅读指南路径 /docs/ai-reading.md', message)


class ToolkitUpgradePermissionTestCase(TestCase):
    def setUp(self):
        self.user = User.objects.create_user('upgrade-reader')
        self.token = Token.objects.create(user=self.user)
        self.feed = Feed.objects.create(
            title='Shared', url='https://upgrade.example.org/rss',
            status=FeedStatus.READY, dt_updated=django_timezone.now(),
            total_storys=1,
        )
        self.sub = UserFeed.objects.create(
            user=self.user, feed=self.feed, story_offset=0,
        )
        self.fid = encode(self.user.id, self.feed.id)

    def post(self, path, data=None, ua=AI_UA, header=None, token=None):
        headers = {}
        if ua is not None:
            headers['HTTP_USER_AGENT'] = ua
        if header is not None:
            headers['HTTP_X_RSSANT_CLIENT'] = header
        headers['HTTP_AUTHORIZATION'] = 'Token ' + (
            self.token.key if token is None else token)
        return self.client.post(
            '/api/v1/' + path, json.dumps(data or {}),
            content_type='application/json', **headers,
        )

    def test_legacy_ai_client_before_and_after_deadline(self):
        with at(DEADLINE - timedelta(seconds=1)):
            response = self.post('feed.query', {'detail': False})
        self.assertEqual(response.status_code, 200)
        self.assertIsNone(response.get('X-Rssant-Notice'))
        with at(DEADLINE):
            for path, data in (
                ('feed.query', {'detail': False}),
                ('story.query', {'feed_id': self.fid, 'offset': 0, 'size': 5}),
                ('discover.get', {}),
            ):
                response = self.post(path, data)
                self.assertEqual(response.status_code, 426, path)
                body = response.json()
                self.assertEqual(body['code'], 'upgrade_required')
                self.assertIn('蚁阅工具包有新版本 ' + CLIENT_VERSION, body['message'])
                self.assertIn('/docs/ai-reading/rssant.pyz', body['message'])
                self.assertIn('/docs/ai-reading.md', body['message'])
            reset = self.post('feed.set_all_readed', {'ids': [self.fid]})
        self.assertEqual(reset.status_code, 426)
        self.sub.refresh_from_db()
        self.assertEqual(self.sub.story_offset, 0)

    def test_legacy_client_docs_and_reading_not_blocked(self):
        with at(DEADLINE + timedelta(days=1)):
            for path in ('/docs/ai-reading.md', '/docs/agent.md', '/docs/ai-reading/rssant.pyz'):
                response = self.client.get(path)
                self.assertEqual(response.status_code, 200, path)
            response = self.client.get(
                '/api/v1/reading.mark_read',
                {'feed_id': self.fid, 'offset': 0, 'token': 'bad'})
            self.assertEqual(response.status_code, 401)

    def test_invalid_token_still_403_not_426(self):
        with at(DEADLINE + timedelta(days=1)):
            response = self.post(
                'feed.query', {'detail': False},
                token='invalid-token', header='version=2020.01.01')
            self.assertEqual(response.status_code, 403)
            response = self.post('feed.query', {'detail': False}, token='invalid-token')
            self.assertEqual(response.status_code, 403)

    def test_versioned_old_client_hint_then_required(self):
        header = 'version=2026.12.25; python=3.11.9; platform=linux-x86_64; ai_app=doubao'
        with at(GRACE_END - timedelta(seconds=1)):
            response = self.post('feed.query', {'detail': False}, header=header)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.get('X-Rssant-Notice'),
            'type=upgrade; version=' + CLIENT_VERSION,
        )
        with at(GRACE_END):
            response = self.post('feed.query', {'detail': False}, header=header)
        self.assertEqual(response.status_code, 426)
        self.assertEqual(response.json()['code'], 'upgrade_required')

    def test_current_higher_and_invalid_versions_pass(self):
        moment = DEADLINE + timedelta(days=1)
        for header in (
            '',
            'version=' + CLIENT_VERSION,
            'version=2099.01.01',
            'version=bad',
            'version=',
            'python=3.11.9; platform=linux-x86_64',
        ):
            with at(moment):
                response = self.post('feed.query', {'detail': False}, header=header)
            self.assertEqual(response.status_code, 200, header)
            self.assertIsNone(response.get('X-Rssant-Notice'), header)

    def test_web_requests_never_blocked_or_notified(self):
        moment = DEADLINE + timedelta(days=1)
        for header in (None, 'version=2020.01.01'):
            with at(moment):
                response = self.post(
                    'feed.query', {'detail': False}, ua=WEB_UA, header=header)
                story = self.post(
                    'story.query', {'feed_id': self.fid, 'offset': 0, 'size': 5},
                    ua=WEB_UA, header=header)
                discover = self.post('discover.get', {}, ua=WEB_UA, header=header)
            for resp in (response, story, discover):
                self.assertEqual(resp.status_code, 200)
                self.assertIsNone(resp.get('X-Rssant-Notice'))

    def test_upgrade_check_before_vip(self):
        self.profile = UserProfile.objects.create(
            user=self.user,
            vip_balance=int(django_timezone.now().timestamp()) - 86400,
            vip_info={'home_link': {'url': 'https://example.org/pay'}},
        )
        enabled = patch.object(CONFIG, 'ezrevenue_enable', True)
        enabled.start()
        self.addCleanup(enabled.stop)
        old_header = 'version=2020.01.01'
        with patch.object(UserProfile, 'sync_vip_info', return_value=self.profile):
            with at(GRACE_END - timedelta(seconds=1)):
                response = self.post('feed.query', {'detail': False}, header=old_header)
            self.assertEqual(response.status_code, 402)
            self.assertEqual(response.json()['code'], 'vip_expired')
            self.assertIsNone(response.get('X-Rssant-Notice'))
            with at(GRACE_END):
                response = self.post('feed.query', {'detail': False}, header=old_header)
            self.assertEqual(response.status_code, 426)
            current = self.post(
                'feed.query', {'detail': False},
                header='version=' + CLIENT_VERSION)
            self.assertEqual(current.status_code, 402)

    def test_ai_app_recorded_latest_valid_value(self):
        dt = current_dt()
        with at(GRACE_END - timedelta(seconds=1)):
            self.post(
                'feed.query', {'detail': False},
                header='version=%s; ai_app=doubao' % CLIENT_VERSION)
            row = UserDailyActivity.objects.get(user_id=self.user.id, dt=dt)
            self.assertEqual(row.ai_app, 'doubao')
            self.assertEqual(row.ai_request_count, 1)
            self.post(
                'feed.query', {'detail': False},
                header='version=%s; ai_app=workbuddy' % CLIENT_VERSION)
            row.refresh_from_db()
            self.assertEqual(row.ai_app, 'workbuddy')
            self.post(
                'feed.query', {'detail': False},
                header='version=' + CLIENT_VERSION)
            row.refresh_from_db()
            self.assertEqual(row.ai_app, 'workbuddy')
            self.post(
                'feed.query', {'detail': False},
                header='version=%s; ai_app=Bad' % CLIENT_VERSION)
            row.refresh_from_db()
            self.assertEqual(row.ai_app, 'workbuddy')
            self.assertEqual(row.ai_request_count, 4)

    def test_web_does_not_record_ai_app(self):
        others = User.objects.create_user('upgrade-web')
        other_token = Token.objects.create(user=others)
        feed = Feed.objects.create(
            title='Other', url='https://web.example.org/rss',
            status=FeedStatus.READY, dt_updated=django_timezone.now(),
            total_storys=1,
        )
        UserFeed.objects.create(user=others, feed=feed, story_offset=0)
        with at(GRACE_END - timedelta(seconds=1)):
            response = self.client.post(
                '/api/v1/feed.query', json.dumps({'detail': False}),
                content_type='application/json',
                HTTP_USER_AGENT=WEB_UA,
                HTTP_AUTHORIZATION='Token ' + other_token.key,
                HTTP_X_RSSANT_CLIENT='version=%s; ai_app=doubao' % CLIENT_VERSION,
            )
        self.assertEqual(response.status_code, 200)
        row = UserDailyActivity.objects.get(user_id=others.id)
        self.assertIsNone(row.ai_app)
        self.assertEqual(row.ai_request_count, 0)

    def test_docs_render_version(self):
        for path in ('/docs/agent.md', '/docs/ai-reading.md'):
            response = self.client.get(path)
            self.assertEqual(response.status_code, 200, path)
            content = response.content.decode('utf-8')
            self.assertNotIn('{version}', content)
            self.assertIn('version=' + CLIENT_VERSION, content)
        alias = self.client.get('/docs/daily-digest.md')
        self.assertEqual(
            alias.content, self.client.get('/docs/ai-reading.md').content)

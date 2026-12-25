import datetime
import json
from unittest import mock

import pytest
from django.contrib.auth.models import User
from django.test import RequestFactory, TestCase
from rest_framework.authtoken.models import Token

from rssant_api.activity import (
    CLIENT_AI,
    CLIENT_WEB,
    detect_client,
    get_real_ip,
    record_daily_activity,
)
from rssant_api.ai_reading_kit.rssant_kit.reading_token import sign_reading_token
from rssant_api.models import UserDailyActivity, UserFeed
from rssant_api.models.user_publish import UserPublish
from rssant_api.tests import CLIENT_HEADERS
from rssant_api.tests.story_read_tests import make_feed
from rssant_api.views import story as story_views
from rssant_common.analytics import AnalyticsScript
from rssant_common.unionid import encode
from rssant_config import CONFIG
from rssant_feedlib.fulltext import FulltextAcceptStrategy

WEB_UA = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36'
AI_UA = 'python-httpx/0.27.0'


@pytest.mark.dbtest
class UserDailyActivityTestCase(TestCase):
    def setUp(self):
        self.user = User.objects.create_user('activity', password='test123456')
        self.token = Token.objects.create(user=self.user)
        self.feed = make_feed('https://activity.example.com/feed.xml', total=5)
        UserFeed(user=self.user, feed=self.feed, story_offset=0).save()
        self.feed_unionid = encode(self.user.id, self.feed.id)

    def post(self, path, data, ua=WEB_UA, **extra):
        headers = dict(HTTP_AUTHORIZATION='Token ' + self.token.key)
        if ua is not None:
            headers['HTTP_USER_AGENT'] = ua
        if ua == AI_UA and 'HTTP_X_RSSANT_CLIENT' not in extra:
            headers.update(CLIENT_HEADERS)
        headers.update(extra)
        return self.client.post(
            path, data=json.dumps(data), content_type='application/json',
            **headers,
        )

    def get_activity(self):
        return UserDailyActivity.objects.get(user_id=self.user.id)

    def test_story_get_set_readed_web(self):
        resp = self.post('/api/v1/story.get', {
            'feed_id': self.feed_unionid, 'offset': 0, 'detail': True,
            'set_readed': True,
        }, HTTP_ALI_CDN_REAL_IP='1.2.3.4')
        assert resp.status_code == 200
        row = self.get_activity()
        assert row.web_read_count == 1
        assert row.ai_request_count == 0
        assert row.last_ip == '1.2.3.4'

    def test_story_get_prefetch_not_counted(self):
        resp = self.post('/api/v1/story.get', {
            'feed_id': self.feed_unionid, 'offset': 0, 'detail': True,
            'set_readed': False,
        }, HTTP_ALI_CDN_REAL_IP='1.2.3.4')
        assert resp.status_code == 200
        row = self.get_activity()
        assert row.web_read_count == 0
        assert row.last_ip == '1.2.3.4'

    def test_story_set_read_web(self):
        resp = self.post('/api/v1/story.set_read', {
            'feed_id': self.feed_unionid, 'offset': 1, 'is_read': True,
        }, HTTP_ALI_CDN_REAL_IP='1.2.3.4')
        assert resp.status_code == 200
        assert self.get_activity().web_read_count == 1
        resp = self.post('/api/v1/story.set_read', {
            'feed_id': self.feed_unionid, 'offset': 1, 'is_read': False,
        }, HTTP_ALI_CDN_REAL_IP='1.2.3.4')
        assert resp.status_code == 200
        assert self.get_activity().web_read_count == 1

    def test_feed_set_offset_only_plus_one(self):
        resp = self.post('/api/v1/feed.set_offset', {
            'id': self.feed_unionid, 'offset': 1,
        })
        assert resp.status_code == 200
        assert self.get_activity().web_read_count == 1
        # 跳多篇不计
        resp = self.post('/api/v1/feed.set_offset', {
            'id': self.feed_unionid, 'offset': 3,
        })
        assert resp.status_code == 200
        assert self.get_activity().web_read_count == 1
        # 全部已读（offset 省略）不计
        resp = self.post('/api/v1/feed.set_offset', {'id': self.feed_unionid})
        assert resp.status_code == 200
        assert self.get_activity().web_read_count == 1
        # 批量全读不计
        resp = self.post('/api/v1/feed.set_all_readed', {
            'ids': [self.feed_unionid],
        })
        assert resp.status_code == 200
        assert self.get_activity().web_read_count == 1

    def test_story_query_batch_ai_article_count(self):
        data = {
            'storys': [
                {'feed_id': self.feed_unionid, 'offset': 0, 'limit': 2},
            ],
            'detail': True,
        }
        resp = self.post('/api/v1/story.query_batch', data, ua=AI_UA)
        assert resp.status_code == 200
        row = self.get_activity()
        assert row.ai_request_count == 1
        assert row.ai_article_count == 2
        assert row.web_read_count == 0
        # 浏览器调用 query_batch 不算 AI 出刊，也不算 AI 请求
        resp = self.post('/api/v1/story.query_batch', data, ua=WEB_UA)
        assert resp.status_code == 200
        row = self.get_activity()
        assert row.ai_request_count == 1
        assert row.ai_article_count == 2

    def test_fetch_fulltext_not_ai_article_count(self):
        result = dict(
            response_status=200,
            accept=FulltextAcceptStrategy.REJECT.value,
        )
        with mock.patch.object(
            story_views.API_SERVICE, 'sync_story_fulltext', return_value=result,
        ):
            resp = self.post('/api/v1/story.fetch_fulltext', {
                'feed_id': self.feed_unionid, 'offset': 0,
            }, ua=AI_UA)
        assert resp.status_code == 200
        row = self.get_activity()
        assert row.ai_request_count == 1
        assert row.ai_article_count == 0

    def test_reading_mark_read_counted(self):
        token = sign_reading_token(self.token.key, self.feed_unionid, 2)
        params = {'feed_id': self.feed_unionid, 'offset': 2, 'token': token}
        with self.assertLogs('rssant_api.activity', level='INFO') as cm:
            resp = self.client.get(
                '/api/v1/reading.mark_read', params,
                HTTP_ALI_CDN_REAL_IP='5.6.7.8',
            )
        assert resp.status_code == 200
        row = self.get_activity()
        assert row.ai_request_count == 1
        assert row.ai_read_count == 1
        assert row.web_read_count == 0
        assert row.last_ip == '5.6.7.8'
        logs = '\n'.join(cm.output)
        assert 'ACCESS user_id=' in logs
        assert 'path=/api/v1/reading.mark_read' in logs
        assert 'client=ai' in logs
        # 已读返回 0，仍记请求，不加阅读篇数
        resp = self.client.get(
            '/api/v1/reading.mark_read', params,
            HTTP_ALI_CDN_REAL_IP='5.6.7.8',
        )
        assert resp.status_code == 200
        assert resp.json() == dict(num_updated=0)
        row.refresh_from_db()
        assert row.ai_request_count == 2
        assert row.ai_read_count == 1
        # 无效令牌 401 不记
        with mock.patch('rssant_api.activity.log_access') as log_access:
            resp = self.client.get(
                '/api/v1/reading.mark_read',
                dict(params, token='bad-token'),
            )
        assert resp.status_code == 401
        row.refresh_from_db()
        assert row.ai_request_count == 2
        assert row.ai_read_count == 1
        assert not log_access.called

    def test_publish_story_get_not_counted(self):
        UserFeed.objects.filter(
            user_id=self.user.id, feed_id=self.feed.id,
        ).update(is_publish=True)
        resp = self.post('/api/v1/user_publish.set', {'is_enable': True})
        assert resp.status_code == 200
        unionid = resp.json()['unionid']
        resp = self.post('/api/v1/user_publish.set', {
            'unionid': unionid, 'is_enable': True, 'is_all_public': True,
        })
        assert resp.status_code == 200
        UserPublish.internal_clear_cache()
        UserDailyActivity.objects.all().delete()
        resp = self.post('/api/v1/publish.story_get', {
            'feed_id': self.feed_unionid, 'offset': 0, 'detail': True,
            'set_readed': True,
        }, HTTP_X_RSSANT_PUBLISH=unionid, HTTP_ALI_CDN_REAL_IP='1.2.3.4')
        assert resp.status_code == 200
        assert not UserDailyActivity.objects.exists()

    def test_record_daily_activity_upsert(self):
        dt1 = datetime.date(2026, 1, 2)
        dt2 = datetime.date(2026, 1, 3)
        record_daily_activity(
            self.user.id, dt=dt1, web_read=1, last_ip='1.1.1.1',
        )
        record_daily_activity(
            self.user.id, dt=dt1, web_read=2, ai_request=1, last_ip=None,
        )
        record_daily_activity(
            self.user.id, dt=dt2, ai_article=3, last_ip='2.2.2.2',
        )
        rows = list(UserDailyActivity.objects.filter(
            user_id=self.user.id,
        ).order_by('dt'))
        assert len(rows) == 2
        assert rows[0].dt == dt1
        assert rows[0].web_read_count == 3
        assert rows[0].ai_request_count == 1
        assert rows[0].last_ip == '1.1.1.1'
        assert rows[1].dt == dt2
        assert rows[1].ai_article_count == 3
        assert rows[1].last_ip == '2.2.2.2'

    def test_record_daily_activity_failure_does_not_raise(self):
        with mock.patch('rssant_api.activity.connection') as conn:
            conn.cursor.side_effect = RuntimeError('db down')
            record_daily_activity(self.user.id, web_read=1)
        assert not UserDailyActivity.objects.exists()

    def test_record_daily_activity_ai_app_coalesce(self):
        dt = datetime.date(2026, 1, 4)
        record_daily_activity(self.user.id, dt=dt, ai_app='doubao')
        record_daily_activity(self.user.id, dt=dt, ai_request=1)
        row = UserDailyActivity.objects.get(user_id=self.user.id, dt=dt)
        assert row.ai_app == 'doubao'
        record_daily_activity(self.user.id, dt=dt, ai_app='workbuddy')
        row.refresh_from_db()
        assert row.ai_app == 'workbuddy'
        record_daily_activity(self.user.id, dt=dt, ai_request=1, ai_app=None)
        row.refresh_from_db()
        assert row.ai_app == 'workbuddy'

    def test_access_log_web_and_ai(self):
        with self.assertLogs('rssant_api.activity', level='INFO') as cm:
            resp = self.post('/api/v1/story.query_recent', {
                'feed_id': self.feed_unionid, 'size': 1,
            }, ua=WEB_UA, HTTP_ALI_CDN_REAL_IP='1.2.3.4')
        assert resp.status_code == 200
        logs = '\n'.join(cm.output)
        assert 'ACCESS user_id=' in logs
        assert 'client=web' in logs
        assert 'ip=1.2.3.4' in logs
        assert 'path=/api/v1/story.query_recent' in logs
        with self.assertLogs('rssant_api.activity', level='INFO') as cm:
            resp = self.post('/api/v1/story.query_recent', {
                'feed_id': self.feed_unionid, 'size': 1,
            }, ua=AI_UA)
        assert resp.status_code == 200
        logs = '\n'.join(cm.output)
        assert 'client=ai' in logs
        assert self.get_activity().ai_request_count == 1


class ActivityHelperTestCase(TestCase):
    def test_detect_client(self):
        rf = RequestFactory()
        assert detect_client(rf.get('/', HTTP_USER_AGENT=WEB_UA)) == CLIENT_WEB
        assert detect_client(rf.get('/', HTTP_USER_AGENT=AI_UA)) == CLIENT_AI
        assert detect_client(rf.get('/')) == CLIENT_AI

    def test_get_real_ip_order(self):
        rf = RequestFactory()
        req = rf.get(
            '/', HTTP_ALI_CDN_REAL_IP='1.2.3.4',
            HTTP_X_FORWARDED_FOR='5.6.7.8, 9.9.9.9',
            HTTP_X_REAL_IP='6.7.8.9', REMOTE_ADDR='21.0.0.1',
        )
        assert get_real_ip(req) == '1.2.3.4'
        req = rf.get(
            '/', HTTP_X_FORWARDED_FOR='5.6.7.8, 9.9.9.9',
            REMOTE_ADDR='21.0.0.1',
        )
        assert get_real_ip(req) == '5.6.7.8'
        req = rf.get('/', HTTP_X_REAL_IP='6.7.8.9', REMOTE_ADDR='21.0.0.1')
        assert get_real_ip(req) == '6.7.8.9'
        req = rf.get('/', REMOTE_ADDR='21.0.0.1')
        assert get_real_ip(req) == '21.0.0.1'
        req = rf.get(
            '/', HTTP_ALI_CDN_REAL_IP='bad', HTTP_X_FORWARDED_FOR='bad, 9.9.9.9',
            REMOTE_ADDR='bad',
        )
        assert get_real_ip(req) is None


class AnalyticsRumTestCase(TestCase):
    def _generate(self, **overrides):
        config = dict(
            analytics_google_enable=False,
            analytics_plausible_enable=False,
            analytics_baidu_tongji_enable=True,
            analytics_baidu_tongji_id='baidu-id',
            analytics_clarity_enable=False,
            analytics_rum_enable=True,
            analytics_rum_id='rum-id',
        )
        config.update(overrides)
        patches = [mock.patch.object(CONFIG, key, value) for key, value in config.items()]
        for p in patches:
            p.start()
        try:
            return AnalyticsScript().generate(request_domain='rss.anyant.com')
        finally:
            for p in reversed(patches):
                p.stop()

    def test_rum_with_baidu(self):
        script = self._generate()
        assert 'baidu-id' in script
        assert 'rum-id' in script
        assert 'utm_source' in script
        assert 'RSSANT_UTM_SOURCE' in script
        assert 'https://tam.cdn-go.cn/aegis-sdk/latest/aegis.min.js' in script
        assert 'https://rumt-zh.com' in script
        assert 'uin' not in script

    def test_rum_disabled_unchanged(self):
        script = self._generate(analytics_rum_enable=False)
        assert 'baidu-id' in script
        assert 'rumt-zh.com' not in script

    def test_rum_only(self):
        script = self._generate(analytics_baidu_tongji_enable=False)
        assert 'baidu-id' not in script
        assert 'rum-id' in script

    def test_nothing_enabled(self):
        script = self._generate(
            analytics_baidu_tongji_enable=False,
            analytics_rum_enable=False,
        )
        assert script is None

import pytest
from django.contrib.auth.models import User
from django.test import TransactionTestCase
from rest_framework.authtoken.models import Token

from rssant_api.ai_reading_kit.rssant_kit.reading_token import sign_reading_token
from rssant_api.models import UserFeed, UserStory
from rssant_api.tests import CLIENT_HEADERS
from rssant_api.tests.story_read_tests import make_feed
from rssant_common.unionid import encode


@pytest.mark.dbtest
class ReadingMarkReadTestCase(TransactionTestCase):
    def setUp(self):
        self.user = User.objects.create_user('reading', password='test123456')
        self.token = Token.objects.create(user=self.user)
        self.feed = make_feed('https://reading.example.com/feed.xml')
        UserFeed(user=self.user, feed=self.feed, story_offset=0).save()
        self.feed_unionid = encode(self.user.id, self.feed.id)
        self.client.defaults.update(CLIENT_HEADERS)

    def _get(self, offset, token=None, feed_unionid=None, origin='null'):
        feed_unionid = feed_unionid or self.feed_unionid
        token = token or sign_reading_token(self.token.key, feed_unionid, offset)
        headers = {}
        if origin is not None:
            headers['HTTP_ORIGIN'] = origin
        return self.client.get(
            '/api/v1/reading.mark_read',
            {'feed_id': feed_unionid, 'offset': offset, 'token': token},
            **headers,
        )

    def test_mark_read_and_repeat(self):
        response = self._get(3)
        assert response.status_code == 200
        assert response.json() == dict(num_updated=1)
        assert response['Access-Control-Allow-Origin'] == '*'
        assert 'Access-Control-Allow-Credentials' not in response
        assert UserStory.objects.get(
            user_id=self.user.id, feed_id=self.feed.id, offset=3
        ).is_read is True
        user_feed = UserFeed.objects.get(user_id=self.user.id, feed_id=self.feed.id)
        assert user_feed.story_offset == 0
        response = self._get(3)
        assert response.status_code == 200
        assert response.json() == dict(num_updated=0)
        assert UserStory.objects.filter(
            user_id=self.user.id, feed_id=self.feed.id, offset=3
        ).count() == 1

    def test_invalid_token_and_message(self):
        assert self.client.login(username='reading', password='test123456')
        response = self._get(2, token='bad-token')
        assert response.status_code == 401
        assert response['Access-Control-Allow-Origin'] == '*'
        message = response.json()['message']
        assert '重新复制提示词' in message
        assert '更新令牌' in message
        assert 'HTTP 401' not in message
        assert not UserStory.objects.exists()
        response = self._get(3, token=sign_reading_token(
            self.token.key, self.feed_unionid, 2))
        assert response.status_code == 401
        response = self._get(1)
        assert response.status_code == 200
        assert response.json() == dict(num_updated=1)

    def test_reset_token_invalidates(self):
        old_sign = sign_reading_token(self.token.key, self.feed_unionid, 1)
        self.token.delete()
        new_token = Token.objects.create(user=self.user)
        assert self._get(1, token=old_sign).status_code == 401
        self.token = new_token
        response = self._get(1)
        assert response.status_code == 200
        assert response.json() == dict(num_updated=1)

    def test_story_offset_before_is_read(self):
        UserFeed.objects.filter(
            user_id=self.user.id, feed_id=self.feed.id
        ).update(story_offset=4)
        response = self._get(2)
        assert response.status_code == 200
        assert response.json() == dict(num_updated=0)
        assert not UserStory.objects.exists()
        response = self._get(4)
        assert response.json() == dict(num_updated=1)

    def test_missing_story_returns_zero(self):
        response = self._get(99)
        assert response.status_code == 200
        assert response.json() == dict(num_updated=0)

    def test_foreign_user_feed_rejected(self):
        other = User.objects.create_user('other-reader', password='test123456')
        other_feed = make_feed('https://other.example.com/feed.xml')
        UserFeed(user=other, feed=other_feed, story_offset=0).save()
        other_unionid = encode(other.id, other_feed.id)
        response = self._get(1, feed_unionid=other_unionid)
        assert response.status_code == 401
        own_signature = sign_reading_token(self.token.key, self.feed_unionid, 1)
        response = self._get(1, token=own_signature, feed_unionid=other_unionid)
        assert response.status_code == 401
        assert not UserStory.objects.filter(user_id=other.id).exists()

    def test_cors_only_reading_path(self):
        response = self.client.get('/health', HTTP_ORIGIN='null')
        assert 'Access-Control-Allow-Origin' not in response
        response = self.client.post(
            '/api/v1/story.query_recent',
            data='{}',
            content_type='application/json',
            HTTP_ORIGIN='null',
            HTTP_AUTHORIZATION=f'Token {self.token.key}',
        )
        assert response.status_code == 200
        assert 'Access-Control-Allow-Origin' not in response
        response = self.client.get(
            '/api/v1/reading.mark_read',
            {'feed_id': self.feed_unionid, 'offset': 1, 'token': 'bad'},
            HTTP_ORIGIN='null',
        )
        assert response.status_code == 401
        assert response['Access-Control-Allow-Origin'] == '*'
        response = self.client.options(
            '/api/v1/reading.mark_read',
            HTTP_ORIGIN='null',
            HTTP_ACCESS_CONTROL_REQUEST_METHOD='GET',
        )
        assert response['Access-Control-Allow-Origin'] == '*'
        assert 'GET' in response['Access-Control-Allow-Methods']

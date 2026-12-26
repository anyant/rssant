from datetime import timedelta
from unittest.mock import patch

from django.contrib.auth.models import User
from django.test import TestCase
from django.utils.timezone import now
from rest_framework.test import APIClient

from rssant_api.ai_reading_kit.rssant_kit.client import CLIENT_VERSION, RssantClient
from rssant_api.models import Feed, FeedStatus, Story, StoryId, StoryInfo, UserFeed
from rssant_api.models.user_profile import UserProfile
from rssant_common.unionid import encode
from rssant_config import CONFIG


class VipTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_user('reader')
        self.api = APIClient()
        self.api.force_authenticate(self.user)
        self.feed = Feed.objects.create(
            title='Shared', url='https://example.org/rss', status=FeedStatus.READY,
            dt_updated=now(), total_storys=5,
        )
        self.sub = UserFeed.objects.create(user=self.user, feed=self.feed)
        self.fid = encode(self.user.id, self.feed.id)
        self.time = now().replace(microsecond=0)
        for offset, days in enumerate([10, 8, 0, 3, 1]):
            fields = dict(
                title=str(offset), unique_id=str(offset), link='https://example.org/',
                dt_published=self.time - timedelta(days=days),
            )
            if offset == 0:
                Story.objects.create(feed=self.feed, offset=offset, **fields)
            else:
                StoryInfo.objects.create(pk=StoryId.encode(self.feed.id, offset), **fields)
        self.profile = UserProfile.objects.create(
            user=self.user, vip_balance=int(self.time.timestamp()) - 86400,
            vip_info={'home_link': {'url': 'https://example.org/pay'}},
        )
        enabled = patch.object(CONFIG, 'ezrevenue_enable', True)
        enabled.start()
        self.addCleanup(enabled.stop)

    def post(self, path, **payload):
        return self.api.post('/api/v1/' + path, payload, format='json', HTTP_USER_AGENT='Mozilla')

    def test_visible_window_and_mark_read(self):
        feed = self.post('feed.query').json()['feeds'][0]
        self.assertEqual((feed['total_storys'], feed['num_unread_storys']), (4, 4))
        page = self.post('story.query', feed_id=self.fid, offset=2, size=2).json()
        self.assertEqual(page['total'], 4)
        self.assertEqual([s['offset'] for s in page['storys']], [3, 4])
        hidden = dict(feed_id=self.fid, offset=2)
        self.assertEqual(self.post('story.get', **hidden, set_readed=True).status_code, 402)
        self.assertEqual(self.post('story.fetch_fulltext', **hidden).status_code, 402)
        self.assertEqual(self.post('story.set_read_batch', storys=[hidden]).json()['num_updated'], 0)
        self.post('feed.set_all_readed', ids=[self.fid])
        self.sub.refresh_from_db()
        self.assertEqual(self.sub.story_offset, 2)
        self.assertEqual(self.post('feed.get', id=self.fid).json()['num_unread_storys'], 0)
        self.profile.vip_balance -= 9 * 86400
        self.profile.save()
        self.assertEqual(self.post('story.query', feed_id=self.fid, offset=0).json()['total'], 2)
        self.profile.vip_balance += 11 * 86400
        self.profile.save()
        self.assertFalse(self.post('story.get', **hidden).json()['is_read'])
        self.assertEqual(self.post('feed.get', id=self.fid).json()['num_unread_storys'], 1)

    def test_set_read_batch_respects_vip_cutoff(self):
        hidden = dict(feed_id=self.fid, offset=2)
        visible = dict(feed_id=self.fid, offset=3)
        response = self.post('story.set_read_batch', storys=[hidden, visible])
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['num_updated'], 1)
        self.assertTrue(self.post('story.get', **visible).json()['is_read'])
        self.assertEqual(self.post('story.get', **hidden).status_code, 402)
        self.assertEqual(self.post('feed.get', id=self.fid).json()['num_unread_storys'], 3)

    def test_ai_blocked_before_write(self):
        with patch.object(UserProfile, 'sync_vip_info', return_value=self.profile):
            response = self.api.post(
                '/api/v1/feed.set_all_readed', {'ids': [self.fid]}, format='json',
                HTTP_X_RSSANT_CLIENT='version=' + CLIENT_VERSION,
            )
        self.assertEqual(response.status_code, 402)
        self.assertEqual(response.json()['url'], 'https://example.org/pay')
        self.sub.refresh_from_db()
        self.assertEqual(self.sub.story_offset, 0)

    def test_malformed_notice_does_not_affect_result(self):
        client = RssantClient('https://example.org', 'test')
        headers = {'X-Rssant-Notice': 'type=upgrade; version=bad'}
        with patch.object(client, '_request', return_value=(200, b'{}', headers)), patch('sys.stderr') as stderr:
            self.assertEqual(client.post('feed.query'), {})
            stderr.write.assert_not_called()

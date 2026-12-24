import json
import time
from smtplib import SMTPException
from unittest import mock
from urllib.parse import parse_qs, urlparse

from allauth.account.models import EmailAddress, EmailConfirmation
from allauth.socialaccount.models import SocialAccount, SocialApp, SocialToken
from django.contrib.auth.models import User
from django.contrib.sessions.backends.db import SessionStore
from django.contrib.sessions.models import Session
from django.contrib.sites.models import Site
from django.core import mail, signing
from django.test import Client, RequestFactory, SimpleTestCase, TestCase
from django.test import override_settings
from django.utils import timezone
from rest_framework.authtoken.models import Token
from rest_framework.test import APIClient

from rssant.email_template import DELETE_ACCOUNT_CODE_TEMPLATE
from rssant.allauth_providers.oauth2.client import RssantOAuth2Client
from rssant_api.models import (
    Feed,
    FeedCreation,
    FeedStatus,
    FeedUrlMap,
    Story,
    UserDeleteVerification,
    UserFeed,
    UserProfile,
    UserPublish,
    UserStory,
)
from rssant_api.views.user_delete import (
    DELETE_GITHUB_STATE_SALT,
    _hash_secret,
)
from rssant_harbor.harbor_service import HARBOR_SERVICE

PASSWORD = 'Abcd123456!'
EMAIL = 'reader@example.com'


def make_social_app():
    app = SocialApp.objects.create(
        provider='github',
        name='GitHub',
        client_id='test-client-id',
        secret='test-client-secret',
    )
    app.sites.add(Site.objects.get(pk=1))
    return app


def make_github_account(user, app, uid='1001', login='octocat',
                        access_token='gh-token', token_secret='gh-secret'):
    social = SocialAccount.objects.create(
        user=user,
        provider='github',
        uid=uid,
        extra_data={'login': login, 'id': uid, 'email': user.email},
    )
    SocialToken.objects.create(
        app=app,
        account=social,
        token=access_token,
        token_secret=token_secret,
    )
    return social


def make_session(user, key=None):
    session = SessionStore(session_key=key)
    session['_auth_user_id'] = str(user.id)
    session['_auth_user_backend'] = 'django.contrib.auth.backends.ModelBackend'
    session.save()
    return session


def make_feed(url='https://example.com/feed.xml'):
    return Feed.objects.create(
        url=url,
        reverse_url=url[::-1],
        status=FeedStatus.READY,
        title='Example',
        dt_updated=timezone.now(),
    )


class DeleteAccountTestBase(TestCase):
    def setUp(self):
        self.user = User.objects.create_user(
            'reader', email=EMAIL, password=PASSWORD
        )
        self.email = EmailAddress.objects.create(
            user=self.user, email=EMAIL, verified=True, primary=True
        )
        self.token = Token.objects.create(user=self.user)
        self.client = APIClient()
        self.client.credentials(HTTP_AUTHORIZATION='Token ' + self.token.key)
        self.app = make_social_app()

    def request_code(self, client=None, user=None):
        client = client or self.client
        with mock.patch(
            'rssant_api.views.user_delete'
            '.DELETE_ACCOUNT_CODE_TEMPLATE.send'
        ) as send:
            response = client.post(
                '/api/v1/user/delete/code/', {}, format='json'
            )
            code = None
            if send.called:
                code = send.call_args[0][2]['code']
            return response, code, send

    def set_row_age(self, user, seconds):
        dt_sent = timezone.now() - timezone.timedelta(seconds=seconds)
        UserDeleteVerification.objects.filter(user_id=user.id).update(
            dt_sent=dt_sent
        )

    def start_github(self, client=None):
        client = client or self.client
        response = client.post(
            '/api/v1/user/delete/github/start/', {}, format='json'
        )
        state = None
        if response.status_code == 200:
            url = response.json()['url']
            params = parse_qs(urlparse(url).query)
            state = params['state'][0]
        return response, state


class EmailCodeDeleteTests(DeleteAccountTestBase):
    def test_email_code_full_delete_and_data_boundary(self):
        user = self.user
        user_id = user.id
        feed = make_feed()
        story = Story.objects.create(
            feed=feed,
            offset=1,
            unique_id='story-1',
            title='Story',
            link='https://example.com/1',
            dt_published=timezone.now(),
            is_user_marked=True,
        )
        user_feed = UserFeed.objects.create(
            user=user, feed=feed, title='我的订阅', group='技术'
        )
        UserStory.objects.create(
            user=user,
            story=story,
            feed=feed,
            user_feed=user_feed,
            offset=1,
            is_read=True,
            is_favorited=True,
            is_watched=True,
        )
        UserPublish.objects.create(
            user=user,
            is_enable=True,
            root_url='https://reader.example.com',
            is_all_public=True,
            website_title='我的蚁阅',
        )
        creation = FeedCreation.objects.create(
            user=user,
            url='https://added.example.com/feed.xml',
            message='ok',
            title='添加',
            group='技术',
        )
        soft_deleted = FeedCreation.objects.create(
            user=user,
            url='https://old.example.com/feed.xml',
            message='old',
            deleted_at=timezone.now(),
        )
        url_map = FeedUrlMap.objects.create(
            source='https://added.example.com/feed.xml',
            target='https://example.com/feed.xml',
        )
        UserProfile.objects.create(
            user=user,
            vip_balance=int(time.time()) + 30 * 24 * 3600,
            vip_info={'nickname': EMAIL, 'email': EMAIL},
            dt_vip_synced=timezone.now(),
        )
        second_email = EmailAddress.objects.create(
            user=user, email='second@example.com', verified=True
        )
        EmailConfirmation.objects.create(
            email_address=self.email,
            key='confirm-key-1',
        )
        social = make_github_account(user, self.app)
        self_session = make_session(user)
        other = User.objects.create_user(
            'other', email='other@example.com', password=PASSWORD
        )
        other_token = Token.objects.create(user=other)
        other_email = EmailAddress.objects.create(
            user=other, email='other@example.com', verified=True, primary=True
        )
        other_feed = UserFeed.objects.create(user=other, feed=feed)
        other_story = UserStory.objects.create(
            user=other,
            story=story,
            feed=feed,
            user_feed=other_feed,
            offset=1,
            is_read=True,
        )
        other_publish = UserPublish.objects.create(
            user=other, is_enable=True, root_url='https://other.example.com'
        )
        other_session = make_session(other)

        info = self.client.get('/api/v1/user/delete/info/').json()
        assert info['method'] == 'email_code'
        assert info['email'] == EMAIL
        assert info['username'] == 'reader'
        assert info['github_login'] == 'octocat'
        assert info['code_sent'] is False
        assert info['github_verified'] is False
        assert info['retry_after'] == 0

        response, code, send = self.request_code()
        assert response.status_code == 200, response.content
        assert response.json() == {'email': EMAIL, 'expires_in': 600}
        assert len(code) == 6 and code.isdigit()
        assert code not in response.content.decode()
        assert send.call_args[0][1] == EMAIL
        assert send.call_args[0][2] == {'email': EMAIL, 'code': code}
        assert send.call_args[1] == {'raise_error': True}
        row = UserDeleteVerification.objects.get(user_id=user_id)
        assert row.method == 'email_code'
        assert len(row.secret_hash) == 64
        assert row.secret_hash != code
        assert row.secret_hash == _hash_secret(user_id, code)
        assert row.attempts == 0
        assert row.dt_verified is None

        wrong = self.client.post(
            '/api/v1/user/delete/confirm/', {'code': '000000'},
            format='json'
        )
        assert wrong.status_code == 400
        assert wrong.json() == {
            'code': 'DELETE_CODE_INVALID',
            'message': '验证码错误，请重新输入',
        }
        row.refresh_from_db()
        assert row.attempts == 1

        confirmed = self.client.post(
            '/api/v1/user/delete/confirm/', {'code': code}, format='json'
        )
        assert confirmed.status_code == 200, confirmed.content
        assert confirmed.json() == {'message': '账号已注销'}

        user.refresh_from_db()
        assert user.id == user_id
        assert user.username == 'deleted-{}@rssant.invalid'.format(user_id)
        assert user.email == 'deleted-{}@rssant.invalid'.format(user_id)
        assert user.first_name == '' and user.last_name == ''
        assert not user.has_usable_password()
        assert user.is_active is False

        assert not UserFeed.objects.filter(user_id=user_id).exists()
        assert not UserStory.objects.filter(user_id=user_id).exists()
        assert not UserPublish.objects.filter(user_id=user_id).exists()
        assert not Token.objects.filter(user_id=user_id).exists()
        assert not UserDeleteVerification.objects.filter(
            user_id=user_id
        ).exists()
        assert not EmailConfirmation.objects.filter(
            email_address__user_id=user_id
        ).exists()
        assert not Session.objects.filter(
            session_key=self_session.session_key
        ).exists()
        assert Session.objects.filter(
            session_key=other_session.session_key
        ).exists()

        emails = list(EmailAddress.objects.filter(
            user_id=user_id
        ).order_by('id'))
        assert len(emails) == 2
        assert emails[0].email == 'deleted-{}-{}@rssant.invalid'.format(
            user_id, self.email.id
        )
        assert emails[0].primary is True and emails[0].verified is False
        assert emails[1].email == 'deleted-{}-{}@rssant.invalid'.format(
            user_id, second_email.id
        )
        assert emails[1].verified is False

        social.refresh_from_db()
        assert social.provider == 'github'
        assert social.uid == 'deleted-{}-{}'.format(user_id, social.id)
        assert social.extra_data == {}
        social_token = SocialToken.objects.get(account_id=social.id)
        assert social_token.token == ''
        assert social_token.token_secret == ''

        profile = UserProfile.objects.get(user_id=user_id)
        assert profile.vip_info is None
        assert profile.vip_balance is not None

        assert FeedCreation.objects.filter(id=creation.id).exists()
        assert FeedCreation.objects.filter(id=soft_deleted.id).exists()
        soft_refreshed = FeedCreation.objects.get(id=soft_deleted.id)
        assert soft_refreshed.deleted_at is not None
        assert FeedCreation.objects.filter(user_id=user_id).count() == 2
        assert FeedUrlMap.objects.filter(id=url_map.id).exists()
        assert Feed.objects.filter(id=feed.id).exists()
        story.refresh_from_db()
        assert story.is_user_marked is True

        other.refresh_from_db()
        assert other.is_active is True and other.email == 'other@example.com'
        assert EmailAddress.objects.filter(id=other_email.id).exists()
        assert Token.objects.filter(key=other_token.key).exists()
        assert UserFeed.objects.filter(id=other_feed.id).exists()
        assert UserStory.objects.filter(id=other_story.id).exists()
        assert UserPublish.objects.filter(id=other_publish.id).exists()

        old_client = APIClient()
        old_client.credentials(HTTP_AUTHORIZATION='Token ' + self.token.key)
        old_info = old_client.get('/api/v1/user/delete/info/')
        assert old_info.status_code in (401, 403)

        login_old = APIClient().post(
            '/api/v1/user/login/',
            {'account': EMAIL, 'password': PASSWORD},
            format='json',
        )
        assert login_old.status_code == 401
        assert login_old.json() == {'message': '此邮箱未注册'}

        register = APIClient().post(
            '/api/v1/auth/registration/',
            {
                'username': 'reader2',
                'email': EMAIL,
                'password1': PASSWORD,
                'password2': PASSWORD,
            },
            format='json',
        )
        assert register.status_code == 201, register.content
        new_user = User.objects.get(username='reader2')
        assert new_user.id != user_id
        assert new_user.email == EMAIL

    def test_email_send_failure_cleans_state_and_retry(self):
        with mock.patch(
            'rssant_api.views.user_delete'
            '.DELETE_ACCOUNT_CODE_TEMPLATE.send',
            side_effect=SMTPException('smtp down'),
        ):
            response = self.client.post(
                '/api/v1/user/delete/code/', {}, format='json'
            )
        assert response.status_code == 503
        assert response.json() == {
            'code': 'DELETE_EMAIL_SEND_FAILED',
            'message': '验证码邮件发送失败，请稍后重试',
        }
        assert not UserDeleteVerification.objects.filter(
            user_id=self.user.id
        ).exists()

        response, code, _ = self.request_code()
        assert response.status_code == 200, response.content
        assert UserDeleteVerification.objects.filter(
            user_id=self.user.id
        ).exists()

        self.set_row_age(self.user, 61)
        with mock.patch(
            'rssant_api.views.user_delete'
            '.DELETE_ACCOUNT_CODE_TEMPLATE.send',
            side_effect=SMTPException('smtp down'),
        ):
            failed = self.client.post(
                '/api/v1/user/delete/code/', {}, format='json'
            )
        assert failed.status_code == 503
        assert not UserDeleteVerification.objects.filter(
            user_id=self.user.id
        ).exists()
        confirm = self.client.post(
            '/api/v1/user/delete/confirm/', {'code': code}, format='json'
        )
        assert confirm.status_code == 400
        assert confirm.json()['code'] == 'DELETE_CODE_REQUIRED'

    def test_email_code_cooldown_attempts_and_resend(self):
        response, code, _ = self.request_code()
        assert response.status_code == 200, response.content
        row = UserDeleteVerification.objects.get(user_id=self.user.id)
        original_hash = row.secret_hash
        original_sent = row.dt_sent

        frequent = self.client.post(
            '/api/v1/user/delete/code/', {}, format='json'
        )
        assert frequent.status_code == 429
        body = frequent.json()
        assert body['code'] == 'DELETE_CODE_TOO_FREQUENT'
        assert 1 <= body['retry_after'] <= 60
        assert '秒后再试' in body['message']
        row.refresh_from_db()
        assert row.secret_hash == original_hash
        assert row.dt_sent == original_sent

        for i in range(4):
            wrong = self.client.post(
                '/api/v1/user/delete/confirm/', {'code': '000000'},
                format='json'
            )
            assert wrong.status_code == 400
            assert wrong.json()['code'] == 'DELETE_CODE_INVALID'
        fifth = self.client.post(
            '/api/v1/user/delete/confirm/', {'code': '000000'},
            format='json'
        )
        assert fifth.status_code == 400
        assert fifth.json()['code'] == 'DELETE_CODE_ATTEMPTS_EXCEEDED'
        row.refresh_from_db()
        assert row.attempts == 5
        assert row.dt_sent == original_sent

        correct_after_max = self.client.post(
            '/api/v1/user/delete/confirm/', {'code': code}, format='json'
        )
        assert correct_after_max.status_code == 400
        assert correct_after_max.json()['code'] == (
            'DELETE_CODE_ATTEMPTS_EXCEEDED'
        )
        still_frequent = self.client.post(
            '/api/v1/user/delete/code/', {}, format='json'
        )
        assert still_frequent.status_code == 429
        self.user.refresh_from_db()
        assert self.user.is_active is True

        self.set_row_age(self.user, 61)
        resent, new_code, _ = self.request_code()
        assert resent.status_code == 200, resent.content
        assert new_code != code
        row.refresh_from_db()
        assert row.attempts == 0
        assert row.secret_hash == _hash_secret(self.user.id, new_code)
        old_code = self.client.post(
            '/api/v1/user/delete/confirm/', {'code': code}, format='json'
        )
        assert old_code.status_code == 400
        assert old_code.json()['code'] == 'DELETE_CODE_INVALID'
        confirmed = self.client.post(
            '/api/v1/user/delete/confirm/', {'code': new_code},
            format='json'
        )
        assert confirmed.status_code == 200, confirmed.content

    def test_email_code_missing_and_expired(self):
        missing = self.client.post(
            '/api/v1/user/delete/confirm/', {'code': '123456'},
            format='json'
        )
        assert missing.status_code == 400
        assert missing.json()['code'] == 'DELETE_CODE_REQUIRED'

        response, code, _ = self.request_code()
        assert response.status_code == 200, response.content
        UserDeleteVerification.objects.filter(
            user_id=self.user.id
        ).update(dt_expires=timezone.now() - timezone.timedelta(seconds=1))
        expired = self.client.post(
            '/api/v1/user/delete/confirm/', {'code': code}, format='json'
        )
        assert expired.status_code == 400
        assert expired.json() == {
            'code': 'DELETE_CODE_EXPIRED',
            'message': '验证码已过期，请重新发送验证码',
        }
        assert not UserDeleteVerification.objects.filter(
            user_id=self.user.id
        ).exists()
        assert User.objects.get(pk=self.user.pk).is_active is True

    def test_optional_rows_missing_and_session_auth(self):
        user = User.objects.create_user(
            'minimal', email='minimal@example.com', password=PASSWORD
        )
        assert not UserProfile.objects.filter(user_id=user.id).exists()
        assert not Token.objects.filter(user_id=user.id).exists()
        assert not EmailAddress.objects.filter(user_id=user.id).exists()
        client = Client()
        client.force_login(user)
        info = client.get('/api/v1/user/delete/info/')
        assert info.status_code == 200
        assert info.json()['method'] == 'email_code'
        with mock.patch(
            'rssant_api.views.user_delete'
            '.DELETE_ACCOUNT_CODE_TEMPLATE.send'
        ) as send:
            response = client.post(
                '/api/v1/user/delete/code/', {},
                content_type='application/json'
            )
            assert response.status_code == 200, response.content
            code = send.call_args[0][2]['code']
        confirmed = client.post(
            '/api/v1/user/delete/confirm/', json.dumps({'code': code}),
            content_type='application/json'
        )
        assert confirmed.status_code == 200, confirmed.content
        assert not UserProfile.objects.filter(user_id=user.id).exists()
        assert not Token.objects.filter(user_id=user.id).exists()
        assert not EmailAddress.objects.filter(user_id=user.id).exists()
        user.refresh_from_db()
        assert user.is_active is False
        after = client.get('/api/v1/user/delete/info/')
        assert after.status_code in (401, 403)


class MethodSelectionTests(DeleteAccountTestBase):
    def test_admin_disabled_for_all_endpoints(self):
        admin = User.objects.create_user(
            'admin', email='admin@example.com', password=PASSWORD,
            is_staff=True,
        )
        token = Token.objects.create(user=admin)
        client = APIClient()
        client.credentials(HTTP_AUTHORIZATION='Token ' + token.key)
        for method, url in [
            ('get', '/api/v1/user/delete/info/'),
            ('post', '/api/v1/user/delete/code/'),
            ('post', '/api/v1/user/delete/github/start/'),
            ('post', '/api/v1/user/delete/confirm/'),
        ]:
            response = getattr(client, method)(url, {}, format='json')
            assert response.status_code == 400, (url, response.content)
            assert response.json() == {
                'code': 'DELETE_ADMIN_DISABLED',
                'message': '管理员账号不能自助注销，请联系作者处理',
            }
        superuser = User.objects.create_user(
            'root', email='root@example.com', password=PASSWORD,
            is_superuser=True,
        )
        root_token = Token.objects.create(user=superuser)
        client.credentials(HTTP_AUTHORIZATION='Token ' + root_token.key)
        assert client.get('/api/v1/user/delete/info/').status_code == 400

    def test_github_only_priority_over_email(self):
        user = User.objects.create_user(
            'githubonly', email='githubonly@example.com', password=None
        )
        make_github_account(user, self.app, uid='2001', login='octocat')
        token = Token.objects.create(user=user)
        client = APIClient()
        client.credentials(HTTP_AUTHORIZATION='Token ' + token.key)
        info = client.get('/api/v1/user/delete/info/')
        assert info.status_code == 200
        data = info.json()
        assert data['method'] == 'github'
        assert data['email'] == 'githubonly@example.com'
        assert data['github_login'] == 'octocat'
        code_resp = client.post(
            '/api/v1/user/delete/code/', {}, format='json'
        )
        assert code_resp.status_code == 400
        assert code_resp.json()['code'] == 'DELETE_VERIFICATION_UNAVAILABLE'

    def test_password_plus_github_uses_email_code(self):
        user = User.objects.create_user(
            'both', email='both@example.com', password=PASSWORD
        )
        make_github_account(user, self.app, uid='2002', login='both-gh')
        token = Token.objects.create(user=user)
        client = APIClient()
        client.credentials(HTTP_AUTHORIZATION='Token ' + token.key)
        info = client.get('/api/v1/user/delete/info/').json()
        assert info['method'] == 'email_code'
        assert info['github_login'] == 'both-gh'

    def test_no_usable_email_legacy_fallback(self):
        user = User.objects.create_user(
            'legacy', email='', password=PASSWORD
        )
        token = Token.objects.create(user=user)
        client = APIClient()
        client.credentials(HTTP_AUTHORIZATION='Token ' + token.key)
        info = client.get('/api/v1/user/delete/info/')
        assert info.status_code == 200
        assert info.json()['method'] == 'none'
        for url in [
            '/api/v1/user/delete/code/',
            '/api/v1/user/delete/github/start/',
            '/api/v1/user/delete/confirm/',
        ]:
            resp = client.post(url, {}, format='json')
            assert resp.status_code == 400, (url, resp.content)
            assert resp.json()['code'] == 'DELETE_VERIFICATION_UNAVAILABLE'

    def test_email_code_endpoint_rejected_for_github_user(self):
        user = User.objects.create_user('gh2', email='', password=None)
        make_github_account(user, self.app, uid='2003', login='gh2')
        token = Token.objects.create(user=user)
        client = APIClient()
        client.credentials(HTTP_AUTHORIZATION='Token ' + token.key)
        resp = client.post('/api/v1/user/delete/code/', {}, format='json')
        assert resp.status_code == 400
        assert resp.json()['code'] == 'DELETE_VERIFICATION_UNAVAILABLE'


class GitHubDeleteTests(DeleteAccountTestBase):
    def setUp(self):
        super().setUp()
        self.gh_user = User.objects.create_user(
            'octocat', email='', password=None
        )
        self.social = make_github_account(
            self.gh_user, self.app, uid='1001', login='octocat'
        )
        self.gh_token = Token.objects.create(user=self.gh_user)
        self.github_client = APIClient()
        self.github_client.credentials(
            HTTP_AUTHORIZATION='Token ' + self.gh_token.key
        )

    def _fake_profile_response(self, github_uid=1001, login='octocat'):
        resp = mock.Mock()
        resp.raise_for_status.return_value = None
        resp.json.return_value = {'id': github_uid, 'login': login}
        return resp

    def test_github_flow_verify_success(self):
        info = self.github_client.get('/api/v1/user/delete/info/').json()
        assert info['method'] == 'github'
        assert info['email'] == ''
        assert info['username'] == 'octocat'
        assert info['github_login'] == 'octocat'
        assert info['github_verified'] is False

        code_resp = self.github_client.post(
            '/api/v1/user/delete/code/', {}, format='json'
        )
        assert code_resp.status_code == 400
        assert code_resp.json()['code'] == 'DELETE_VERIFICATION_UNAVAILABLE'
        confirm_no_row = self.github_client.post(
            '/api/v1/user/delete/confirm/', {}, format='json'
        )
        assert confirm_no_row.status_code == 400
        assert confirm_no_row.json()['code'] == 'DELETE_GITHUB_NOT_VERIFIED'

        start, state = self.start_github(self.github_client)
        assert start.status_code == 200, start.content
        url = start.json()['url']
        assert url.startswith('https://github.com/login/oauth/authorize?')
        assert 'client_id=test-client-id' in url
        assert 'state=' in url
        payload = signing.loads(state, salt=DELETE_GITHUB_STATE_SALT)
        assert payload['uid'] == self.gh_user.id
        assert payload['nonce']
        row = UserDeleteVerification.objects.get(user_id=self.gh_user.id)
        assert row.method == 'github'
        assert row.secret_hash == _hash_secret(
            self.gh_user.id, payload['nonce']
        )
        assert row.dt_verified is None

        # 已登录浏览器回调也不追加 login_token、不改 session/token
        browser = Client()
        browser.force_login(self.gh_user)
        session_key_before = browser.session.session_key
        with mock.patch.object(
            RssantOAuth2Client, 'get_access_token',
            return_value={'access_token': 'stub-token'},
        ), mock.patch(
            'rssant_api.views.user_delete.oauth_api_request',
            return_value=self._fake_profile_response(1001, 'octocat'),
        ):
            callback = browser.get(
                '/api/v1/accounts/github/login/callback/',
                {'code': 'stub-code', 'state': state},
            )
        assert callback.status_code == 302
        assert callback['Location'] == '/delete-account?github=verified'
        assert 'login_token' not in callback['Location']
        assert browser.session.get('_auth_user_id') == str(self.gh_user.id)
        assert browser.session.session_key == session_key_before
        assert Token.objects.filter(pk=self.gh_token.pk).exists()
        assert SocialAccount.objects.filter(
            user_id=self.gh_user.id
        ).count() == 1
        row.refresh_from_db()
        assert row.dt_verified is not None
        assert row.dt_expires > timezone.now()

        info2 = self.github_client.get('/api/v1/user/delete/info/').json()
        assert info2['github_verified'] is True
        assert info2['code_sent'] is False

        confirmed = self.github_client.post(
            '/api/v1/user/delete/confirm/', {}, format='json'
        )
        assert confirmed.status_code == 200, confirmed.content
        assert confirmed.json() == {'message': '账号已注销'}
        self.gh_user.refresh_from_db()
        assert self.gh_user.username == (
            'deleted-{}@rssant.invalid'.format(self.gh_user.id)
        )
        assert self.gh_user.email == (
            'deleted-{}@rssant.invalid'.format(self.gh_user.id)
        )
        assert self.gh_user.is_active is False
        self.social.refresh_from_db()
        assert self.social.uid == 'deleted-{}-{}'.format(
            self.gh_user.id, self.social.id
        )
        assert self.social.extra_data == {}
        social_token = SocialToken.objects.get(account_id=self.social.id)
        assert social_token.token == ''
        assert social_token.token_secret == ''
        assert not Token.objects.filter(user_id=self.gh_user.id).exists()
        assert not UserDeleteVerification.objects.filter(
            user_id=self.gh_user.id
        ).exists()
        assert not Session.objects.filter(
            session_key=session_key_before
        ).exists()

    def test_github_mismatch_does_not_mark_verified(self):
        start, state = self.start_github(self.github_client)
        assert start.status_code == 200
        with mock.patch.object(
            RssantOAuth2Client, 'get_access_token',
            return_value={'access_token': 'stub-token'},
        ), mock.patch(
            'rssant_api.views.user_delete.oauth_api_request',
            return_value=self._fake_profile_response(9999, 'other'),
        ):
            callback = Client().get(
                '/api/v1/accounts/github/login/callback/',
                {'code': 'stub-code', 'state': state},
            )
        assert callback.status_code == 302
        assert callback['Location'] == '/delete-account?github=mismatch'
        row = UserDeleteVerification.objects.get(user_id=self.gh_user.id)
        assert row.dt_verified is None
        confirm = self.github_client.post(
            '/api/v1/user/delete/confirm/', {}, format='json'
        )
        assert confirm.status_code == 400
        assert confirm.json()['code'] == 'DELETE_GITHUB_NOT_VERIFIED'
        self.gh_user.refresh_from_db()
        assert self.gh_user.is_active is True

    def test_github_callback_failures_and_expired_state(self):
        start, state = self.start_github(self.github_client)
        assert start.status_code == 200
        browser = Client()
        browser.force_login(self.gh_user)
        # 用户取消 / 缺少 code
        cancelled = browser.get(
            '/api/v1/accounts/github/login/callback/',
            {'error': 'access_denied', 'state': state},
        )
        assert cancelled.status_code == 302
        assert cancelled['Location'] == '/delete-account?github=failed'

        # 可识别但过期的 state 走 failed，不回落正常登录
        with mock.patch(
            'django.core.signing.time.time',
            return_value=time.time() - 700,
        ):
            expired_state = signing.dumps(
                {'uid': self.gh_user.id, 'nonce': 'expired-nonce'},
                salt=DELETE_GITHUB_STATE_SALT,
                compress=True,
            )
        expired = browser.get(
            '/api/v1/accounts/github/login/callback/',
            {'code': 'stub-code', 'state': expired_state},
        )
        assert expired.status_code == 302
        assert expired['Location'] == '/delete-account?github=failed'
        assert 'login_token' not in expired['Location']
        row = UserDeleteVerification.objects.get(user_id=self.gh_user.id)
        assert row.dt_verified is None

        # token 交换失败
        with mock.patch.object(
            RssantOAuth2Client, 'get_access_token',
            side_effect=Exception('token exchange failed'),
        ):
            failed = browser.get(
                '/api/v1/accounts/github/login/callback/',
                {'code': 'stub-code', 'state': state},
            )
        assert failed.status_code == 302
        assert failed['Location'] == '/delete-account?github=failed'
        self.gh_user.refresh_from_db()
        assert self.gh_user.is_active is True

    def test_github_verification_expires_and_requires_reverify(self):
        start, state = self.start_github(self.github_client)
        assert start.status_code == 200
        with mock.patch.object(
            RssantOAuth2Client, 'get_access_token',
            return_value={'access_token': 'stub-token'},
        ), mock.patch(
            'rssant_api.views.user_delete.oauth_api_request',
            return_value=self._fake_profile_response(1001, 'octocat'),
        ):
            callback = Client().get(
                '/api/v1/accounts/github/login/callback/',
                {'code': 'stub-code', 'state': state},
            )
        assert callback['Location'] == '/delete-account?github=verified'
        UserDeleteVerification.objects.filter(
            user_id=self.gh_user.id
        ).update(dt_expires=timezone.now() - timezone.timedelta(seconds=1))
        info = self.github_client.get('/api/v1/user/delete/info/').json()
        assert info['github_verified'] is False
        confirm = self.github_client.post(
            '/api/v1/user/delete/confirm/', {}, format='json'
        )
        assert confirm.status_code == 400
        assert confirm.json()['code'] == (
            'DELETE_GITHUB_VERIFICATION_EXPIRED'
        )
        assert not UserDeleteVerification.objects.filter(
            user_id=self.gh_user.id
        ).exists()
        self.gh_user.refresh_from_db()
        assert self.gh_user.is_active is True


class AntiWritebackTests(DeleteAccountTestBase):
    def test_worker_skips_inactive_user_and_keeps_creation(self):
        self.user.is_active = False
        self.user.save()
        creation = FeedCreation.objects.create(
            user=self.user, url='https://example.com/new.xml', message=''
        )
        feed = dict(
            url='https://example.com/new.xml',
            use_proxy=False,
            title='test',
            content_hash_base64='hash',
            storys=[],
        )
        with mock.patch.object(HARBOR_SERVICE, 'update_feed'):
            HARBOR_SERVICE.save_feed_creation_result(
                feed_creation_id=creation.id,
                messages=['ok'],
                feed=feed,
            )
        creation.refresh_from_db()
        assert creation.status == FeedStatus.PENDING
        assert creation.message == ''
        assert not UserFeed.objects.filter(user_id=self.user.id).exists()
        assert not Feed.objects.filter(
            url='https://example.com/new.xml'
        ).exists()
        assert FeedUrlMap.find_target(
            'https://example.com/new.xml'
        ) is None

    def test_worker_before_delete_then_delete_cleans_userfeed(self):
        creation = FeedCreation.objects.create(
            user=self.user, url='https://example.com/new.xml', message=''
        )
        feed = dict(
            url='https://example.com/new.xml',
            use_proxy=False,
            title='test',
            content_hash_base64='hash',
            storys=[],
        )
        with mock.patch.object(HARBOR_SERVICE, 'update_feed'):
            HARBOR_SERVICE.save_feed_creation_result(
                feed_creation_id=creation.id,
                messages=['ok'],
                feed=feed,
            )
        assert UserFeed.objects.filter(user_id=self.user.id).exists()
        assert Feed.objects.filter(url='https://example.com/new.xml').exists()

        response, code, _ = self.request_code()
        assert response.status_code == 200
        confirmed = self.client.post(
            '/api/v1/user/delete/confirm/', {'code': code}, format='json'
        )
        assert confirmed.status_code == 200, confirmed.content
        assert not UserFeed.objects.filter(user_id=self.user.id).exists()
        assert FeedCreation.objects.filter(id=creation.id).exists()
        assert Feed.objects.filter(url='https://example.com/new.xml').exists()

    def test_delete_first_then_worker_skips_new_subscriptions(self):
        creation = FeedCreation.objects.create(
            user=self.user, url='https://example.com/new2.xml', message=''
        )
        response, code, _ = self.request_code()
        assert response.status_code == 200
        confirmed = self.client.post(
            '/api/v1/user/delete/confirm/', {'code': code}, format='json'
        )
        assert confirmed.status_code == 200, confirmed.content
        feed = dict(
            url='https://example.com/new2.xml',
            use_proxy=False,
            title='test',
            content_hash_base64='hash',
            storys=[],
        )
        with mock.patch.object(HARBOR_SERVICE, 'update_feed'):
            HARBOR_SERVICE.save_feed_creation_result(
                feed_creation_id=creation.id,
                messages=['ok'],
                feed=feed,
            )
        creation.refresh_from_db()
        assert creation.status == FeedStatus.PENDING
        assert not UserFeed.objects.filter(user_id=self.user.id).exists()
        assert not Feed.objects.filter(
            url='https://example.com/new2.xml'
        ).exists()
        assert FeedUrlMap.find_target(
            'https://example.com/new2.xml'
        ) is None
        assert FeedCreation.objects.filter(id=creation.id).exists()

    def test_sync_vip_info_skips_inactive_user(self):
        self.user.is_active = False
        self.user.save()
        vip_info = {
            'balance_s': [{
                'equity': {'alias': 'equity_vip'},
                'balance': int(time.time()) + 3600,
            }],
            'nickname': EMAIL,
        }
        with mock.patch(
            'rssant_api.models.user_profile.EZREVENUE_CLIENT'
        ) as client:
            client.call.return_value = vip_info
            profile = UserProfile.sync_vip_info(user=self.user)
        assert profile is None
        assert not UserProfile.objects.filter(user_id=self.user.id).exists()
        client.call.assert_called_once()

    def test_ezrevenue_view_returns_403_when_sync_returns_none(self):
        from rssant_api.views import ezrevenue
        request = RequestFactory().post(
            '/api/v1/ezrevenue/customer.info'
        )
        request.user = self.user
        with mock.patch.object(
            ezrevenue, 'EZREVENUE_CLIENT', mock.Mock()
        ), mock.patch.object(
            ezrevenue.UserProfile, 'sync_vip_info', return_value=None
        ):
            response = ezrevenue.ezrevenue_customer_info(request)
        assert response.status_code == 403


class DeleteEmailTemplateTests(SimpleTestCase):
    @override_settings(
        EMAIL_BACKEND='django.core.mail.backends.locmem.EmailBackend'
    )
    def test_template_subject_body_no_link(self):
        DELETE_ACCOUNT_CODE_TEMPLATE.send(
            'from@example.com',
            'reader@example.com',
            {'email': 'reader@example.com', 'code': '123456'},
            raise_error=True,
        )
        assert len(mail.outbox) == 1
        message = mail.outbox[0]
        assert message.subject == '[蚁阅] 注销账号验证码'
        assert 'reader@example.com' in message.body
        assert '123456' in message.body
        assert '10 分钟内有效' in message.body
        assert 'http' not in message.body
        assert 'link' not in message.body.lower()

    def test_template_raises_on_smtp_failure_only_when_requested(self):
        context = {'email': 'reader@example.com', 'code': '123456'}
        with mock.patch(
            'rssant.email_template.send_mail',
            side_effect=SMTPException('smtp down'),
        ):
            DELETE_ACCOUNT_CODE_TEMPLATE.send(
                'from@example.com', 'reader@example.com', context,
                raise_error=False,
            )
            try:
                DELETE_ACCOUNT_CODE_TEMPLATE.send(
                    'from@example.com', 'reader@example.com', context,
                    raise_error=True,
                )
            except SMTPException:
                pass
            else:
                raise AssertionError('SMTPException should be raised')

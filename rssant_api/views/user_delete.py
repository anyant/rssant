import hashlib
import hmac
import logging
import math
import secrets

from allauth.account.adapter import get_adapter
from allauth.account.models import EmailAddress, EmailConfirmation
from allauth.socialaccount.models import SocialAccount, SocialToken
from django.conf import settings
from django.contrib.auth.models import User
from django.contrib.sessions.models import Session
from django.core import signing
from django.db import transaction
from django.http import HttpResponseRedirect
from django.utils import timezone
from rest_framework.authtoken.models import Token
from rest_framework.response import Response

from django_rest_validr import RestRouter, T
from rssant.email_template import DELETE_ACCOUNT_CODE_TEMPLATE
from rssant.allauth_providers.helper import oauth_api_request
from rssant_api.models import (
    UserDeleteVerification,
    UserFeed,
    UserProfile,
    UserPublish,
    UserStory,
)

LOG = logging.getLogger(__name__)

UserDeleteView = RestRouter()

DELETE_METHOD_EMAIL_CODE = 'email_code'
DELETE_METHOD_GITHUB = 'github'
DELETE_METHOD_NONE = 'none'

DELETE_CODE_LENGTH = 6
DELETE_CODE_TTL = timezone.timedelta(minutes=10)
DELETE_CODE_COOLDOWN = timezone.timedelta(seconds=60)
DELETE_CODE_MAX_ATTEMPTS = 5
DELETE_GITHUB_TTL = timezone.timedelta(minutes=10)
DELETE_GITHUB_STATE_SALT = 'delete-account-github'


def _error(code, message, status=400, **extra):
    data = dict(code=code, message=message)
    data.update(extra)
    return Response(data, status=status)


def _admin_error():
    return _error(
        'DELETE_ADMIN_DISABLED',
        '管理员账号不能自助注销，请联系作者处理',
    )


def _verification_unavailable():
    return _error(
        'DELETE_VERIFICATION_UNAVAILABLE',
        '当前账号无法使用该验证方式，请刷新页面重试',
    )


def _inactive_error():
    return Response({'message': '账户状态异常，请联系作者'}, status=403)


def _is_admin(user):
    return bool(user.is_staff or user.is_superuser)


def _get_delete_method_or_error(user):
    if _is_admin(user):
        return None, _admin_error()
    has_github = SocialAccount.objects.filter(
        user_id=user.id, provider='github'
    ).exists()
    if not user.has_usable_password() and has_github:
        return DELETE_METHOD_GITHUB, None
    if user.email:
        return DELETE_METHOD_EMAIL_CODE, None
    return DELETE_METHOD_NONE, None


def _hash_secret(user_id, secret):
    key = settings.SECRET_KEY.encode('utf-8')
    message = '{}:{}'.format(user_id, secret).encode('utf-8')
    return hmac.new(key, message, hashlib.sha256).hexdigest()


def _retry_after(row, now):
    elapsed = (now - row.dt_sent).total_seconds()
    cooldown = DELETE_CODE_COOLDOWN.total_seconds()
    if elapsed >= cooldown:
        return 0
    return max(1, int(math.ceil(cooldown - elapsed)))


def _get_github_client(request, adapter):
    from rssant.allauth_providers.oauth2.views import RssantOAuth2View

    provider = adapter.get_provider()
    app = provider.get_app(request)
    oauth_view = RssantOAuth2View()
    oauth_view.request = request
    oauth_view.adapter = adapter
    client = oauth_view.get_client(request, app)
    return provider, client


def _build_github_authorize_url(request, state):
    from allauth.socialaccount.providers.base import AuthAction
    from rssant.allauth_providers.github.views import RssantGitHubOAuth2Adapter

    adapter = RssantGitHubOAuth2Adapter(request)
    provider, client = _get_github_client(request, adapter)
    client.state = state
    auth_params = provider.get_auth_params(request, AuthAction.AUTHENTICATE)
    return client.get_redirect_url(adapter.authorize_url, auth_params)


def _parse_github_delete_state(state):
    if not state:
        return 'not_delete', None
    try:
        payload = signing.loads(
            state,
            salt=DELETE_GITHUB_STATE_SALT,
            max_age=int(DELETE_GITHUB_TTL.total_seconds()),
        )
    except signing.SignatureExpired:
        return 'expired', None
    except signing.BadSignature:
        return 'not_delete', None
    if not isinstance(payload, dict):
        return 'invalid', None
    try:
        uid = int(payload.get('uid'))
    except (TypeError, ValueError):
        return 'invalid', None
    nonce = payload.get('nonce')
    if not nonce or not isinstance(nonce, str):
        return 'invalid', None
    return 'valid', dict(uid=uid, nonce=nonce)


def _is_valid_github_row(row, uid, nonce, now):
    if not row or row.method != DELETE_METHOD_GITHUB:
        return False
    if row.dt_verified is not None or row.dt_expires <= now:
        return False
    expected = _hash_secret(uid, nonce)
    return hmac.compare_digest(row.secret_hash, expected)


def _github_redirect(result):
    return HttpResponseRedirect('/delete-account?github=' + result)


def _finish_github_verification(uid, nonce, github_uid):
    now = timezone.now()
    with transaction.atomic():
        user = User.objects.select_for_update().filter(pk=uid).first()
        if not user or not user.is_active or _is_admin(user):
            return _github_redirect('failed')
        row = UserDeleteVerification.objects.select_for_update().filter(
            user_id=uid
        ).first()
        if not _is_valid_github_row(row, uid, nonce, now):
            return _github_redirect('failed')
        method, error = _get_delete_method_or_error(user)
        if error or method != DELETE_METHOD_GITHUB:
            return _github_redirect('failed')
        social = SocialAccount.objects.filter(
            user_id=uid, provider='github'
        ).first()
        if not social:
            return _github_redirect('failed')
        if str(social.uid) != str(github_uid):
            return _github_redirect('mismatch')
        row.dt_verified = now
        row.dt_expires = now + DELETE_GITHUB_TTL
        row.save()
    return _github_redirect('verified')


def handle_github_delete_callback(request, adapter):
    """处理 GitHub 重新授权回调；返回 None 表示交给正常登录回调"""
    state = request.GET.get('state')
    status, payload = _parse_github_delete_state(state)
    if status == 'not_delete':
        return None
    if status != 'valid':
        return _github_redirect('failed')
    uid = payload['uid']
    nonce = payload['nonce']
    now = timezone.now()
    user = User.objects.filter(pk=uid, is_active=True).first()
    if not user or _is_admin(user):
        return _github_redirect('failed')
    row = UserDeleteVerification.objects.filter(user_id=uid).first()
    if not _is_valid_github_row(row, uid, nonce, now):
        return _github_redirect('failed')
    if 'error' in request.GET or 'code' not in request.GET:
        return _github_redirect('failed')
    try:
        provider, client = _get_github_client(request, adapter)
        access_token = client.get_access_token(request.GET.get('code'))
        token = access_token.get('access_token')
        if not token:
            return _github_redirect('failed')
        resp = oauth_api_request(
            'GET',
            adapter.profile_url,
            headers={'Authorization': 'token {}'.format(token)},
        )
        resp.raise_for_status()
        github_user = resp.json()
        github_uid = str(github_user.get('id'))
        if not github_uid or github_uid == 'None':
            return _github_redirect('failed')
    except Exception as ex:
        LOG.warning(
            'delete account github callback failed user_id=%s error=%s',
            uid, type(ex).__name__,
        )
        return _github_redirect('failed')
    return _finish_github_verification(uid, nonce, github_uid)


def _delete_user_data(user):
    user_id = user.id
    UserStory.objects.filter(user_id=user_id).delete()
    UserFeed.objects.filter(user_id=user_id).delete()
    UserPublish.objects.filter(user_id=user_id).delete()
    EmailConfirmation.objects.filter(
        email_address__user_id=user_id
    ).delete()
    Token.objects.filter(user_id=user_id).delete()
    session_keys = []
    for session in Session.objects.all().iterator():
        try:
            data = session.get_decoded()
        except Exception:
            # 无法解码的残留 session 与当前用户无关，跳过
            continue
        if str(data.get('_auth_user_id')) == str(user_id):
            session_keys.append(session.session_key)
    if session_keys:
        Session.objects.filter(session_key__in=session_keys).delete()
    SocialToken.objects.filter(account__user_id=user_id).update(
        token='', token_secret=''
    )
    for social in SocialAccount.objects.filter(user_id=user_id):
        social.uid = 'deleted-{}-{}'.format(user_id, social.id)
        social.extra_data = {}
        social.save(update_fields=['uid', 'extra_data'])
    for email_row in EmailAddress.objects.filter(user_id=user_id):
        email_row.email = 'deleted-{}-{}@rssant.invalid'.format(
            user_id, email_row.id
        )
        email_row.verified = False
        email_row.save(update_fields=['email', 'verified'])
    UserProfile.objects.filter(user_id=user_id).update(vip_info=None)
    user.username = 'deleted-{}@rssant.invalid'.format(user_id)
    user.email = 'deleted-{}@rssant.invalid'.format(user_id)
    user.first_name = ''
    user.last_name = ''
    user.set_unusable_password()
    user.is_active = False
    user.save(update_fields=[
        'username', 'email', 'first_name', 'last_name', 'password',
        'is_active',
    ])


@UserDeleteView.get('user/delete/info/')
def user_delete_info(request) -> T.dict:
    method, error = _get_delete_method_or_error(request.user)
    if error:
        return error
    now = timezone.now()
    row = UserDeleteVerification.objects.filter(
        user_id=request.user.id
    ).first()
    social = SocialAccount.objects.filter(
        user_id=request.user.id, provider='github'
    ).order_by('id').first()
    github_login = ''
    if social:
        github_login = (social.extra_data or {}).get('login') or ''
    github_verified = bool(
        row and row.method == DELETE_METHOD_GITHUB
        and row.dt_verified is not None
        and row.dt_expires > now
    )
    code_sent = bool(
        row and row.method == DELETE_METHOD_EMAIL_CODE
        and row.dt_expires > now
    )
    retry_after = 0
    if row and row.method == DELETE_METHOD_EMAIL_CODE:
        retry_after = _retry_after(row, now)
    return dict(
        method=method,
        email=request.user.email or '',
        username=request.user.username,
        github_login=github_login,
        github_verified=github_verified,
        code_sent=code_sent,
        retry_after=retry_after,
    )


@UserDeleteView.post('user/delete/code/')
def user_delete_code(request) -> T.dict:
    user = request.user
    now = timezone.now()
    code = str(secrets.randbelow(10 ** DELETE_CODE_LENGTH)).zfill(
        DELETE_CODE_LENGTH
    )
    secret_hash = _hash_secret(user.id, code)
    email = ''
    with transaction.atomic():
        user_locked = User.objects.select_for_update().filter(
            pk=user.pk
        ).first()
        if not user_locked or not user_locked.is_active:
            return _inactive_error()
        method, error = _get_delete_method_or_error(user_locked)
        if error:
            return error
        if method != DELETE_METHOD_EMAIL_CODE:
            return _verification_unavailable()
        email = user_locked.email
        row = UserDeleteVerification.objects.select_for_update().filter(
            user_id=user_locked.id
        ).first()
        if row:
            retry_after = _retry_after(row, now)
            if retry_after > 0:
                return _error(
                    'DELETE_CODE_TOO_FREQUENT',
                    '验证码发送过于频繁，请 {} 秒后再试'.format(retry_after),
                    status=429,
                    retry_after=retry_after,
                )
            row.method = DELETE_METHOD_EMAIL_CODE
            row.secret_hash = secret_hash
            row.attempts = 0
            row.dt_sent = now
            row.dt_expires = now + DELETE_CODE_TTL
            row.dt_verified = None
            row.save()
        else:
            UserDeleteVerification.objects.create(
                user=user_locked,
                method=DELETE_METHOD_EMAIL_CODE,
                secret_hash=secret_hash,
                attempts=0,
                dt_sent=now,
                dt_expires=now + DELETE_CODE_TTL,
                dt_verified=None,
            )
    try:
        sender = get_adapter(request).get_from_email()
        DELETE_ACCOUNT_CODE_TEMPLATE.send(
            sender,
            email,
            dict(email=email, code=code),
            raise_error=True,
        )
    except Exception:
        LOG.exception(
            'failed to send delete account code user_id=%s', user.id
        )
        UserDeleteVerification.objects.filter(
            user_id=user.id,
            method=DELETE_METHOD_EMAIL_CODE,
            secret_hash=secret_hash,
        ).delete()
        return _error(
            'DELETE_EMAIL_SEND_FAILED',
            '验证码邮件发送失败，请稍后重试',
            status=503,
        )
    return dict(
        email=email,
        expires_in=int(DELETE_CODE_TTL.total_seconds()),
    )


@UserDeleteView.post('user/delete/github/start/')
def user_delete_github_start(request) -> T.dict:
    user = request.user
    nonce = secrets.token_urlsafe(32)
    state = signing.dumps(
        dict(uid=user.id, nonce=nonce),
        salt=DELETE_GITHUB_STATE_SALT,
        compress=True,
    )
    now = timezone.now()
    try:
        with transaction.atomic():
            user_locked = User.objects.select_for_update().filter(
                pk=user.pk
            ).first()
            if not user_locked or not user_locked.is_active:
                return _inactive_error()
            method, error = _get_delete_method_or_error(user_locked)
            if error:
                return error
            if method != DELETE_METHOD_GITHUB:
                return _verification_unavailable()
            row = UserDeleteVerification.objects.select_for_update().filter(
                user_id=user_locked.id
            ).first()
            if row:
                row.method = DELETE_METHOD_GITHUB
                row.secret_hash = _hash_secret(user_locked.id, nonce)
                row.attempts = 0
                row.dt_sent = now
                row.dt_expires = now + DELETE_GITHUB_TTL
                row.dt_verified = None
                row.save()
            else:
                UserDeleteVerification.objects.create(
                    user=user_locked,
                    method=DELETE_METHOD_GITHUB,
                    secret_hash=_hash_secret(user_locked.id, nonce),
                    attempts=0,
                    dt_sent=now,
                    dt_expires=now + DELETE_GITHUB_TTL,
                    dt_verified=None,
                )
            url = _build_github_authorize_url(request, state)
    except Exception:
        LOG.exception(
            'failed to start delete account github verification user_id=%s',
            user.id,
        )
        return _error(
            'DELETE_GITHUB_START_FAILED',
            'GitHub 验证启动失败，请稍后重试',
            status=500,
        )
    return dict(url=url)


@UserDeleteView.post('user/delete/confirm/')
def user_delete_confirm(
    request,
    code: T.str.maxlen(16).optional,
) -> T.dict:
    user = request.user
    user_id = user.id
    try:
        with transaction.atomic():
            user_locked = User.objects.select_for_update().filter(
                pk=user_id
            ).first()
            if not user_locked or not user_locked.is_active:
                return _inactive_error()
            method, error = _get_delete_method_or_error(user_locked)
            if error:
                return error
            if method == DELETE_METHOD_NONE:
                return _verification_unavailable()
            now = timezone.now()
            row = UserDeleteVerification.objects.select_for_update().filter(
                user_id=user_id
            ).first()
            if method == DELETE_METHOD_EMAIL_CODE:
                if not row or row.method != DELETE_METHOD_EMAIL_CODE:
                    return _error(
                        'DELETE_CODE_REQUIRED',
                        '请先发送验证码',
                    )
                if row.dt_expires <= now:
                    row.delete()
                    return _error(
                        'DELETE_CODE_EXPIRED',
                        '验证码已过期，请重新发送验证码',
                    )
                if row.attempts >= DELETE_CODE_MAX_ATTEMPTS:
                    return _error(
                        'DELETE_CODE_ATTEMPTS_EXCEEDED',
                        '验证码错误次数过多，请重新发送验证码',
                    )
                is_valid = bool(
                    code and len(code) == DELETE_CODE_LENGTH
                    and code.isdigit()
                    and hmac.compare_digest(
                        row.secret_hash, _hash_secret(user_id, code)
                    )
                )
                if not is_valid:
                    row.attempts += 1
                    if row.attempts >= DELETE_CODE_MAX_ATTEMPTS:
                        row.save()
                        return _error(
                            'DELETE_CODE_ATTEMPTS_EXCEEDED',
                            '验证码错误次数过多，请重新发送验证码',
                        )
                    row.save()
                    return _error(
                        'DELETE_CODE_INVALID',
                        '验证码错误，请重新输入',
                    )
                row.delete()
            else:
                if (
                    not row or row.method != DELETE_METHOD_GITHUB
                    or row.dt_verified is None
                ):
                    return _error(
                        'DELETE_GITHUB_NOT_VERIFIED',
                        '请先完成 GitHub 身份验证',
                    )
                if row.dt_expires <= now:
                    row.delete()
                    return _error(
                        'DELETE_GITHUB_VERIFICATION_EXPIRED',
                        'GitHub 验证已过期，请重新验证',
                    )
                row.delete()
            _delete_user_data(user_locked)
    except Exception:
        LOG.exception('delete account failed user_id=%s', user_id)
        return _error(
            'DELETE_FAILED',
            '注销失败，请稍后重试',
            status=500,
        )
    UserPublish.internal_clear_cache()
    return dict(message='账号已注销')

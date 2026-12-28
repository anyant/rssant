import json
from types import SimpleNamespace
from unittest import mock

from django.http import HttpResponse
from django.test import Client, RequestFactory, SimpleTestCase
from validr import T, Compiler, Invalid

from django_rest_validr import RestRouter
from rssant.middleware.access import RssantAccessLogMiddleware
from rssant_api.activity import log_api_error
from rssant_asyncapi.rest_validr import ValidrRouteTableDef


def _invalid(schema, value):
    validator = Compiler().compile(schema)
    try:
        validator(value)
    except Invalid as ex:
        return ex
    raise AssertionError('expected Invalid')


class ValidrErrorResponseTests(SimpleTestCase):
    def test_django_rest_validr_does_not_echo_input(self):
        ex = _invalid(T.str.maxlen(5), 'secretpassword')
        response = RestRouter._response_from_invalid(ex)
        data = json.loads(response.content.decode('utf-8'))
        assert data == {
            'description': 'string length must <= 5',
            'position': '',
            'message': 'string length must <= 5',
            'field': None,
        }
        assert 'secretpassword' not in response.content.decode('utf-8')

    def test_django_rest_validr_nested_position(self):
        ex = _invalid(T.dict(a=T.int), {'a': 'notint'})
        data = json.loads(RestRouter._response_from_invalid(ex).content.decode('utf-8'))
        assert data['description'] == 'a: invalid int'
        assert data['position'] == 'a'
        assert data['field'] == 'a'
        assert 'notint' not in json.dumps(data)

    def test_asyncapi_validr_does_not_echo_input(self):
        ex = _invalid(T.str.maxlen(5), 'secretpassword')
        response = ValidrRouteTableDef._response_from_invalid(ex)
        data = json.loads(response.body.decode('utf-8'))
        assert data == {
            'description': 'string length must <= 5',
            'position': '',
            'message': 'string length must <= 5',
            'field': None,
        }
        assert 'secretpassword' not in response.body.decode('utf-8')


class ApiErrorLogMiddlewareTests(SimpleTestCase):
    def _call(self, status, *, body=None, content_type='application/json',
              method='POST', path='/api/v1/test', user=None):
        request = getattr(RequestFactory(), method.lower())(path)
        if user is not None:
            request.user = user
        if body is None:
            response = HttpResponse(b'', status=status, content_type=content_type)
        else:
            response = HttpResponse(
                json.dumps(body).encode('utf-8'), status=status,
                content_type=content_type,
            )
        middleware = RssantAccessLogMiddleware(lambda req: response)
        return middleware(request), response

    def test_4xx_logs_error_response_body(self):
        body = {'email': ['A user is already registered with this e-mail address.']}
        with mock.patch('rssant.middleware.access.log_api_error') as log_error:
            result, response = self._call(400, body=body)
        assert result is response
        log_error.assert_called_once()
        kwargs = log_error.call_args.kwargs
        assert kwargs['user_id'] == '-'
        assert kwargs['method'] == 'POST'
        assert kwargs['path'] == '/api/v1/test'
        assert kwargs['status'] == 400
        assert kwargs['ip'] == '127.0.0.1'
        assert kwargs['errors'] == json.dumps(body, ensure_ascii=False, separators=(',', ':'))

    def test_authenticated_user_id(self):
        user = SimpleNamespace(id=123, is_authenticated=True)
        with mock.patch('rssant.middleware.access.log_api_error') as log_error:
            self._call(403, body={'message': 'forbidden'}, user=user)
        assert log_error.call_args.kwargs['user_id'] == 123

    def test_non_json_error_body(self):
        with mock.patch('rssant.middleware.access.log_api_error') as log_error:
            self._call(500, body=None, content_type='text/html')
        kwargs = log_error.call_args.kwargs
        assert kwargs['status'] == 500
        assert kwargs['errors'] is None

    def test_success_not_logged(self):
        with mock.patch('rssant.middleware.access.log_api_error') as log_error:
            self._call(200, body={'ok': True})
            self._call(201, body={'ok': True})
        assert not log_error.called

    def test_non_api_path_not_logged(self):
        with mock.patch('rssant.middleware.access.log_api_error') as log_error:
            self._call(404, body={'message': 'not found'}, path='/other/path')
        assert not log_error.called

    def test_log_failure_does_not_change_response(self):
        with mock.patch(
            'rssant.middleware.access.log_api_error', side_effect=RuntimeError('boom'),
        ), self.assertLogs('rssant.middleware.access', level='ERROR'):
            result, response = self._call(400, body={'message': 'bad'})
        assert result is response
        assert result.status_code == 400

    def test_log_levels_and_format(self):
        with self.assertLogs('rssant_api.activity', level='WARNING') as cm:
            log_api_error(
                user_id='-', client='web', ip='1.2.3.4', method='POST',
                path='/api/v1/test', status=400, duration_ms=5, errors='{"message":"bad"}',
            )
        assert cm.output == [
            'WARNING:rssant_api.activity:API_ERROR user_id=- client=web ip=1.2.3.4 '
            'method=POST path=/api/v1/test status=400 duration_ms=5 '
            'errors={"message":"bad"}',
        ]
        with self.assertLogs('rssant_api.activity', level='ERROR') as cm:
            log_api_error(
                user_id=7, client='ai', ip=None, method='GET',
                path='/api/v1/test', status=500, duration_ms=9, errors=None,
            )
        assert cm.output == [
            'ERROR:rssant_api.activity:API_ERROR user_id=7 client=ai ip=- '
            'method=GET path=/api/v1/test status=500 duration_ms=9 errors=-',
        ]

    def test_middleware_5xx_logs_at_error_level(self):
        body = {'message': 'server error'}
        with self.assertLogs('rssant_api.activity', level='ERROR') as cm:
            result, _ = self._call(500, body=body)
        assert result.status_code == 500
        logs = '\n'.join(cm.output)
        assert 'API_ERROR' in logs
        assert 'status=500' in logs
        assert '"message":"server error"' in logs

    def test_login_invalid_password_not_leaked(self):
        raw_password = 'P' * 81
        with self.assertLogs('rssant_api.activity', level='WARNING') as cm:
            response = self.client.post(
                '/api/v1/user/login/',
                {'account': 'alice', 'password': raw_password},
                content_type='application/json',
            )
        assert response.status_code == 400
        assert raw_password not in response.content.decode('utf-8')
        logs = '\n'.join(cm.output)
        assert 'API_ERROR' in logs
        assert 'string length must <= 80' in logs
        assert raw_password not in logs

    def test_middleware_returned_error_is_logged(self):
        client = Client(enforce_csrf_checks=True)
        with self.assertLogs('rssant_api.activity', level='WARNING') as cm:
            response = client.post('/api/v1/accounts/signup/', {'username': 'x'})
        assert response.status_code == 403
        logs = '\n'.join(cm.output)
        assert 'API_ERROR' in logs
        assert 'path=/api/v1/accounts/signup/' in logs
        assert 'status=403' in logs

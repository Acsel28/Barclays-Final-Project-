"""Cookie/CSRF authentication for existing demo tools; no Kafka changes."""
import http.cookiejar
import json
import os
import urllib.error
import urllib.parse
import urllib.request

_opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
_token = ''


def _login(timeout):
    global _token
    api = os.environ.get('BACKEND_API', 'http://localhost:8080/api/v1').rstrip('/')
    with _opener.open(api + '/auth/csrf', timeout=timeout) as response:
        csrf = json.load(response)['token']
    body = urllib.parse.urlencode({'username': os.environ.get('BACKEND_USERNAME', 'user'),
                                   'password': os.environ.get('BACKEND_PASSWORD', 'DemoUser123!')}).encode()
    request = urllib.request.Request(api + '/auth/login', data=body, headers={'X-CSRF-TOKEN': csrf})
    with _opener.open(request, timeout=timeout):
        pass
    with _opener.open(api + '/auth/session', timeout=timeout) as response:
        _token = json.load(response)['csrfToken']


def open_url(request, timeout=15):
    request = urllib.request.Request(request) if isinstance(request, str) else request
    path = urllib.parse.urlparse(request.full_url).path
    protected = path.startswith(('/api/v1/', '/api/replay/'))
    mutation = request.get_method() not in ('GET', 'HEAD', 'OPTIONS')
    if protected and mutation and not _token:
        _login(timeout)
    if protected and mutation:
        request.add_header('X-CSRF-TOKEN', _token)
    try:
        return _opener.open(request, timeout=timeout)
    except urllib.error.HTTPError as failure:
        if not protected or failure.code != 401:
            raise
        failure.close()
        _login(timeout)
        if mutation:
            request.add_header('X-CSRF-TOKEN', _token)
        return _opener.open(request, timeout=timeout)

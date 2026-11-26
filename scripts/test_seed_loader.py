"""Regression checks for stable dataset identities; never publishes messages."""
import importlib.util
import pathlib
import sys
import unittest

sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location('seed_loader', pathlib.Path(__file__).with_name('seed-loader.py'))
loader = importlib.util.module_from_spec(spec)
spec.loader.exec_module(loader)


class DatasetIdentityTests(unittest.TestCase):
    def test_reruns_preserve_every_original_payload_and_business_identity(self):
        rows = loader.load_dataset()
        _, first = loader.remap(rows)
        _, again = loader.remap(rows)
        self.assertEqual(first, again)
        self.assertEqual([r['payload'] for r in rows], [r['payload'] for r in first])
        self.assertEqual([r['kafka_key'] for r in rows], [r['kafka_key'] for r in first])
        for duplicate in (r for r in first if r['scenario'] == 'duplicate'):
            original = next(r for r in first if r['message_id'] == duplicate['message_id'] and r['scenario'] != 'duplicate')
            self.assertEqual(duplicate['payload'], original['payload'])

    def test_explicit_fresh_runs_keep_intentional_duplicates_exact(self):
        rows = loader.load_dataset()
        _, first = loader.remap(rows, fresh_run=True)
        _, second = loader.remap(rows, fresh_run=True)
        valid_a = next(r for r in first if r['scenario'] == 'valid')
        valid_b = next(r for r in second if r['scenario'] == 'valid')
        self.assertNotEqual(valid_a['message_id'], valid_b['message_id'])
        self.assertNotEqual(valid_a['trade_id'], valid_b['trade_id'])
        for duplicate in (r for r in first if r['scenario'] == 'duplicate'):
            original = next(r for r in first if r['message_id'] == duplicate['message_id'] and r['scenario'] != 'duplicate')
            self.assertEqual(duplicate['payload'], original['payload'])
            self.assertEqual(duplicate['kafka_key'], original['kafka_key'])


class HttpSessionTests(unittest.TestCase):
    def test_unauthorised_poll_logs_in_once_and_retries(self):
        import io
        import json
        import urllib.error
        from unittest.mock import patch, Mock
        helper = sys.modules[loader.open_url.__module__]
        transport = Mock()
        transport.open.side_effect = [urllib.error.HTTPError('http://fixture/api/v1/trades', 401, '', {}, None),
            io.BytesIO(b'{"token":"before-login"}'), io.BytesIO(b''),
            io.BytesIO(b'{"csrfToken":"after-login"}'), io.BytesIO(b'{"data":[]}')]
        with patch.object(helper, '_opener', transport), patch.object(helper, '_token', ''), patch.dict(helper.os.environ,
                {'BACKEND_USERNAME':'test-user','BACKEND_PASSWORD':'test-password'}):
            with helper.open_url('http://fixture/api/v1/trades') as response:
                self.assertEqual(json.load(response), {'data': []})
            login = transport.open.call_args_list[2].args[0]
            self.assertEqual(login.get_header('X-csrf-token'), 'before-login')
            self.assertIn(b'username=test-user', login.data)
            self.assertEqual(helper._token, 'after-login')

    def test_mutations_include_csrf_and_forbidden_is_not_retried(self):
        import urllib.error
        import urllib.request
        from unittest.mock import patch, Mock
        helper = sys.modules[loader.open_url.__module__]
        transport = Mock()
        transport.open.side_effect = urllib.error.HTTPError('http://fixture/api/replay/M1', 403, '', {}, None)
        request = urllib.request.Request('http://fixture/api/replay/M1', data=b'{}')
        with patch.object(helper, '_opener', transport), patch.object(helper, '_token', 'session-token'):
            with self.assertRaises(urllib.error.HTTPError):
                helper.open_url(request)
            self.assertEqual(request.get_header('X-csrf-token'), 'session-token')
            self.assertEqual(transport.open.call_count, 1)


if __name__ == '__main__':
    unittest.main()

import importlib.util
import json
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock
from urllib.error import HTTPError
from urllib.request import Request, urlopen

spec = importlib.util.spec_from_file_location('service', Path(__file__).resolve().parents[1] / 'order_service.py')
service = importlib.util.module_from_spec(spec)
spec.loader.exec_module(service)


class OrderServiceTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        service.DB_PATH = str(Path(self.tmp.name) / 'orders.db')
        with service.connect() as db:
            db.execute('CREATE TABLE orders(id TEXT PRIMARY KEY, body TEXT NOT NULL)')
        self.server = service.ThreadingHTTPServer(('127.0.0.1', 0), service.Handler)
        self.server.producer = Mock()
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f'http://127.0.0.1:{self.server.server_port}'
        self.payload = dict(customerName='QA', product='Book', quantity=2, unitPrice=12500)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        self.tmp.cleanup()

    def request(self, method, path, body=None, raw=None):
        request = Request(self.base + path, data=raw if raw is not None else (json.dumps(body).encode() if body is not None else None),
                          headers={'Content-Type': 'application/json'}, method=method)
        try:
            response = urlopen(request, timeout=3)
        except HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response)

    def test_create_get_list_and_event(self):
        status, created = self.request('POST', '/orders', self.payload)
        self.assertEqual(status, 201)
        self.assertEqual(created['total'], 25000)
        self.assertEqual(self.request('GET', '/orders/' + created['id']), (200, created))
        self.assertEqual(self.request('GET', '/orders'), (200, [created]))
        self.server.producer.send.assert_called_once_with(service.TOPIC, key=created['id'],
            value={'eventType': 'ORDER_CREATED', 'orderId': created['id'], 'order': created})
        self.server.producer.send.return_value.get.assert_called_once_with(timeout=10)

    def test_negative_fixtures_and_malformed_json(self):
        fixtures = Path(__file__).resolve().parents[2] / 'Data Files/invalid-orders.json'
        for case in json.loads(fixtures.read_text()):
            with self.subTest(case=case['name']):
                self.assertEqual(self.request('POST', '/orders', case['payload'])[0], 400)
        self.assertEqual(self.request('POST', '/orders', raw=b'{broken')[0], 400)
        self.assertEqual(self.request('GET', '/orders/missing')[0], 404)
        self.server.producer.send.assert_not_called()

    def test_publish_failure_rolls_back_order(self):
        self.server.producer.send.return_value.get.side_effect = TimeoutError('Broker unavailable')
        with self.assertLogs(level='ERROR'):
            self.assertEqual(self.request('POST', '/orders', self.payload)[0], 503)
        self.assertEqual(self.request('GET', '/orders'), (200, []))


if __name__ == '__main__':
    unittest.main()

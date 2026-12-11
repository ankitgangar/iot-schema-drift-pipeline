import json
import tempfile
import unittest
from pathlib import Path
from schema_handler import normalize, parse_message
from producer import make_reading
from consumer import create_table, store_batch, reject

class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.data = dict(device_id='sensor_01', temperature=28.5, humidity=65,
                         timestamp='2026-01-01T10:00:00Z', schema_version=1)
    def test_normal(self):
        self.assertEqual(normalize(self.data)['temperature_celsius'], 28.5)
    def test_added_field(self):
        self.data.update(schema_version=2, battery=90)
        self.assertEqual(normalize(self.data)['battery'], 90)
    def test_missing_optional(self):
        self.data['schema_version'] = 2
        self.assertIsNone(normalize(self.data)['battery'])
    def test_renamed(self):
        self.data.update(schema_version=3, temperature_celsius=self.data.pop('temperature'))
        self.assertEqual(normalize(self.data)['temperature_celsius'], 28.5)
    def test_numeric_string(self):
        self.data.update(schema_version=3, temperature_celsius='28.5')
        del self.data['temperature']
        self.assertIsInstance(normalize(self.data)['temperature_celsius'], float)
    def test_invalid_ranges(self):
        for field, value in [('temperature', 101), ('humidity', -1), ('battery', 101), ('temperature', 'NaN')]:
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                normalize(dict(self.data, **{field: value}))
    def test_unknown_version(self):
        with self.assertRaises(ValueError):
            normalize(dict(self.data, schema_version=99))
    def test_malformed_json(self):
        with self.assertRaises(ValueError):
            parse_message(b'{bad json')
    def test_missing_required(self):
        del self.data['humidity']
        with self.assertRaises(ValueError):
            normalize(self.data)
    def test_producer_versions(self):
        self.assertEqual([normalize(make_reading(i))['schema_version'] for i in (0, 5, 10, 15)], [1, 2, 3, 1])
    def test_rejection_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'rejected.jsonl'
            reject(b'{bad', 'invalid JSON', path)
            self.assertEqual(json.loads(path.read_text())['raw'], '{bad')
    def test_database(self):
        try:
            import duckdb
            import pandas
        except ImportError:
            self.skipTest('DuckDB or Pandas not installed')
        with duckdb.connect(':memory:') as db:
            create_table(db)
            store_batch(db, [normalize(self.data)] * 5)
            self.assertEqual(db.execute('SELECT count(*), count(battery) FROM sensor_readings').fetchone(), (5, 0))

if __name__ == '__main__':
    unittest.main()

"""Convert three incoming schemas into one consistent record."""
import json
import logging
import math
from datetime import datetime, timezone

log = logging.getLogger(__name__)

def number(value, name, low, high):
    if isinstance(value, bool):
        raise ValueError(f'{name} must be numeric')
    try:
        value = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f'{name} must be numeric') from None
    if not math.isfinite(value) or not low <= value <= high:
        raise ValueError(f'{name} outside range {low} to {high}')
    return value

def normalize(data):
    if not isinstance(data, dict):
        raise ValueError('Expected a JSON object')
    version = data.get('schema_version')
    if type(version) is not int or version not in (1, 2, 3):
        raise ValueError('Unknown schema version')
    temp_key = 'temperature_celsius' if version == 3 else 'temperature'
    required = {'device_id', temp_key, 'humidity', 'timestamp', 'schema_version'}
    expected = required | ({'battery'} if version >= 2 else set())
    missing = required - data.keys()
    extra = data.keys() - expected
    if extra or expected - data.keys():
        log.warning('Schema drift: extra=%s missing=%s', sorted(extra), sorted(expected - data.keys()))
    if missing:
        raise ValueError(f'Missing required fields: {sorted(missing)}')
    if not isinstance(data['device_id'], str) or not data['device_id'].strip():
        raise ValueError('Invalid device_id')
    if not isinstance(data['timestamp'], str):
        raise ValueError('Invalid timestamp')
    stamp = datetime.fromisoformat(data['timestamp'].replace('Z', '+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('Timestamp must include timezone')
    return dict(device_id=data['device_id'].strip(),
                temperature_celsius=number(data[temp_key], 'temperature', -50, 100),
                humidity=number(data['humidity'], 'humidity', 0, 100),
                battery=None if data.get('battery') is None else number(data['battery'], 'battery', 0, 100),
                timestamp=stamp.astimezone(timezone.utc), schema_version=version,
                ingestion_time=datetime.now(timezone.utc))

def parse_message(raw):
    return normalize(json.loads(raw))

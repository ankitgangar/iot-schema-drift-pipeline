"""Read Kafka messages, validate, and save small batches before committing offsets."""
import json
import logging
import os
import time
from schema_handler import parse_message

BATCH_SIZE = 5
FLUSH_SECONDS = 5
DATABASE = 'sensor_data.duckdb'
log = logging.getLogger(__name__)

def setup_logging():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s',
                        handlers=[logging.FileHandler('pipeline.log', encoding='utf-8'), logging.StreamHandler()])

def create_table(db):
    db.execute('''CREATE TABLE IF NOT EXISTS sensor_readings (
        device_id VARCHAR, temperature_celsius DOUBLE, humidity DOUBLE,
        battery DOUBLE, timestamp TIMESTAMPTZ, schema_version INTEGER,
        ingestion_time TIMESTAMPTZ)''')

def store_batch(db, records):
    if not records:
        return
    import pandas as pd
    frame = pd.DataFrame(records)
    frame.columns = frame.columns.str.strip().str.lower()
    for column in ('temperature_celsius', 'humidity', 'battery'):
        frame[column] = pd.to_numeric(frame[column]).astype('float64')
    frame['schema_version'] = frame['schema_version'].astype('int64')
    for column in ('timestamp', 'ingestion_time'):
        frame[column] = pd.to_datetime(frame[column], utc=True)
    db.register('batch_frame', frame)
    try:
        db.execute('''INSERT INTO sensor_readings SELECT device_id, temperature_celsius,
            humidity, battery, timestamp, schema_version, ingestion_time FROM batch_frame''')
    finally:
        db.unregister('batch_frame')
    log.info('Stored %s records', len(records))

def reject(raw, reason, path='rejected_data.jsonl'):
    log.warning('Invalid data / quality failure: %s', reason)
    with open(path, 'a', encoding='utf-8') as file:
        file.write(json.dumps({'raw': raw.decode('utf-8', errors='replace'), 'error': str(reason)}) + '\n')
        file.flush()
        os.fsync(file.fileno())

def main():
    import duckdb
    from kafka import KafkaConsumer
    from kafka.structs import OffsetAndMetadata
    setup_logging()
    db = duckdb.connect(DATABASE)
    consumer = None
    batch, offsets = [], {}
    last_version = None
    started = time.monotonic()
    def flush():
        nonlocal started
        if offsets:
            store_batch(db, batch)
            # Commit only the next offsets of messages actually handled.
            consumer.commit(offsets=offsets.copy())
            batch.clear()
            offsets.clear()
        started = time.monotonic()
    try:
        create_table(db)
        consumer = KafkaConsumer('sensor-data',
         bootstrap_servers='127.0.0.1:9092',
                                 group_id='sensor-pipeline', auto_offset_reset='earliest',
                                 enable_auto_commit=False)
        while True:
            messages = consumer.poll(timeout_ms=500, max_records=5)
            for partition, items in messages.items():
                for message in items:
                    try:
                        record = parse_message(message.value)
                    except (ValueError, TypeError, OverflowError) as error:
                        reject(message.value, error)
                    else:
                        version = record['schema_version']
                        if last_version is not None and version != last_version:
                            log.warning('Schema drift: version %s -> %s', last_version, version)
                        last_version = version
                        batch.append(record)
                    offsets[partition] = OffsetAndMetadata(message.offset + 1, '', -1) if 'leader_epoch' in OffsetAndMetadata._fields else OffsetAndMetadata(message.offset + 1, '')
                    if len(batch) >= BATCH_SIZE:
                        flush()
            if time.monotonic() - started >= FLUSH_SECONDS:
                flush()
    except KeyboardInterrupt:
        log.info('Stopping consumer; uncommitted records can be replayed.')
        # Do not retry an interrupted write/commit: its outcome may be uncertain.
    except Exception:
        log.exception('Pipeline or database error; stopping without committing pending offsets')
        raise
    finally:
        if consumer is not None:
            consumer.close(autocommit=False)
        db.close()

if __name__ == '__main__':
    main()


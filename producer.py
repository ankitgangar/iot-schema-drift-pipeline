"""Generate a reading every two seconds; change schema every five readings."""
import json
import random
import time
from datetime import datetime, timezone

def make_reading(index):
    version = (index // 5) % 3 + 1
    temperature = round(random.uniform(20, 40), 1)
    data = dict(device_id=f'sensor_{random.randint(1, 3):02}',
                humidity=random.randint(40, 80),
                timestamp=datetime.now(timezone.utc).isoformat(), schema_version=version)
    if version == 3:
        data['temperature_celsius'] = str(temperature)
    else:
        data['temperature'] = temperature
    if version >= 2:
        data['battery'] = random.randint(50, 100)
    return data

def main():
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers='127.0.0.1:9092',
                             value_serializer=lambda value: json.dumps(value).encode('utf-8'), acks='all')
    index = 0
    try:
        while True:
            data = make_reading(index)
            producer.send('sensor-data', data).get(timeout=10)
            print('Sent:', data, flush=True)
            index += 1
            time.sleep(2)
    except KeyboardInterrupt:
        print('Producer stopped.')
    finally:
        producer.close()

if __name__ == '__main__':
    main()

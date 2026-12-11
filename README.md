# Real-Time IoT Ingestion Pipeline with Schema Drift Handling

Third-year B.Sc. Data Science | Data Engineering for Data Science

## Introduction and objectives
Simulate IoT readings, stream JSON through Kafka, handle changing schemas without restarting the consumer, transform data using Pandas, and store analytics-ready rows in DuckDB.

## Stack
Python 3.11 or 3.12, Apache Kafka, kafka-python, Pandas, DuckDB, JSON, Python logging and Docker Compose. Kafka runs in Docker; Python runs on Windows.

## Architecture
```text
Producer -> Kafka (sensor-data) -> Consumer -> Schema handler
                                      |            |
                                      |            +-> Rejected JSONL + logs
                                      v
                               Pandas micro-batch -> DuckDB -> Analytics
```

## Windows setup (PowerShell)
Install Python and Docker Desktop (Linux containers), start Docker Desktop, extract the project and open PowerShell in the project folder.
```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d
docker compose logs --tail 30 kafka
```
Wait until Kafka has started. Create the topic (once):
```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic sensor-data --partitions 1 --replication-factor 1
.\.venv\Scripts\python.exe -m unittest -v
```

## Run
Open two PowerShell terminals in the same folder. In terminal 1:
```powershell
.\.venv\Scripts\python.exe consumer.py
```
In terminal 2:
```powershell
.\.venv\Scripts\python.exe producer.py
```
Run for at least 35 seconds to observe all three versions. Stop producer with Ctrl+C, wait at least 6 seconds for the consumer's timed flush, then stop consumer with Ctrl+C. Run:
```powershell
.\.venv\Scripts\python.exe analytics.py
Get-Content pipeline.log -Tail 20
docker compose down
```

## Expected output (illustrative, not measured)
Producer prints Sent messages; consumer prints Stored 5 records or smaller batches and WARNING Schema drift: version 1 -> 2, then 2 -> 3. Analytics prints total records, average temperature/humidity, min/max temperature and counts per version. Exact values vary. Database and pipeline.log are generated automatically; rejected_data.jsonl is created on first rejection.

## Schema drift
V1 uses temperature and no battery. V2 adds optional battery. V3 renames temperature to temperature_celsius and sends a string. The handler maps both names to one column, casts numeric values, and uses SQL NULL for missing battery. Unexpected fields are logged and ignored. Required missing fields, unknown versions, invalid timestamps and out-of-range readings are rejected. Demo ranges: -50 to 100 Celsius, 0 to 100 percent humidity/battery.

## Optional rejection demonstration
While consumer is running, use another PowerShell terminal:
```powershell
'{bad json' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic sensor-data
Get-Content rejected_data.jsonl
```

## Reliability and limitations
Auto-commit is disabled. Only processed offsets are committed after successful database insertion or durable rejection logging. Delivery is at least once: a crash between insert and commit may duplicate rows. One consumer and one partition are intended; no production rebalance handling or deduplication. Ctrl+C leaves pending offsets for replay; stop producer and wait for timed flush first. Run analytics only after consumer stops. No external schema registry is required.

## Verification
Authoring environment: 11 tests passed, one database test skipped because DuckDB was unavailable. Python compilation passed. Kafka/Docker end-to-end execution was not possible here; run the commands above to verify locally.

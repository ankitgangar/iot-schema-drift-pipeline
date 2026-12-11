# Build a Real-Time Ingestion Pipeline with Schema Drift Handling

**Subject:** Data Engineering for Data Science  
**Class:** Third-year B.Sc. Data Science  
**Student name / roll number:** __________________

## 1. Introduction
IoT devices continuously generate measurements. A streaming pipeline collects and processes these measurements as they arrive. Schema drift occurs when the structure or type of incoming data changes over time.

## 2. Problem statement
A pipeline expecting only one JSON format may fail when a sensor adds a field, renames a field or changes its data type. The project demonstrates a simple way to accept three known formats without changing the warehouse table or restarting the consumer.

## 3. Objectives
Generate sensor readings, transport them using Kafka, validate and normalize evolving schemas, transform micro-batches with Pandas, store data in DuckDB and calculate descriptive statistics.

## 4. System architecture
```text
IoT simulator -> Kafka -> Consumer -> Schema validation -> Pandas -> DuckDB
                                         |                          |
                                         v                          v
                                    Rejected JSONL               SQL analytics
```

## 5. Implementation
The producer generates random temperature, humidity and battery values every two seconds. It switches versions every five messages. Kafka stores messages in the sensor-data topic. The consumer polls Kafka, validates each JSON message and buffers valid records. It writes when five valid records accumulate or five seconds elapse. Pandas converts columns to consistent numeric and timestamp types. DuckDB stores the transformed data in sensor_readings. Analytics uses SQL COUNT, AVG, MIN, MAX and GROUP BY. Logging records schema transitions, invalid readings and database errors. Invalid messages are written to a JSONL file. Offsets are committed only after insertion or rejection logging succeeds.

## 6. Schema drift handling
| Version | Incoming change | Handling |
|---|---|---|
| 1 | Original temperature field | Rename to temperature_celsius; battery NULL |
| 2 | Battery added | Accept optional battery |
| 3 | Temperature renamed and sent as string | Map renamed field and convert to float |

The handler uses version-specific required fields and a fixed output dictionary. Extra fields are logged and ignored. Missing required fields and unsupported versions are rejected. Missing optional battery values become NULL. Temperature is limited to -50 to 100 Celsius; humidity and battery to 0–100 percent. These are project-defined validation rules, not universal sensor specifications.

## 7. Testing and results
The Python unittest suite contains 12 tests. In the authoring environment, 11 passed and one database test was skipped because DuckDB could not be installed. Syntax compilation passed. Tests cover normal data, added and missing optional fields, renamed fields, numeric strings, invalid ranges, unknown versions, malformed JSON, missing required fields, producer version rotation and rejection file creation. The database test checks insertion and NULL handling. Kafka end-to-end execution was not verified because Docker was unavailable. Run the tests and demonstration on Windows before submission; add actual terminal screenshots and analytics results here. No measured analytics values are claimed.

## 8. Advantages
Simple architecture, continuous ingestion, stable warehouse schema, basic data quality checks, small batches and easy SQL analytics.

## 9. Limitations
Only three predefined versions are supported. The single-broker setup has no redundancy. At-least-once processing can produce duplicate records after failures. The demo assumes a single consumer and partition. DuckDB analytics runs after the writer stops. There is no external schema registry or automatic support for arbitrary future versions.

## 10. Conclusion
The project demonstrates how known schema changes can be handled through version detection, normalization and validation. Kafka separates the producer and consumer, while Pandas and DuckDB prepare and store data for analysis. Full runtime verification remains a local demonstration task.

## 11. References
- Apache Kafka documentation: https://kafka.apache.org/documentation/
- kafka-python: https://kafka-python.readthedocs.io/
- Pandas: https://pandas.pydata.org/docs/
- DuckDB: https://duckdb.org/docs/
- Python logging: https://docs.python.org/3/library/logging.html

## 12. Viva questions and answers
1. **What is data ingestion?** Collecting data from sources into a processing or storage system.
2. **What is Kafka?** A platform for publishing and consuming streams of events.
3. **What is a topic?** A named stream of messages in Kafka.
4. **What is schema drift?** A change in data fields, names or types over time.
5. **How is schema drift handled here?** Version detection and mapping into a common schema.
6. **Why use Pandas?** To transform batches into consistent columns and data types.
7. **Why use DuckDB?** It is a lightweight local analytical SQL database.
8. **What is a micro-batch?** A small group of records processed together rather than one at a time.
9. **What is a Kafka offset?** A message position in a partition; committing the next offset records processing progress.
10. **What happens to invalid records?** They are logged and saved in a separate JSONL file rather than inserted into the warehouse.

"""Run after stopping the consumer."""
def main():
    import duckdb
    with duckdb.connect('sensor_data.duckdb', read_only=True) as db:
        print(db.execute('''SELECT count(*) AS total_records,
            round(avg(temperature_celsius), 2) AS avg_temperature,
            round(avg(humidity), 2) AS avg_humidity,
            min(temperature_celsius) AS min_temperature,
            max(temperature_celsius) AS max_temperature FROM sensor_readings''').fetchdf().to_string(index=False))
        print('\nRecords per schema version:')
        print(db.execute('SELECT schema_version, count(*) AS records FROM sensor_readings GROUP BY schema_version ORDER BY schema_version').fetchdf().to_string(index=False))

if __name__ == '__main__':
    main()

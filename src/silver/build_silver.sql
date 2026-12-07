-- Build the silver layer from bronze/f1/ and write it as Parquet to silver/f1/.
-- __BUCKET__ is replaced by $KUBERNETES_NAMESPACE in run_silver.sh.

CREATE OR REPLACE MACRO bronze(name) AS 's3://__BUCKET__/bronze/f1/' || name || '.csv';

-- races
-- TODO keep raceId, year, round, circuitId, name, date

-- results
-- TODO grid 0 -> NULL, position \N -> NULL, remove duplicates

-- qualifying
-- TODO empty q1/q2/q3 -> NULL, lap times to milliseconds

-- pit_stops
-- TODO use milliseconds, check it against duration

-- drivers, constructors, status
-- TODO cast types, trim strings

-- TODO COPY each table to 's3://__BUCKET__/silver/f1/<table>.parquet' (FORMAT parquet)

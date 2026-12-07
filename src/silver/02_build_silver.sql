-- Build the silver layer from bronze/f1/ and write it as Parquet to silver/f1/.
-- The bucket comes from init.sql: getvariable('bucket') = s3://<namespace>.

CREATE OR REPLACE MACRO bronze(name) AS getvariable('bucket') || '/bronze/f1/' || name || '.csv';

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

-- TODO COPY each table to getvariable('bucket') || '/silver/f1/<table>.parquet' (FORMAT parquet)

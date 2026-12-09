-- Build the silver layer from bronze/f1/ and write it as Parquet to silver/f1/.
-- The bucket comes from init.sql: getvariable('bucket') = s3://<namespace>.

CREATE OR REPLACE MACRO bronze(name) AS getvariable('bucket') || '/bronze/f1/' || name || '.csv';

-- "1:27.452" or "87.452" -> milliseconds, NULL if empty or not a time
CREATE OR REPLACE MACRO time_to_ms(t) AS
    CASE
        WHEN t IS NULL OR trim(t) = '' THEN NULL
        WHEN t LIKE '%:%' THEN CAST(round((TRY_CAST(split_part(t, ':', 1) AS INTEGER) * 60
                                           + TRY_CAST(split_part(t, ':', 2) AS DOUBLE)) * 1000) AS INTEGER)
        ELSE CAST(round(TRY_CAST(t AS DOUBLE) * 1000) AS INTEGER)
    END;

-- races
CREATE OR REPLACE TABLE races AS
SELECT
    CAST(raceId AS INTEGER) AS race_id,
    CAST(year AS SMALLINT) AS year,
    CAST(round AS SMALLINT) AS round,
    CAST(circuitId AS INTEGER) AS circuit_id,
    trim(name) AS race_name,
    CAST(date AS DATE) AS race_date
FROM read_csv(bronze('races'), header = true, nullstr = '\N', all_varchar = true);

-- status
CREATE OR REPLACE TABLE status AS
SELECT CAST(statusId AS INTEGER) AS status_id, trim(status) AS status
FROM read_csv(bronze('status'), header = true, nullstr = '\N', all_varchar = true);

-- results: grid 0 -> NULL (pit lane start), finish_position NULL when not classified, shared cars kept
CREATE OR REPLACE TABLE results AS
SELECT
    CAST(r.resultId AS INTEGER) AS result_id,
    CAST(r.raceId AS INTEGER) AS race_id,
    CAST(r.driverId AS INTEGER) AS driver_id,
    CAST(r.constructorId AS INTEGER) AS constructor_id,
    CAST(NULLIF(r.grid, '0') AS SMALLINT) AS grid,
    coalesce(r.grid = '0', false) AS pit_lane_start,
    -- Taken from positionText: since 2025 the source also fills position for R, W and D rows,
    -- and in race 71 (2005) two classified rows have no position
    CASE WHEN regexp_full_match(r.positionText, '[0-9]+') THEN CAST(r.positionText AS SMALLINT) END AS finish_position,
    r.positionText AS position_text,
    CAST(r.positionOrder AS SMALLINT) AS position_order,
    CAST(r.points AS DOUBLE) AS points,
    CAST(r.laps AS SMALLINT) AS laps,
    CAST(r.milliseconds AS INTEGER) AS race_time_ms,
    CAST(r.statusId AS INTEGER) AS status_id,
    coalesce(s.status = 'Finished' OR s.status LIKE '+% Lap%', false) AS finished
FROM read_csv(bronze('results'), header = true, nullstr = '\N', all_varchar = true) r
LEFT JOIN status s ON s.status_id = CAST(r.statusId AS INTEGER);

-- qualifying: empty q1/q2/q3 -> NULL, lap times in milliseconds
CREATE OR REPLACE TABLE qualifying AS
SELECT
    CAST(qualifyId AS INTEGER) AS qualify_id,
    CAST(raceId AS INTEGER) AS race_id,
    CAST(driverId AS INTEGER) AS driver_id,
    CAST(constructorId AS INTEGER) AS constructor_id,
    CAST(position AS SMALLINT) AS quali_position,
    time_to_ms(q1) AS q1_ms,
    time_to_ms(q2) AS q2_ms,
    time_to_ms(q3) AS q3_ms
FROM read_csv(bronze('qualifying'), header = true, nullstr = '\N', all_varchar = true);

-- pit_stops: milliseconds column used, stops over 60 s flagged
CREATE OR REPLACE TABLE pit_stops AS
SELECT
    CAST(raceId AS INTEGER) AS race_id,
    CAST(driverId AS INTEGER) AS driver_id,
    CAST(stop AS SMALLINT) AS stop,
    CAST(lap AS SMALLINT) AS lap,
    CAST(milliseconds AS INTEGER) AS duration_ms,
    coalesce(CAST(milliseconds AS INTEGER) > 60000, false) AS is_outlier
FROM read_csv(bronze('pit_stops'), header = true, nullstr = '\N', all_varchar = true);

-- drivers
CREATE OR REPLACE TABLE drivers AS
SELECT
    CAST(driverId AS INTEGER) AS driver_id,
    trim(driverRef) AS driver_ref,
    NULLIF(trim(code), '') AS code,
    trim(forename) AS forename,
    trim(surname) AS surname,
    CAST(dob AS DATE) AS dob,
    trim(nationality) AS nationality
FROM read_csv(bronze('drivers'), header = true, nullstr = '\N', all_varchar = true);

-- constructors
CREATE OR REPLACE TABLE constructors AS
SELECT
    CAST(constructorId AS INTEGER) AS constructor_id,
    trim(constructorRef) AS constructor_ref,
    trim(name) AS name,
    trim(nationality) AS nationality
FROM read_csv(bronze('constructors'), header = true, nullstr = '\N', all_varchar = true);

-- Write each table to silver/f1/
SET VARIABLE silver = getvariable('bucket') || '/silver/f1/';
COPY races TO (getvariable('silver') || 'races.parquet') (FORMAT parquet);
COPY results TO (getvariable('silver') || 'results.parquet') (FORMAT parquet);
COPY qualifying TO (getvariable('silver') || 'qualifying.parquet') (FORMAT parquet);
COPY pit_stops TO (getvariable('silver') || 'pit_stops.parquet') (FORMAT parquet);
COPY drivers TO (getvariable('silver') || 'drivers.parquet') (FORMAT parquet);
COPY constructors TO (getvariable('silver') || 'constructors.parquet') (FORMAT parquet);
COPY status TO (getvariable('silver') || 'status.parquet') (FORMAT parquet);

-- Row counts written to silver
SELECT 'races' AS table_name, count(*) AS rows FROM races
UNION ALL SELECT 'results', count(*) FROM results
UNION ALL SELECT 'qualifying', count(*) FROM qualifying
UNION ALL SELECT 'pit_stops', count(*) FROM pit_stops
UNION ALL SELECT 'drivers', count(*) FROM drivers
UNION ALL SELECT 'constructors', count(*) FROM constructors
UNION ALL SELECT 'status', count(*) FROM status;

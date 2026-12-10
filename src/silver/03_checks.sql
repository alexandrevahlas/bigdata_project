-- Checks on the silver tables written by 02_build_silver.sql.
-- Each check returns ok = true on the real data. After that, the checks are run
-- again on 8 copies with one thing changed on purpose, and the check named for each copy must fail.
-- The last query prints the pass line only if both are true, and run_silver.sh looks for that line.
-- The bucket comes from init.sql: getvariable('bucket') = s3://<namespace>.

CREATE OR REPLACE MACRO bronze(name) AS getvariable('bucket') || '/bronze/f1/' || name || '.csv';
CREATE OR REPLACE MACRO silver(name) AS getvariable('bucket') || '/silver/f1/' || name || '.parquet';

-- Bronze row counts
CREATE TEMP TABLE bronze_counts AS
SELECT 'races' AS t, count(*) AS n FROM read_csv(bronze('races'), header = true, all_varchar = true)
UNION ALL SELECT 'results', count(*) FROM read_csv(bronze('results'), header = true, all_varchar = true)
UNION ALL SELECT 'qualifying', count(*) FROM read_csv(bronze('qualifying'), header = true, all_varchar = true)
UNION ALL SELECT 'pit_stops', count(*) FROM read_csv(bronze('pit_stops'), header = true, all_varchar = true)
UNION ALL SELECT 'drivers', count(*) FROM read_csv(bronze('drivers'), header = true, all_varchar = true)
UNION ALL SELECT 'constructors', count(*) FROM read_csv(bronze('constructors'), header = true, all_varchar = true)
UNION ALL SELECT 'status', count(*) FROM read_csv(bronze('status'), header = true, all_varchar = true);

-- Expected number of pit lane starts: grid = 0 in bronze
CREATE TEMP TABLE expected_pit_lane AS
SELECT count(*) AS n FROM read_csv(bronze('results'), header = true, nullstr = '\N', all_varchar = true)
WHERE grid = '0';

-- Silver tables
CREATE TEMP TABLE s_races AS FROM read_parquet(silver('races'));
CREATE TEMP TABLE s_results AS FROM read_parquet(silver('results'));
CREATE TEMP TABLE s_qualifying AS FROM read_parquet(silver('qualifying'));
CREATE TEMP TABLE s_pit_stops AS FROM read_parquet(silver('pit_stops'));
CREATE TEMP TABLE s_drivers AS FROM read_parquet(silver('drivers'));
CREATE TEMP TABLE s_constructors AS FROM read_parquet(silver('constructors'));
CREATE TEMP TABLE s_status AS FROM read_parquet(silver('status'));

-- The checks read these views, so they can be pointed to a bad copy later
CREATE OR REPLACE TEMP VIEW races AS FROM s_races;
CREATE OR REPLACE TEMP VIEW results AS FROM s_results;
CREATE OR REPLACE TEMP VIEW qualifying AS FROM s_qualifying;
CREATE OR REPLACE TEMP VIEW pit_stops AS FROM s_pit_stops;
CREATE OR REPLACE TEMP VIEW drivers AS FROM s_drivers;
CREATE OR REPLACE TEMP VIEW constructors AS FROM s_constructors;
CREATE OR REPLACE TEMP VIEW status AS FROM s_status;

CREATE OR REPLACE TEMP MACRO silver_checks() AS TABLE
WITH silver_counts AS (
    SELECT 'races' AS t, count(*) AS n FROM races
    UNION ALL SELECT 'results', count(*) FROM results
    UNION ALL SELECT 'qualifying', count(*) FROM qualifying
    UNION ALL SELECT 'pit_stops', count(*) FROM pit_stops
    UNION ALL SELECT 'drivers', count(*) FROM drivers
    UNION ALL SELECT 'constructors', count(*) FROM constructors
    UNION ALL SELECT 'status', count(*) FROM status
),
checks AS (
    -- 1. Row counts bronze = silver, for every table
    SELECT 'rows bronze = silver: ' || b.t AS check_name, b.n AS expected, s.n AS actual
    FROM bronze_counts b JOIN silver_counts s USING (t)
    -- 2. Unique ids
    UNION ALL SELECT 'unique races.race_id', 0, count(*) - count(DISTINCT race_id) FROM races
    UNION ALL SELECT 'unique results.result_id', 0, count(*) - count(DISTINCT result_id) FROM results
    UNION ALL SELECT 'unique qualifying.qualify_id', 0, count(*) - count(DISTINCT qualify_id) FROM qualifying
    UNION ALL SELECT 'unique pit_stops (race_id, driver_id, stop)', 0, count(*) - count(DISTINCT (race_id, driver_id, stop)) FROM pit_stops
    UNION ALL SELECT 'unique drivers.driver_id', 0, count(*) - count(DISTINCT driver_id) FROM drivers
    UNION ALL SELECT 'unique constructors.constructor_id', 0, count(*) - count(DISTINCT constructor_id) FROM constructors
    UNION ALL SELECT 'unique status.status_id', 0, count(*) - count(DISTINCT status_id) FROM status
    -- 3. Pit lane starts: one per grid = 0 in bronze, and grid is NULL for them
    UNION ALL SELECT 'pit_lane_start count = grid 0 in bronze', (SELECT n FROM expected_pit_lane), count(*) FILTER (WHERE pit_lane_start) FROM results
    UNION ALL SELECT 'grid NULL when pit_lane_start', 0, count(*) FILTER (WHERE pit_lane_start AND grid IS NOT NULL) FROM results
    -- 4. No orphans
    UNION ALL SELECT 'results.status_id in status', 0, count(*) FROM results WHERE status_id NOT IN (SELECT status_id FROM status)
    UNION ALL SELECT 'results.race_id in races', 0, count(*) FROM results WHERE race_id NOT IN (SELECT race_id FROM races)
    UNION ALL SELECT 'pit_stops.race_id in races', 0, count(*) FROM pit_stops WHERE race_id NOT IN (SELECT race_id FROM races)
    UNION ALL SELECT 'pit_stops.driver_id in drivers', 0, count(*) FROM pit_stops WHERE driver_id NOT IN (SELECT driver_id FROM drivers)
    -- 5. Not classified drivers (R, W, D...) have no finish_position
    UNION ALL SELECT 'finish_position NULL when position_text is not a number', 0,
        count(*) FROM results WHERE finish_position IS NOT NULL AND NOT regexp_full_match(position_text, '[0-9]+')
    -- 6. Classified drivers (numeric position_text) have a finish_position
    UNION ALL SELECT 'finish_position NOT NULL when position_text is a number', 0,
        count(*) FROM results WHERE finish_position IS NULL AND regexp_full_match(position_text, '[0-9]+')
    -- 7. Pit stop durations: none missing outside race 266 (3 stops there have none), none 0 or less
    UNION ALL SELECT 'duration_ms NULL only in race 266', 0,
        count(*) FROM pit_stops WHERE duration_ms IS NULL AND race_id <> 266
    UNION ALL SELECT 'duration_ms > 0', 0, count(*) FROM pit_stops WHERE duration_ms <= 0
)
SELECT check_name, expected, actual, expected = actual AS ok FROM checks;

-- Checks on the real silver data: every row must be ok = true
SELECT * FROM silver_checks();
SET VARIABLE failed_checks = (SELECT count(*) FILTER (WHERE NOT ok) FROM silver_checks());
SELECT getvariable('failed_checks') AS failed_checks;

-- The failed checks of each bad case are kept here and printed at the end
CREATE TEMP TABLE caught (bad_case INTEGER, change VARCHAR, check_name VARCHAR, expected BIGINT, actual BIGINT);

-- Bad case 1: one result row duplicated -> row count and unique result_id fail
CREATE OR REPLACE TEMP VIEW results AS FROM s_results UNION ALL (FROM s_results LIMIT 1);
INSERT INTO caught SELECT 1, 'duplicated result', check_name, expected, actual FROM silver_checks() WHERE NOT ok;

-- Bad case 2: one pit lane start lost -> pit_lane_start count fails
CREATE OR REPLACE TEMP VIEW results AS
SELECT * REPLACE (CASE WHEN result_id = (SELECT min(result_id) FROM s_results WHERE pit_lane_start) THEN false ELSE pit_lane_start END AS pit_lane_start)
FROM s_results;
INSERT INTO caught SELECT 2, 'pit lane start lost', check_name, expected, actual FROM silver_checks() WHERE NOT ok;

-- Bad case 3: unknown status_id -> orphan check fails
CREATE OR REPLACE TEMP VIEW results AS
SELECT * REPLACE (CASE WHEN result_id = (SELECT min(result_id) FROM s_results) THEN 99999 ELSE status_id END AS status_id)
FROM s_results;
INSERT INTO caught SELECT 3, 'unknown status_id', check_name, expected, actual FROM silver_checks() WHERE NOT ok;

-- Bad case 4: pit stop in a race that does not exist -> orphan check fails
CREATE OR REPLACE TEMP VIEW results AS FROM s_results;
CREATE OR REPLACE TEMP VIEW pit_stops AS
FROM s_pit_stops UNION ALL SELECT 99999, driver_id, stop, lap, duration_ms, is_outlier FROM (FROM s_pit_stops LIMIT 1);
INSERT INTO caught SELECT 4, 'pit stop with unknown race_id', check_name, expected, actual FROM silver_checks() WHERE NOT ok;

-- Bad case 5: a retired driver keeps a position -> finish_position check fails
CREATE OR REPLACE TEMP VIEW pit_stops AS FROM s_pit_stops;
CREATE OR REPLACE TEMP VIEW results AS
SELECT * REPLACE (CASE WHEN position_text = 'R' THEN coalesce(finish_position, position_order) ELSE finish_position END AS finish_position)
FROM s_results;
INSERT INTO caught SELECT 5, 'retired driver with a position', check_name, expected, actual FROM silver_checks() WHERE NOT ok;

-- Bad case 6: a classified driver loses his finish_position -> finish_position NOT NULL check fails
CREATE OR REPLACE TEMP VIEW results AS
SELECT * REPLACE (CASE WHEN result_id = (SELECT min(result_id) FROM s_results WHERE finish_position IS NOT NULL)
                       THEN NULL ELSE finish_position END AS finish_position)
FROM s_results;
INSERT INTO caught SELECT 6, 'classified driver without a position', check_name, expected, actual FROM silver_checks() WHERE NOT ok;

-- Bad case 7: a pit stop outside race 266 loses its duration -> duration NULL check fails
CREATE OR REPLACE TEMP VIEW results AS FROM s_results;
CREATE OR REPLACE TEMP VIEW pit_stops AS
SELECT * REPLACE (CASE WHEN (race_id, driver_id, stop) = (SELECT (race_id, driver_id, stop) FROM s_pit_stops WHERE race_id <> 266 LIMIT 1)
                       THEN NULL ELSE duration_ms END AS duration_ms)
FROM s_pit_stops;
INSERT INTO caught SELECT 7, 'pit stop without a duration', check_name, expected, actual FROM silver_checks() WHERE NOT ok;

-- Bad case 8: a pit stop of 0 ms -> duration > 0 check fails
CREATE OR REPLACE TEMP VIEW pit_stops AS
SELECT * REPLACE (CASE WHEN (race_id, driver_id, stop) = (SELECT (race_id, driver_id, stop) FROM s_pit_stops WHERE race_id <> 266 LIMIT 1)
                       THEN 0 ELSE duration_ms END AS duration_ms)
FROM s_pit_stops;
INSERT INTO caught SELECT 8, 'pit stop of 0 ms', check_name, expected, actual FROM silver_checks() WHERE NOT ok;

FROM caught ORDER BY bad_case, check_name;

-- The check each bad case must make fail, as written above each bad case
CREATE TEMP TABLE own_checks (bad_case INTEGER, check_name VARCHAR);
INSERT INTO own_checks VALUES
    (1, 'rows bronze = silver: results'),
    (1, 'unique results.result_id'),
    (2, 'pit_lane_start count = grid 0 in bronze'),
    (3, 'results.status_id in status'),
    (4, 'pit_stops.race_id in races'),
    (5, 'finish_position NULL when position_text is not a number'),
    (6, 'finish_position NOT NULL when position_text is a number'),
    (7, 'duration_ms NULL only in race 266'),
    (8, 'duration_ms > 0');

-- Last line, looked for by run_silver.sh. The text is built in two parts so it never appears
-- in the SQL itself, in case the duckdb CLI echoes the statements.
SELECT CASE WHEN getvariable('failed_checks') = 0
             AND NOT EXISTS (SELECT bad_case, check_name FROM own_checks
                             EXCEPT SELECT bad_case, check_name FROM caught)
            THEN 'all silver ' || 'checks passed' ELSE 'silver checks failed' END AS result;

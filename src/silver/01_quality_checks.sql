-- Data quality checks on the bronze F1 files.
-- For each issue: the number of affected rows and one real example.
-- The bucket comes from init.sql: getvariable('bucket') = s3://<namespace>.
-- Missing values are written \N in the source files.

CREATE OR REPLACE MACRO bronze(name) AS getvariable('bucket') || '/bronze/f1/' || name || '.csv';

CREATE TEMP TABLE b_results AS
    SELECT * FROM read_csv(bronze('results'), header = true, nullstr = '\N', all_varchar = true);
CREATE TEMP TABLE b_qualifying AS
    SELECT * FROM read_csv(bronze('qualifying'), header = true, nullstr = '\N', all_varchar = true);
CREATE TEMP TABLE b_pit_stops AS
    SELECT * FROM read_csv(bronze('pit_stops'), header = true, nullstr = '\N', all_varchar = true);
CREATE TEMP TABLE b_races AS
    SELECT * FROM read_csv(bronze('races'), header = true, nullstr = '\N', all_varchar = true);

-- Row counts of the bronze files
SELECT 'races' AS file, count(*) AS rows FROM b_races
UNION ALL SELECT 'results', count(*) FROM b_results
UNION ALL SELECT 'qualifying', count(*) FROM b_qualifying
UNION ALL SELECT 'pit_stops', count(*) FROM b_pit_stops;

-- 1. Same driver twice in the same race (shared cars or two entries, mostly before 1980, kept)
SELECT 'results: driver twice in a race' AS issue, sum(n) AS affected_rows
FROM (SELECT raceId, driverId, count(*) AS n FROM b_results GROUP BY ALL HAVING count(*) > 1);

SELECT r.raceId, ra.year, ra.name, r.driverId, r.constructorId, r.grid, r.positionText
FROM b_results r JOIN b_races ra USING (raceId)
WHERE (r.raceId, r.driverId) IN (SELECT (raceId, driverId) FROM b_results GROUP BY ALL HAVING count(*) > 1)
ORDER BY r.raceId, r.driverId
LIMIT 2;

-- 2. grid = 0 means a pit lane start, not pole position
SELECT 'results: grid = 0 (pit lane start)' AS issue, count(*) AS affected_rows
FROM b_results WHERE grid = '0';
SELECT raceId, driverId, grid, positionOrder FROM b_results WHERE grid = '0' LIMIT 1;

-- 3. Missing finishing position (retired, not qualified, withdrawn...)
SELECT 'results: position missing' AS issue, count(*) AS affected_rows
FROM b_results WHERE position IS NULL;
SELECT positionText, count(*) AS rows FROM b_results WHERE position IS NULL GROUP BY 1 ORDER BY 2 DESC;

-- 4. Pit stop duration in two formats: seconds ("23.4") or minutes ("1:02.3")
SELECT 'pit_stops: duration in mm:ss format' AS issue, count(*) AS affected_rows
FROM b_pit_stops WHERE duration LIKE '%:%';
SELECT raceId, driverId, stop, duration, milliseconds FROM b_pit_stops WHERE duration LIKE '%:%' LIMIT 1;

-- 5. Pit stops longer than 2 minutes (red flags), flagged as outliers
SELECT 'pit_stops: longer than 120 s' AS issue, count(*) AS affected_rows
FROM b_pit_stops WHERE TRY_CAST(milliseconds AS INTEGER) > 120000;
SELECT raceId, driverId, stop, lap, duration FROM b_pit_stops
WHERE TRY_CAST(milliseconds AS INTEGER) > 120000 ORDER BY TRY_CAST(milliseconds AS INTEGER) DESC LIMIT 1;

-- 6. Pit stops without a duration
SELECT 'pit_stops: duration missing' AS issue, count(*) AS affected_rows
FROM b_pit_stops WHERE milliseconds IS NULL;

-- 7. Qualifying entries without a Q1 time
SELECT 'qualifying: q1 missing' AS issue, count(*) AS affected_rows
FROM b_qualifying WHERE q1 IS NULL OR trim(q1) = '';
SELECT raceId, driverId, position, q1 FROM b_qualifying WHERE q1 IS NULL OR trim(q1) = '' LIMIT 1;

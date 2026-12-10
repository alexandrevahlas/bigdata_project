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

-- 5. Pit stops longer than 60 s (penalties, repairs, red flags), flagged as outliers
SELECT 'pit_stops: longer than 60 s' AS issue, count(*) AS affected_rows
FROM b_pit_stops WHERE TRY_CAST(milliseconds AS INTEGER) > 60000;
SELECT raceId, driverId, stop, lap, duration FROM b_pit_stops
WHERE TRY_CAST(milliseconds AS INTEGER) > 60000 ORDER BY TRY_CAST(milliseconds AS INTEGER) DESC LIMIT 1;

-- 6. Pit stops without a duration
SELECT 'pit_stops: duration missing' AS issue, count(*) AS affected_rows
FROM b_pit_stops WHERE milliseconds IS NULL;

-- 7. Qualifying entries without a Q1 time
SELECT 'qualifying: q1 missing' AS issue, count(*) AS affected_rows
FROM b_qualifying WHERE q1 IS NULL OR trim(q1) = '';
SELECT raceId, driverId, position, q1 FROM b_qualifying WHERE q1 IS NULL OR trim(q1) = '' LIMIT 1;

-- 8. Since 2025 the source fills position for retired (R), withdrawn (W) and disqualified (D) drivers
SELECT 'results: letter position_text with a position' AS issue, count(*) AS affected_rows
FROM b_results WHERE position IS NOT NULL AND NOT regexp_full_match(positionText, '[0-9]+');
SELECT ra.year, r.positionText, count(*) AS rows
FROM b_results r JOIN b_races ra USING (raceId)
WHERE r.position IS NOT NULL AND NOT regexp_full_match(r.positionText, '[0-9]+')
GROUP BY ALL ORDER BY ALL;
SELECT r.raceId, ra.year, ra.name, r.driverId, r.position, r.positionText
FROM b_results r JOIN b_races ra USING (raceId)
WHERE r.position IS NOT NULL AND NOT regexp_full_match(r.positionText, '[0-9]+')
LIMIT 1;

-- 9. Races without any grid data (2025 Qatar Grand Prix)
SELECT ra.raceId, ra.year, ra.name, count(*) AS drivers, count(r.grid) AS drivers_with_grid
FROM b_results r JOIN b_races ra USING (raceId)
GROUP BY ALL HAVING count(r.grid) = 0;

-- 10. Q2 and Q3 are empty by design: only the drivers who go through get a time.
-- Only a missing Q1 (check 7) is a real gap.
SELECT 'qualifying: q2 empty (by design)' AS issue, count(*) AS affected_rows FROM b_qualifying WHERE q2 IS NULL OR trim(q2) = ''
UNION ALL
SELECT 'qualifying: q3 empty (by design)', count(*) FROM b_qualifying WHERE q3 IS NULL OR trim(q3) = '';

-- 11. Pit stop coverage: pit stops are only recorded from 1994
SELECT min(ra.year) AS first_year_with_pit_stops, count(DISTINCT p.raceId) AS races_with_pit_stops
FROM b_pit_stops p JOIN b_races ra USING (raceId);
SELECT 'races: no pit stop data before 1994' AS issue, count(*) AS affected_rows
FROM b_races WHERE CAST(year AS INTEGER) < 1994;
SELECT 'races: no pit stop data since 1994' AS issue, count(*) AS affected_rows
FROM b_races WHERE CAST(year AS INTEGER) >= 1994 AND raceId NOT IN (SELECT raceId FROM b_pit_stops);

-- 12. Classified rows without a position: positionText is a number but position is \N (2005 Australian GP)
SELECT 'results: numeric positionText without a position' AS issue, count(*) AS affected_rows
FROM b_results WHERE position IS NULL AND regexp_full_match(positionText, '[0-9]+');
SELECT r.raceId, ra.year, ra.name, r.resultId, r.driverId, r.grid, r.position, r.positionText, r.positionOrder
FROM b_results r JOIN b_races ra USING (raceId)
WHERE r.position IS NULL AND regexp_full_match(r.positionText, '[0-9]+')
LIMIT 1;

-- 13. position and positionOrder differ when both are filled
SELECT 'results: position <> positionOrder' AS issue, count(*) AS affected_rows
FROM b_results WHERE position IS NOT NULL AND position <> positionOrder;
SELECT r.raceId, ra.year, ra.name, r.driverId, r.position, r.positionText, r.positionOrder
FROM b_results r JOIN b_races ra USING (raceId)
WHERE r.position IS NOT NULL AND r.position <> r.positionOrder
LIMIT 1;

-- 14. Data lines with at least one \N, per file (read again without nullstr, so \N stays as text)
SELECT 'races' AS file, count(*) AS lines_with_null_marker
FROM read_csv(bronze('races'), header = true, all_varchar = true) WHERE list_contains([*COLUMNS(*)], '\N')
UNION ALL SELECT 'results', count(*)
FROM read_csv(bronze('results'), header = true, all_varchar = true) WHERE list_contains([*COLUMNS(*)], '\N')
UNION ALL SELECT 'qualifying', count(*)
FROM read_csv(bronze('qualifying'), header = true, all_varchar = true) WHERE list_contains([*COLUMNS(*)], '\N')
UNION ALL SELECT 'pit_stops', count(*)
FROM read_csv(bronze('pit_stops'), header = true, all_varchar = true) WHERE list_contains([*COLUMNS(*)], '\N')
UNION ALL SELECT 'drivers', count(*)
FROM read_csv(bronze('drivers'), header = true, all_varchar = true) WHERE list_contains([*COLUMNS(*)], '\N')
UNION ALL SELECT 'constructors', count(*)
FROM read_csv(bronze('constructors'), header = true, all_varchar = true) WHERE list_contains([*COLUMNS(*)], '\N')
UNION ALL SELECT 'status', count(*)
FROM read_csv(bronze('status'), header = true, all_varchar = true) WHERE list_contains([*COLUMNS(*)], '\N');

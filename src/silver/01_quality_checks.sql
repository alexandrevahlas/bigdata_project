-- Data quality checks on the bronze F1 files.
-- For each issue: one real example and the number of affected rows.
-- The bucket comes from init.sql: getvariable('bucket') = s3://<namespace>.
-- Missing values are written \N in the source files.

-- 1. Duplicates
-- results: same driver twice in the same race
-- TODO count and example

-- 2. Missing values
-- results.position NULL (driver did not finish)
-- qualifying.q1 empty
-- TODO count and example

-- 3. Inconsistent formats
-- pit_stops.duration: seconds ("23.4") or minutes ("1:02.3") for long stops
-- TODO count and example

-- 4. Special values / outliers
-- results.grid = 0 means a pit lane start, not pole position
-- TODO count and example

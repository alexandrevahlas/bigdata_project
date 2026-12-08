-- 2023 race by race, to compare by hand with the starting grid and the result of each Wikipedia race page.
-- started_first is the driver on grid 1, not the qualifying pole credit (grid penalties can move it).
-- Expected on the pinned data: 22 races, 14 won from grid 1.

CREATE OR REPLACE MACRO silver(name) AS getvariable('bucket') || '/silver/f1/' || name || '.parquet';

CREATE TEMP TABLE races_2023 AS
SELECT ra.round, ra.race_name,
       string_agg(CASE WHEN r.grid = 1 THEN d.forename || ' ' || d.surname END, ', ') AS started_first,
       string_agg(CASE WHEN r.finish_position = 1 THEN d.forename || ' ' || d.surname END, ', ') AS winner,
       bool_or(r.grid = 1 AND r.finish_position = 1) AS won_from_grid_1
FROM read_parquet(silver('races')) ra
JOIN read_parquet(silver('results')) r ON r.race_id = ra.race_id
JOIN read_parquet(silver('drivers')) d ON d.driver_id = r.driver_id
WHERE ra.year = 2023
GROUP BY ra.round, ra.race_name;

SELECT round, race_name, started_first, winner, coalesce(won_from_grid_1, false) AS won_from_grid_1
FROM races_2023 ORDER BY round;

SELECT count(*) AS races, count(*) FILTER (WHERE won_from_grid_1) AS won_from_grid_1 FROM races_2023;

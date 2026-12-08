-- Independent check of the gold tables: recompute them from silver with DuckDB,
-- then compare with the Parquet files written by gold.py. Expected: 0 differing rows per table.
-- The bucket comes from init.sql: getvariable('bucket') = s3://<namespace>.

CREATE OR REPLACE MACRO silver(name) AS getvariable('bucket') || '/silver/f1/' || name || '.parquet';
CREATE OR REPLACE MACRO gold(name) AS getvariable('bucket') || '/gold/f1/' || name || '/*.parquet';

-- Doubles from two engines can differ in the last digits, so they are compared with a tolerance.
CREATE OR REPLACE MACRO differ(a, b) AS
    CASE WHEN a IS NULL AND b IS NULL THEN false
         WHEN a IS NULL OR b IS NULL THEN true
         ELSE abs(a - b) > 1e-9 END;

CREATE TEMP TABLE res AS
SELECT r.race_id, r.driver_id, r.grid, r.finish_position, CAST(ra.year AS INTEGER) AS season
FROM read_parquet(silver('results')) r
JOIN read_parquet(silver('races')) ra ON ra.race_id = r.race_id;

CREATE TEMP TABLE pits AS SELECT * FROM read_parquet(silver('pit_stops'));

-- season_grid: race level flags first, then row level averages
CREATE TEMP TABLE d_season_grid AS
WITH race_flags AS (
    SELECT race_id, any_value(season) AS season,
           coalesce(bool_or(grid = 1), false) AS has_pole,
           coalesce(bool_or(grid = 1 AND finish_position = 1), false) AS pole_won
    FROM res GROUP BY race_id
),
per_season AS (
    SELECT season, count(*) AS races,
           count(*) FILTER (WHERE has_pole) AS races_with_pole,
           count(*) FILTER (WHERE pole_won) AS pole_wins
    FROM race_flags GROUP BY season
),
row_stats AS (
    SELECT season,
           avg(grid - finish_position) FILTER (WHERE grid IS NOT NULL AND finish_position IS NOT NULL)
               AS avg_positions_gained,
           count(*) FILTER (WHERE grid IS NOT NULL AND finish_position IS NULL)
               / count(*) FILTER (WHERE grid IS NOT NULL) AS dnf_rate
    FROM res GROUP BY season
)
SELECT season, season - season % 10 AS decade, races, races_with_pole, pole_wins,
       pole_wins / races_with_pole AS pole_win_rate, avg_positions_gained, dnf_rate
FROM per_season JOIN row_stats USING (season);

-- win_rate_by_grid
CREATE TEMP TABLE d_win_rate_by_grid AS
SELECT season - season % 10 AS decade,
       CASE WHEN grid >= 11 THEN 11 ELSE grid END AS grid_slot,
       count(*) AS starts,
       sum(CASE WHEN finish_position = 1 THEN 1 ELSE 0 END) AS wins,
       sum(CASE WHEN finish_position = 1 THEN 1 ELSE 0 END) / count(*) AS win_rate
FROM res
WHERE grid IS NOT NULL
GROUP BY 1, 2;

-- pit stop rows 2011+. A race where at least half of the drivers have an outlier stop is left out whole.
CREATE TEMP TABLE d_pit_rows AS
WITH drivers AS (
    SELECT race_id, driver_id, grid - finish_position AS gained
    FROM res
    WHERE season >= 2011 AND grid IS NOT NULL AND finish_position IS NOT NULL
      AND race_id IN (SELECT race_id FROM pits)
),
per_driver AS (
    SELECT race_id, driver_id, count(*) AS n_stops, sum(duration_ms) / 1000 AS pit_time_s,
           bool_or(is_outlier) AS outlier
    FROM pits GROUP BY race_id, driver_id
)
SELECT d.race_id, d.driver_id, d.gained, coalesce(p.n_stops, 0) AS n_stops, p.pit_time_s,
       coalesce(p.outlier, false) AS outlier,
       2 * sum(CASE WHEN p.outlier THEN 1 ELSE 0 END) OVER (PARTITION BY d.race_id)
           >= count(*) OVER (PARTITION BY d.race_id) AS long_stop_race
FROM drivers d LEFT JOIN per_driver p ON p.race_id = d.race_id AND p.driver_id = d.driver_id;

SELECT 'duplicate (race_id, driver_id) since 2011' AS check_name, count(*) AS n
FROM (SELECT race_id, driver_id FROM d_pit_rows GROUP BY ALL HAVING count(*) > 1)
UNION ALL SELECT 'pit stop rows 2011+', count(*) FROM d_pit_rows
UNION ALL SELECT 'races with many long stops left out', count(DISTINCT race_id) FROM d_pit_rows WHERE long_stop_race
UNION ALL SELECT 'rows in races with many long stops left out', count(*) FROM d_pit_rows WHERE long_stop_race
UNION ALL SELECT 'rows with no pit stop left out', count(*) FROM d_pit_rows WHERE NOT long_stop_race AND n_stops = 0
UNION ALL SELECT 'rows with an outlier stop left out', count(*) FROM d_pit_rows
    WHERE NOT long_stop_race AND n_stops > 0 AND outlier
UNION ALL SELECT 'rows kept', count(*) FROM d_pit_rows WHERE NOT long_stop_race AND n_stops > 0 AND NOT outlier;

CREATE TEMP TABLE d_kept AS
SELECT * FROM d_pit_rows WHERE NOT long_stop_race AND n_stops > 0 AND NOT outlier;

CREATE TEMP TABLE d_pit_stops_effect AS
SELECT least(n_stops, 4) AS n_stops, count(*) AS drivers,
       avg(gained) AS avg_positions_gained, avg(pit_time_s) AS avg_pit_time_s
FROM d_kept GROUP BY 1;

-- Compare with the gold files of gold.py
CREATE TEMP TABLE s_season_grid AS SELECT * FROM read_parquet(gold('season_grid'));
CREATE TEMP TABLE s_win_rate_by_grid AS SELECT * FROM read_parquet(gold('win_rate_by_grid'));
CREATE TEMP TABLE s_pit_stops_effect AS SELECT * FROM read_parquet(gold('pit_stops_effect'));
CREATE TEMP TABLE s_pit_stops_corr AS SELECT * FROM read_parquet(gold('pit_stops_corr'));

SELECT 'season_grid' AS gold_table,
       (SELECT count(*) FROM d_season_grid) AS duckdb_rows,
       (SELECT count(*) FROM s_season_grid) AS spark_rows,
       count(*) FILTER (WHERE d.season IS NULL OR s.year IS NULL
           OR d.decade IS DISTINCT FROM s.decade OR d.races IS DISTINCT FROM s.races
           OR d.races_with_pole IS DISTINCT FROM s.races_with_pole OR d.pole_wins IS DISTINCT FROM s.pole_wins
           OR differ(d.pole_win_rate, s.pole_win_rate)
           OR differ(d.avg_positions_gained, s.avg_positions_gained)
           OR differ(d.dnf_rate, s.dnf_rate)) AS differing_rows
FROM d_season_grid d FULL OUTER JOIN s_season_grid s ON d.season = s.year
UNION ALL
SELECT 'win_rate_by_grid',
       (SELECT count(*) FROM d_win_rate_by_grid), (SELECT count(*) FROM s_win_rate_by_grid),
       count(*) FILTER (WHERE d.decade IS NULL OR s.decade IS NULL
           OR d.starts IS DISTINCT FROM s.starts OR d.wins IS DISTINCT FROM s.wins
           OR differ(d.win_rate, s.win_rate))
FROM d_win_rate_by_grid d FULL OUTER JOIN s_win_rate_by_grid s
    ON d.decade = s.decade AND d.grid_slot = s.grid_slot
UNION ALL
SELECT 'pit_stops_effect',
       (SELECT count(*) FROM d_pit_stops_effect), (SELECT count(*) FROM s_pit_stops_effect),
       count(*) FILTER (WHERE d.n_stops IS NULL OR s.n_stops IS NULL
           OR d.drivers IS DISTINCT FROM s.drivers
           OR differ(d.avg_positions_gained, s.avg_positions_gained)
           OR differ(d.avg_pit_time_s, s.avg_pit_time_s))
FROM d_pit_stops_effect d FULL OUTER JOIN s_pit_stops_effect s ON d.n_stops = s.n_stops
UNION ALL
SELECT 'pit_stops_corr', 1, (SELECT count(*) FROM s_pit_stops_corr),
       count(*) FILTER (WHERE s.drivers IS DISTINCT FROM d.drivers OR differ(s.corr_pit_time_gained, d.corr))
FROM (SELECT count(*) AS drivers, corr(pit_time_s, gained) AS corr FROM d_kept) d
FULL OUTER JOIN s_pit_stops_corr s ON true;

-- The check must also catch a bad case: same comparison with one value changed by hand. Expected: 1.
WITH changed AS (
    SELECT * REPLACE (CASE WHEN season = 2023 THEN pole_wins + 1 ELSE pole_wins END AS pole_wins)
    FROM d_season_grid
)
SELECT 'season_grid with pole_wins 2023 changed' AS gold_table,
       count(*) FILTER (WHERE d.season IS NULL OR s.year IS NULL
           OR d.decade IS DISTINCT FROM s.decade OR d.races IS DISTINCT FROM s.races
           OR d.races_with_pole IS DISTINCT FROM s.races_with_pole OR d.pole_wins IS DISTINCT FROM s.pole_wins
           OR differ(d.pole_win_rate, s.pole_win_rate)
           OR differ(d.avg_positions_gained, s.avg_positions_gained)
           OR differ(d.dnf_rate, s.dnf_rate)) AS differing_rows
FROM changed d FULL OUTER JOIN s_season_grid s ON d.season = s.year;

-- The numbers for the report, from DuckDB
SELECT season AS "year", races, races_with_pole, pole_wins, round(pole_win_rate, 4) AS pole_win_rate
FROM d_season_grid WHERE season = 2023;

SELECT count(*) AS drivers, round(corr(pit_time_s, gained), 4) AS corr_pit_time_gained FROM d_kept;

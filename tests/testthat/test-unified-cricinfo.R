test_that("ingest_unified_cricinfo() imports unified Cricinfo tables and safely cuts over cricsheet views", {
  src_db <- tempfile(fileext = ".duckdb")
  dst_db <- tempfile(fileext = ".duckdb")
  on.exit(unlink(c(src_db, dst_db, paste0(src_db, ".wal"), paste0(dst_db, ".wal")), force = TRUE), add = TRUE)

  # Build a minimal unified_cricinfo.duckdb source matching build_unified_cricinfo.py schema
  scon <- DBI::dbConnect(duckdb::duckdb(), dbdir = src_db)
  DBI::dbExecute(scon, "CREATE SCHEMA cricinfo_unified")
  DBI::dbExecute(scon, "
    CREATE TABLE cricinfo_unified.matches AS
    SELECT '1223869' AS match_id, '2020' AS season, 'Test' AS match_type, 'Test # 2396' AS match_type_number,
           DATE '2020-12-17' AS match_date, 'Adelaide Oval' AS venue, 'Adelaide' AS city, 'Australia' AS country,
           'male' AS gender, 'international' AS team_type, 'Australia' AS team1, 'India' AS team2,
           6 AS balls_per_over, CAST(NULL AS INTEGER) AS overs_per_innings,
           'India' AS toss_winner, 'bat' AS toss_decision, 'Result' AS outcome_type, 'Australia' AS outcome_winner,
           'Bruce Oxenford' AS umpire1, 'Paul Reiffel' AS umpire2, 'Rod Tucker' AS tv_umpire, 'David Boon' AS referee,
           '7252' AS player_of_match_id, 'ICC World Test Championship' AS event_name, '1223867' AS series_id,
           TRUE AS has_hawkeye, 2 AS n_balls
  ")
  DBI::dbExecute(scon, "
    CREATE TABLE cricinfo_unified.deliveries AS
    SELECT '1223869_India_1_000_01' AS delivery_id, '1223869' AS match_id, '2020' AS season, 'Test' AS match_type,
           DATE '2020-12-17' AS match_date, 'Adelaide Oval' AS venue, 'Adelaide' AS city, 'male' AS gender,
           'India' AS batting_team, 'Australia' AS bowling_team, 1 AS innings, 0 AS over, 1 AS ball, 0.1 AS over_ball,
           '1070168' AS batter_id, '311592' AS bowler_id, '398438' AS non_striker_id,
           0 AS runs_batter, 0 AS runs_extras, 0 AS runs_total,
           FALSE AS is_boundary, FALSE AS is_four, FALSE AS is_six,
           0 AS wides, 0 AS noballs, 0 AS byes, 0 AS legbyes, 0 AS penalty,
           FALSE AS is_wicket, CAST(NULL AS VARCHAR) AS wicket_kind, CAST(NULL AS VARCHAR) AS player_out_id,
           CAST(NULL AS VARCHAR) AS fielder1_id, CAST(NULL AS VARCHAR) AS fielder2_id,
           FALSE AS fielder1_is_sub, FALSE AS fielder2_is_sub,
           0 AS total_runs, 0 AS wickets_fallen, FALSE AS is_free_hit,
           120.5 AS wagon_x, 180.2 AS wagon_y, 3 AS wagon_zone, 'OUTSIDE_OFFSTUMP' AS pitch_line,
           'GOOD_LENGTH' AS pitch_length, 'DEFENDED' AS shot_type, 1 AS shot_control,
           280.0 AS predicted_score, 0.52 AS win_probability
    UNION ALL
    SELECT '1223869_India_1_000_02', '1223869', '2020', 'Test',
           DATE '2020-12-17', 'Adelaide Oval', 'Adelaide', 'male',
           'India', 'Australia', 1, 0, 2, 0.2,
           '1070168', '311592', '398438',
           0, 0, 0, FALSE, FALSE, FALSE,
           0, 0, 0, 0, 0,
           TRUE, 'bowled', '1070168',
           CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR), FALSE, FALSE,
           0, 1, FALSE,
           CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE), CAST(NULL AS INTEGER), CAST(NULL AS VARCHAR),
           CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR), CAST(NULL AS INTEGER),
           CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE)
  ")
  DBI::dbExecute(scon, "
    CREATE TABLE cricinfo_unified.players AS
    SELECT '311592' AS player_id, 'Mitchell Starc' AS player_name, 'Mitchell Aaron Starc' AS full_name,
           'Australia' AS country, 'Left hand bat' AS batting_style, 'Left arm fast' AS bowling_style
    UNION ALL
    SELECT '1070168', 'Prithvi Shaw', 'Prithvi Pankaj Shaw', 'India', 'Right hand bat', 'Right arm offbreak'
  ")
  DBI::dbExecute(scon, "
    CREATE TABLE cricinfo_unified.squads AS
    SELECT '1223869' AS match_id, '2' AS team_id, 'Australia' AS team_name, '311592' AS player_id,
           'Mitchell Starc' AS player_name, 'Starc' AS short_name, FALSE AS is_captain, FALSE AS is_keeper,
           TRUE AS is_starter, 9 AS batting_order_hint
  ")
  DBI::dbDisconnect(scon, shutdown = TRUE)

  # Pre-seed a legacy cricsheet.matches table in dst_db to prove backup into cricsheet_archive works
  dcon <- DBI::dbConnect(duckdb::duckdb(), dbdir = dst_db)
  DBI::dbExecute(dcon, "CREATE SCHEMA cricsheet")
  DBI::dbExecute(dcon, "CREATE TABLE cricsheet.matches AS SELECT 'legacy_1' AS match_id")
  DBI::dbDisconnect(dcon, shutdown = TRUE)

  res <- suppressMessages(ingest_unified_cricinfo(
    unified_db_path = src_db,
    path = dst_db,
    replace_cricsheet_views = TRUE,
    verbose = TRUE
  ))
  expect_equal(res$matches, 1L)
  expect_equal(res$deliveries, 2L)
  expect_equal(res$players, 2L)
  expect_equal(res$squads, 1L)
  expect_equal(res$hawkeye_deliveries, 1L)

  # Verify cricsheet_archive preserved the legacy table and cricsheet.* views serve unified Cricinfo + Hawkeye!
  vcon <- DBI::dbConnect(duckdb::duckdb(), dbdir = dst_db, read_only = TRUE)
  on.exit(DBI::dbDisconnect(vcon, shutdown = TRUE), add = TRUE)
  expect_equal(DBI::dbGetQuery(vcon, "SELECT match_id FROM cricsheet_archive.matches")$match_id, "legacy_1")
  m_out <- DBI::dbGetQuery(vcon, "SELECT match_id, venue, has_hawkeye FROM cricsheet.matches")
  expect_equal(m_out$match_id, "1223869")
  expect_true(m_out$has_hawkeye)
  d_out <- DBI::dbGetQuery(vcon, "SELECT delivery_id, batter_id, bowler_id, wagon_x, is_wicket FROM cricsheet.deliveries ORDER BY ball")
  expect_equal(nrow(d_out), 2L)
  expect_equal(d_out$wagon_x[1], 120.5)
  expect_true(is.na(d_out$wagon_x[2]))
  expect_true(d_out$is_wicket[2])
  pr_out <- DBI::dbGetQuery(vcon, "SELECT identifier, key_cricinfo, name FROM cricsheet.people_register WHERE identifier = '311592'")
  expect_equal(pr_out$key_cricinfo, "311592")
  expect_equal(pr_out$name, "Mitchell Starc")
  mi_out <- DBI::dbGetQuery(vcon, "SELECT match_id, innings, batting_team, total_runs, total_wickets, total_overs, is_super_over FROM cricsheet.match_innings")
  expect_equal(nrow(mi_out), 1L)
  expect_equal(mi_out$total_wickets, 1L)
  expect_equal(as.numeric(mi_out$total_overs), 0.2)
  expect_false(mi_out$is_super_over)
})

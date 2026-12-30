# Tests for ESPN numeric <-> Cricsheet hex8 player ID crosswalk & team1/team2 orientation guard

test_that("detect_player_id_scheme classifies cricsheet hex8, espn numeric, synthetic, and empty vectors", {
  expect_equal(detect_player_id_scheme(character(0)), "empty")
  expect_equal(detect_player_id_scheme(c(NA_character_, "")), "empty")
  expect_equal(detect_player_id_scheme(c("ba607b88", "3eac9d95", "0184dc35", "12345678")), "cricsheet")
  expect_equal(detect_player_id_scheme(c("253802", "303669", "272450", "1263691")), "espn")
  expect_equal(detect_player_id_scheme(c("p1", "p2", "aus1", "ind2")), "other")
})

test_that("normalize_player_id_crosswalk bridges bidirectionally and handles name fallback", {
  reg <- data.frame(
    identifier = c("ba607b88", "3eac9d95", "a1b2c3d4"),
    name = c("V Kohli", "J Root", "Unique Star"),
    unique_name = c("Virat Kohli", "Joe Root", "Unique Star"),
    key_cricinfo = c("253802", NA_character_, "990011"),
    key_cricinfo_2 = c(NA_character_, "303669", NA_character_),
    stringsAsFactors = FALSE
  )

  # ESPN numeric -> Cricsheet hex8
  to_cs <- normalize_player_id_crosswalk(
    c("253802", "303669", "777777", "ba607b88"),
    target = "cricsheet",
    crosswalk = reg,
    player_names = c("Virat Kohli", "Joe Root", "Unique Star", "Virat Kohli")
  )
  expect_equal(as.character(to_cs), c("ba607b88", "3eac9d95", "a1b2c3d4", "ba607b88"))
  expect_equal(attr(to_cs, "n_mapped"), 3L)

  # Cricsheet hex8 -> ESPN numeric
  to_espn <- normalize_player_id_crosswalk(
    c("ba607b88", "3eac9d95", "deadbeef"),
    target = "espn",
    crosswalk = reg,
    keep_unmatched = TRUE
  )
  expect_equal(as.character(to_espn), c("253802", "303669", "deadbeef"))
  expect_equal(attr(to_espn, "n_mapped"), 2L)

  # keep_unmatched = FALSE returns NA for unknown IDs
  to_espn_strict <- normalize_player_id_crosswalk(
    c("ba607b88", "deadbeef"),
    target = "espn",
    crosswalk = reg,
    keep_unmatched = FALSE
  )
  expect_equal(as.character(to_espn_strict), c("253802", NA_character_))
})

test_that("load_espn_cricsheet_crosswalk ignores post-cutover identity cricsheet.people_register view and falls back to archive or CSV", {
  skip_if_not_installed("duckdb")
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  DBI::dbExecute(con, "CREATE SCHEMA cricsheet")
  # Post-cutover view where identifier == key_cricinfo (degenerate identity mapping!)
  DBI::dbExecute(con, "
    CREATE TABLE cricsheet.people_register AS
    SELECT '253802' AS identifier, '253802' AS key_cricinfo, 'Virat Kohli' AS name
  ")

  tmp_csv <- tempfile(fileext = ".csv")
  on.exit(unlink(tmp_csv), add = TRUE)
  writeLines(c(
    "identifier,name,unique_name,key_cricinfo,key_cricinfo_2",
    "ba607b88,V Kohli,Virat Kohli,253802,",
    "3eac9d95,JE Root,Joe Root,,303669"
  ), tmp_csv)

  xw_csv <- load_espn_cricsheet_crosswalk(conn = con, people_csv = tmp_csv)
  expect_equal(nrow(xw_csv), 2L)
  expect_equal(xw_csv$cricsheet_id[xw_csv$espn_id == "253802"], "ba607b88")
  expect_equal(xw_csv$cricsheet_id[xw_csv$espn_id == "303669"], "3eac9d95")

  # Archive table in DuckDB is preferred over degenerate cricsheet.people_register
  DBI::dbExecute(con, "CREATE SCHEMA cricsheet_archive")
  DBI::dbExecute(con, "
    CREATE TABLE cricsheet_archive.people_register AS
    SELECT 'ba607b88' AS identifier, '253802' AS key_cricinfo, 'V Kohli' AS name
  ")
  xw_arch <- load_espn_cricsheet_crosswalk(conn = con)
  expect_true("ba607b88" %in% xw_arch$cricsheet_id)
  expect_equal(xw_arch$espn_id[xw_arch$cricsheet_id == "ba607b88"], "253802")
})

test_that("align_player_id_schemes bridges opposite schemes, leaves same/synthetic untouched, and warns on 0% overlap", {
  reg <- data.frame(
    identifier = c("ba607b88", "3eac9d95"),
    key_cricinfo = c("253802", "303669"),
    stringsAsFactors = FALSE
  )

  # Opposite schemes: ESPN -> Cricsheet
  aligned <- align_player_id_schemes(
    source_ids = c("253802", "303669"),
    ref_ids = c("ba607b88", "3eac9d95", "abcdef12"),
    crosswalk = reg
  )
  expect_true(isTRUE(attr(aligned, "bridged")))
  expect_equal(attr(aligned, "overlap_before"), 0L)
  expect_equal(attr(aligned, "overlap_after"), 2L)
  expect_equal(as.character(aligned), c("ba607b88", "3eac9d95"))

  # Synthetic IDs: untouched
  syn <- align_player_id_schemes(c("p1", "p2"), c("p1", "p3"), crosswalk = reg)
  expect_false(isTRUE(attr(syn, "bridged")))
  expect_equal(as.character(syn), c("p1", "p2"))

  # 0% overlap after bridging emits a warning (no silent 0% join failure!)
  expect_warning(
    align_player_id_schemes(
      source_ids = c("999991", "999992"),
      ref_ids = c("ba607b88", "3eac9d95"),
      crosswalk = reg,
      context = "unit_test_zero_overlap"
    ),
    "0% overlap"
  )
})

test_that("update_predictions_post_toss bridges ESPN numeric XIs onto hex8 player_ratings and player_dob", {
  espn_t1 <- as.character(100001:100011)
  espn_t2_exp <- as.character(200001:200011)
  espn_t2_conf <- c(as.character(200001:200010), "200012") # 200011 upgraded to 200012
  hex_t1 <- sprintf("aa%06x", 1:11)
  hex_t2 <- sprintf("bb%06x", 1:12)

  reg <- data.frame(
    identifier = c(hex_t1, hex_t2),
    key_cricinfo = c(espn_t1, as.character(200001:200012)),
    stringsAsFactors = FALSE
  )

  # Ratings and DOBs keyed by hex8 Cricsheet IDs
  ratings <- data.frame(
    player_id = c(hex_t1, hex_t2),
    bat_raa = c(rep(0.0, 11L), rep(0.0, 10L), -0.5, 0.9),
    bowl_raa = rep(0.0, 23L),
    stringsAsFactors = FALSE
  )
  player_dob <- data.frame(
    player_id = c(hex_t1, hex_t2),
    dob = as.Date(c(rep("1991-01-01", 11L), rep("2001-01-01", 12L))),
    stringsAsFactors = FALSE
  )

  live_rec <- list(
    source = "espn_api",
    match_id = "m_cross",
    team1_name = "Team A",
    team2_name = "Team B",
    venue_name = "MCG",
    toss_winner = NA_character_,
    toss_decision = NA_character_,
    xi_team1 = espn_t1,
    xi_team2 = espn_t2_conf,
    xi_team1_dob = rep(NA_character_, 11L),
    xi_team2_dob = rep(NA_character_, 11L),
    xi_confirmed = TRUE
  )
  pre_preds <- data.frame(
    match_id = "m_cross",
    team1 = "Team A",
    team2 = "Team B",
    prob_team1 = 0.50,
    format = "t20",
    match_date = as.Date("2026-12-10"),
    team1_rest_days = 4,
    team2_rest_days = 4,
    stringsAsFactors = FALSE
  )
  expected_xis <- list(`Team A` = espn_t1, `Team B` = espn_t2_exp)

  res <- update_predictions_post_toss(
    pre_preds = pre_preds,
    live_info = list(live_rec),
    player_ratings = ratings,
    expected_xis = expected_xis,
    player_dob = player_dob,
    people_register = reg
  )

  # Team B got a huge XI upgrade (hex bb00000c replacing bb00000b) -> negative xi_logit_shift for Team A!
  expect_lt(res$xi_logit_shift[1], -0.05)
  # Team A is 10 years older than Team B (bridged via hex8 player_dob!) -> negative context_logit_shift (~-0.042)
  expect_lt(res$context_logit_shift[1], -0.03)
  expect_lt(res$prob_team1_post_toss[1], 0.485)
})

test_that("load_pre_match_inputs, batch_resolve_player_skills, and calculate_roster_elo bridge ESPN <-> hex8", {
  skip_if_not_installed("duckdb")
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  DBI::dbExecute(con, "CREATE SCHEMA cricsheet")
  DBI::dbExecute(con, "CREATE SCHEMA cricsheet_archive")
  DBI::dbExecute(con, "
    CREATE TABLE cricsheet_archive.people_register AS
    SELECT 'ba607b88' AS identifier, '253802' AS key_cricinfo, 'V Kohli' AS name
    UNION ALL
    SELECT '3eac9d95' AS identifier, '303669' AS key_cricinfo, 'JE Root' AS name
  ")
  DBI::dbExecute(con, "
    CREATE TABLE cricsheet.matches AS
    SELECT 'm1' AS match_id, DATE '2026-01-01' AS match_date, 'T20' AS match_type,
           'male' AS gender, 'international' AS team_type, 'Series' AS event_name,
           'MCG' AS venue, 'India' AS team1, 'England' AS team2, 'India' AS outcome_winner,
           NULL::VARCHAR AS toss_winner, NULL::VARCHAR AS toss_decision,
           NULL::INTEGER AS event_match_number, NULL::VARCHAR AS event_group
  ")
  DBI::dbExecute(con, "
    CREATE TABLE cricsheet.match_innings AS
    SELECT 'm1' AS match_id, 1 AS innings, 180 AS total_runs, 'India' AS batting_team
  ")
  # Deliveries use numeric ESPN IDs
  DBI::dbExecute(con, "
    CREATE TABLE cricsheet.deliveries AS
    SELECT 'm1' AS match_id, DATE '2026-01-01' AS match_date, 'T20' AS match_type,
           'male' AS gender, 'India' AS batting_team, 'England' AS bowling_team,
           '253802' AS batter_id, '303669' AS bowler_id
  ")
  DBI::dbExecute(con, "
    CREATE TABLE team_elo AS
    SELECT 'india_male_t20_international' AS team_id, 'm1' AS match_id, DATE '2026-01-01' AS match_date, 1650.0 AS elo_result
    UNION ALL
    SELECT 'england_male_t20_international' AS team_id, 'm1' AS match_id, DATE '2026-01-01' AS match_date, 1580.0 AS elo_result
  ")
  # Skill table uses hex8 Cricsheet IDs!
  DBI::dbExecute(con, "
    CREATE TABLE t20_player_skill AS
    SELECT 'd1' AS delivery_id, DATE '2026-01-01' AS match_date,
           'ba607b88' AS batter_id, 0.25 AS batter_scoring_index, 0.96 AS batter_survival_rate, 500 AS batter_balls_faced,
           '3eac9d95' AS bowler_id, -0.15 AS bowler_economy_index, 0.06 AS bowler_strike_rate, 400 AS bowler_balls_bowled
  ")

  inp <- suppressMessages(load_pre_match_inputs(con, "t20"))
  expect_true("253802" %in% inp$batter_skills$player_id)
  expect_true("303669" %in% inp$bowler_skills$player_id)
  expect_equal(inp$batter_skills$scoring_index[inp$batter_skills$player_id == "253802"], 0.25)

  # batch_resolve_player_skills with numeric ESPN IDs resolves hex8 skill table
  sk <- batch_resolve_player_skills(c("253802", "303669"), "t20", con)
  expect_true(sk$resolved_batter[sk$player_id == "253802"])
  expect_equal(sk$batter_scoring_index[sk$player_id == "253802"], 0.25)
  expect_true(sk$resolved_bowler[sk$player_id == "303669"])
  expect_equal(sk$bowler_economy_index[sk$player_id == "303669"], -0.15)

  # calculate_roster_elo with numeric ESPN IDs resolves hex8 mens_t20_3way_elo table
  tmp_db <- tempfile(fileext = ".duckdb")
  on.exit(unlink(tmp_db), add = TRUE)
  c2 <- DBI::dbConnect(duckdb::duckdb(), tmp_db)
  DBI::dbExecute(c2, "CREATE SCHEMA cricsheet_archive")
  DBI::dbExecute(c2, "
    CREATE TABLE cricsheet_archive.people_register AS
    SELECT 'ba607b88' AS identifier, '253802' AS key_cricinfo, 'V Kohli' AS name
    UNION ALL
    SELECT '3eac9d95' AS identifier, '303669' AS key_cricinfo, 'JE Root' AS name
  ")
  DBI::dbExecute(c2, "
    CREATE TABLE mens_t20_3way_elo AS
    SELECT 'd1' AS delivery_id, DATE '2026-01-01' AS match_date,
           'ba607b88' AS batter_id, 1720.0 AS batter_run_elo_after, 1680.0 AS batter_wicket_elo_after,
           '3eac9d95' AS bowler_id, 1540.0 AS bowler_run_elo_after, 1560.0 AS bowler_wicket_elo_after
  ")
  DBI::dbDisconnect(c2, shutdown = TRUE)

  relo <- calculate_roster_elo(c("253802", "303669"), match_type = "t20", db_path = tmp_db)
  expect_equal(relo$player_details$player_id, c("253802", "303669"))
  expect_equal(relo$player_details$batting_elo[1], 1700.0)
  expect_equal(relo$player_details$bowling_elo[2], 1550.0)
})

test_that("attach_rolling_pr2_features bridges ESPN match_squads onto hex8 player_rating_v2_snapshots", {
  skip_if_not_installed("duckdb")
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  DBI::dbExecute(con, "CREATE SCHEMA cricsheet")
  DBI::dbExecute(con, "CREATE SCHEMA cricsheet_archive")
  espn_ids <- as.character(c(10001:10006, 20001:20006))
  hex_ids <- sprintf("cc%06x", 1:12)
  reg_df <- data.frame(identifier = hex_ids, key_cricinfo = espn_ids, name = paste0("P", 1:12))
  DBI::dbWriteTable(con, DBI::Id(schema = "cricsheet_archive", table = "people_register"), reg_df)

  # 6 historical matches with numeric ESPN match_squads
  dates <- as.Date("2025-01-01") + seq(0, 50, by = 10)
  m_df <- data.frame(
    match_id = paste0("m", 1:6),
    match_date = dates,
    match_type = "IT20",
    gender = "male",
    stringsAsFactors = FALSE
  )
  DBI::dbWriteTable(con, DBI::Id(schema = "cricsheet", table = "matches"), m_df)

  sq_rows <- do.call(rbind, lapply(seq_len(6L), function(k) {
    data.frame(
      match_id = paste0("m", k),
      team = c(rep("India", 6L), rep("England", 6L)),
      player_id = espn_ids,
      stringsAsFactors = FALSE
    )
  }))
  DBI::dbWriteTable(con, DBI::Id(schema = "main", table = "match_squads"), sq_rows)

  # Snapshots keyed by hex8 Cricsheet IDs (India stronger than England!)
  snaps_dt <- data.table::rbindlist(list(
    data.table::data.table(player_id = hex_ids, gender = "male", role = "batting",
                           snap_date = as.Date("2024-12-01"), rating = c(rep(2.5, 6L), rep(-1.0, 6L))),
    data.table::data.table(player_id = hex_ids, gender = "male", role = "bowling",
                           snap_date = as.Date("2024-12-01"), rating = c(rep(1.5, 6L), rep(-0.5, 6L)))
  ))

  comb <- data.table::data.table(
    row_key = paste0("R", 1:6),
    match_id = paste0("m", 1:6),
    match_date = dates,
    t1_m = "India",
    t2_m = "England",
    gender = "male",
    is_upcoming = c(rep(FALSE, 5L), TRUE),
    team1_wins = c(1, 1, 0, 1, 1, NA_real_)
  )

  out <- attach_rolling_pr2_features(comb, snaps_dt = snaps_dt, conn = con, fmt = "t20", min_train_pr2 = 3L)
  expect_true(out$pr2_active)
  expect_gte(out$n_pr2_train, 4L)
  expect_equal(out$n_pr2_upcoming, 1L)
  expect_equal(out$data$pr2_bat6_diff[out$data$is_upcoming], 3.5, tolerance = 1e-6)
  expect_equal(out$data$pr2_bwl5_diff[out$data$is_upcoming], 2.0, tolerance = 1e-6)
})

test_that("align_match_features_orientation guards against team1/team2 swaps, Women suffixes, abbreviations, and is an exact involution", {
  feat <- data.table::data.table(
    match_id = c("m_same", "m_swap", "m_women_swap", "m_abbr_swap", "m_rename_swap"),
    team1 = c("India", "Knights", "Melbourne Stars", "England", "Barbados Tridents"),
    team2 = c("Australia", "Titans", "Sydney Thunder", "New Zealand", "St Lucia Stars"),
    team1_elo_result = c(1700, 1450, 1520, 1640, 1510),
    team2_elo_result = c(1600, 1620, 1580, 1590, 1490),
    elo_diff_result = c(100, -170, -60, 50, 20),
    bat_scoring_diff = c(0.10, -0.20, -0.05, 0.08, 0.03),
    home_side = c(1L, -1L, 1L, 0L, 1L),
    team1_is_home = c(1L, -1L, 1L, 0L, 1L),
    team1_h2h_wins = c(4L, 1L, 2L, 3L, 2L),
    team1_h2h_total = c(6L, 5L, 5L, 4L, 5L),
    team1_won_toss = c(1L, 0L, 1L, 0L, 1L),
    toss_elect_bat = c(1L, 1L, 0L, 1L, 1L),
    actual_margin = c(24, -15, -8, 12, 5),
    team1_wins = c(1L, 0L, 0L, 1L, 1L)
  )

  ref <- data.table::data.table(
    match_id = c("m_same", "m_swap", "m_women_swap", "m_abbr_swap", "m_rename_swap"),
    t1_m = c("India", "Titans", "Sydney Thunder Women", "NZ Women", "St Lucia Kings"),
    t2_m = c("Australia", "Knights", "Melbourne Stars Women", "ENG Women", "Barbados Tridents")
  )

  aligned <- align_match_features_orientation(
    feat, ref, ref_t1 = "t1_m", ref_t2 = "t2_m", flip_target = TRUE
  )
  sm <- attr(aligned, "orientation_summary")
  expect_equal(sm$n_same, 1L)
  expect_equal(sm$n_swapped, 4L)
  expect_equal(sm$n_unmatched, 0L)

  # Row 1 (same): untouched
  expect_equal(aligned$team1[1], "India")
  expect_equal(aligned$elo_diff_result[1], 100)
  expect_equal(aligned$team1_wins[1], 1L)

  # Row 2 (swapped Knights/Titans -> Titans/Knights): exact flip of all signed/paired fields!
  expect_equal(aligned$team1[2], "Titans")
  expect_equal(aligned$team2[2], "Knights")
  expect_equal(aligned$team1_elo_result[2], 1620)
  expect_equal(aligned$team2_elo_result[2], 1450)
  expect_equal(aligned$elo_diff_result[2], 170)
  expect_equal(aligned$bat_scoring_diff[2], 0.20)
  expect_equal(aligned$home_side[2], 1L)
  expect_equal(aligned$team1_is_home[2], 1L)
  expect_equal(aligned$team1_h2h_wins[2], 4L)
  expect_equal(aligned$team1_won_toss[2], 1L)
  expect_equal(aligned$actual_margin[2], 15)
  expect_equal(aligned$team1_wins[2], 1L)

  # Row 3-5 (Women suffix, NZ/ENG abbr, St Lucia rename): all swapped cleanly!
  expect_equal(aligned$team1[3], "Sydney Thunder")
  expect_equal(aligned$elo_diff_result[3], 60)
  expect_equal(aligned$team1_wins[3], 1L)
  expect_equal(aligned$team1[4], "New Zealand")
  expect_equal(aligned$elo_diff_result[4], -50)
  expect_equal(aligned$team1_wins[4], 0L)
  expect_equal(aligned$team1[5], "St Lucia Stars")
  expect_equal(aligned$elo_diff_result[5], -20)
  expect_equal(aligned$team1_wins[5], 0L)

  # Involution: aligning back to original feat's orientation restores exact original values!
  restored <- align_match_features_orientation(
    aligned, feat[, .(match_id, team1, team2)], flip_target = TRUE
  )
  attr(restored, "orientation_summary") <- NULL
  expect_equal(restored, feat)
})

test_that("live cricsheet_people.csv crosswalk yields non-zero hex8 <-> ESPN mapping when present", {
  bd <- tryCatch(find_bouncerdata_dir(create = FALSE), error = function(e) NULL)
  skip_if(is.null(bd) || !file.exists(file.path(bd, "source", "cricsheet_people.csv")),
          "local cricsheet_people.csv not available")
  xw <- load_espn_cricsheet_crosswalk()
  expect_gt(nrow(xw), 10000L)
  expect_equal(detect_player_id_scheme(xw$cricsheet_id), "cricsheet")
  expect_equal(detect_player_id_scheme(xw$espn_id), "espn")
  # Virat Kohli (253802) and Joe Root (303669) round-trip cleanly
  cs_ids <- normalize_player_id_crosswalk(c("253802", "303669"), target = "cricsheet", crosswalk = xw)
  expect_true(all(grepl("^[0-9a-f]{8}$", cs_ids)))
  rt_ids <- normalize_player_id_crosswalk(cs_ids, target = "espn", crosswalk = xw)
  expect_equal(as.character(rt_ids), c("253802", "303669"))
})

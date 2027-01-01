# build_fixture_features() / predict_fixture_probs(): the live fixture path
# that replaced calculate_pre_match_features() (2026-10-13).

library(data.table)

make_inputs <- function() {
  hist <- data.table(
    match_id = c("h1", "h2"), match_date = as.Date(c("2026-01-01", "2026-02-01")),
    match_type = "T20", gender = c("male", "female"), team_type = "international",
    season = "2026", event_name = NA_character_, venue = "Somewhere",
    team1 = c("India", "Australia"), team2 = c("West Indies", "Bangladesh"),
    outcome_winner = c("India", "Australia"), toss_winner = NA_character_,
    toss_decision = NA_character_, event_match_number = NA_integer_,
    event_group = NA_character_, format = "t20")
  hist[, `:=`(team1_id = make_team_id_vec(team1, gender, "t20", team_type),
              team2_id = make_team_id_vec(team2, gender, "t20", team_type),
              outcome_winner_id = make_team_id_vec(outcome_winner, gender, "t20", team_type))]
  elo <- data.table(
    team_id = c(hist$team1_id, hist$team2_id, "perth_scorchers_male_t20_club"),
    match_id = c("h1", "h2", "h1", "h2", "h1"),
    match_date = as.Date(c("2026-01-01", "2026-02-01", "2026-01-01", "2026-02-01", "2026-01-01")),
    elo_result = c(1800, 1700, 1400, 1300, 1600))
  elo[, elo_roster_combined := elo_result]
  list(matches_dt = hist, team_elo_dt = elo,
       participation_dt = data.table(match_id = character(), match_date = as.Date(character()),
                                     batting_team = character(), bowling_team = character(),
                                     batter_id = character(), bowler_id = character()),
       venue_stats_dt = data.table(venue = character(), match_date = as.Date(character()),
                                   innings = integer(), total_runs = numeric(),
                                   batting_team = character(), outcome_winner = character()),
       team_skill_dt = data.table(batting_team_id = character()),
       venue_skill_dt = data.table(venue = character()),
       batter_skills = data.table(player_id = character(), scoring_index = numeric()),
       bowler_skills = data.table(player_id = character(), economy_index = numeric()),
       missing = character())
}

test_that("build_fixture_features resolves team type and finds each team's Elo by id", {
  fx <- data.frame(
    match_id = c("f1", "f2", "f3"), match_date = as.Date("2026-03-01"),
    team1 = c("India", "Australia Women", "Perth Scorchers"),
    team2 = c("West Indies", "Bangladesh Women", "Unknown XI"),
    gender = c("male", "female", "male"))
  out <- build_fixture_features(fx, make_inputs())

  expect_equal(nrow(out), 3)
  expect_equal(out$team_type_resolved, c("international", "international", "club"))
  # India/West Indies: real Elo, not the 1500 default the old path returned
  expect_equal(c(out$team1_elo_result[1], out$team2_elo_result[1]), c(1800, 1400))
  # "Australia Women" is "Australia" (female) in the history tables
  expect_equal(c(out$team1_elo_result[2], out$team2_elo_result[2]), c(1700, 1300))
  # A team with no history keeps the default
  expect_equal(out$team1_elo_result[3], 1600)
  expect_equal(out$team2_elo_result[3], ELO_START_RATING)
})

test_that("predict_fixture_probs keeps the 3-class (Test) columns in order", {
  feats <- data.frame(match_id = c("a", "b"))
  P <- matrix(c(0.6, 0.1, 0.3, 0.2, 0.5, 0.3), nrow = 2)  # rows sum to 1; class order win/draw/loss
  local_mocked_bindings(
    prepare_prediction_features = function(df) df,
    get_prediction_feature_cols = function() character(0)
  )
  local_mocked_bindings(predict = function(object, newdata, ...) P, .package = "stats")
  local_mocked_bindings(xgb.DMatrix = function(x, ...) x, .package = "xgboost")
  expect_message(out <- predict_fixture_probs(feats, model = NULL, margin_model = NULL, mirror = FALSE), "No margin model")
  expect_equal(out$team1_win_prob, P[, 1])
  expect_equal(out$draw_prob, P[, 2])
  expect_equal(out$team2_win_prob, P[, 3])
})

test_that("predict_fixture_probs gives team2 = 1 - team1 and no draw for binary models", {
  feats <- data.frame(match_id = c("a", "b", "c"))
  local_mocked_bindings(
    prepare_prediction_features = function(df) df,
    get_prediction_feature_cols = function() character(0)
  )
  local_mocked_bindings(predict = function(object, newdata, ...) c(0.7, 0.4, 0.55), .package = "stats")
  local_mocked_bindings(xgb.DMatrix = function(x, ...) x, .package = "xgboost")
  out <- suppressMessages(predict_fixture_probs(feats, model = NULL, margin_model = NULL, mirror = FALSE))
  expect_equal(out$team2_win_prob, 1 - c(0.7, 0.4, 0.55))
  expect_equal(out$draw_prob, c(0, 0, 0))
})

test_that("build_fixture_features flags teams with no rating history", {
  fx <- data.frame(match_id = c("f1", "f2"), match_date = as.Date("2026-03-01"),
                   team1 = c("India", "Nowhere XI"), team2 = c("West Indies", "Elsewhere XI"),
                   gender = "male")
  out <- build_fixture_features(fx, make_inputs())
  expect_equal(out$team1_elo_found, c(TRUE, FALSE))
  expect_equal(out$team2_elo_found, c(TRUE, FALSE))
  expect_equal(out$team1_in_history, c(TRUE, FALSE))
})

test_that("build_fixture_features refuses fixtures with no gender", {
  fx <- data.frame(match_id = "f1", match_date = as.Date("2026-03-01"),
                   team1 = "India", team2 = "West Indies", gender = NA_character_)
  expect_error(build_fixture_features(fx, make_inputs()), "no gender")
})

test_that("check_fixture_coverage aborts when known teams are unrated, not when teams are new", {
  # Two unknown sides (no history at all) defaulting is fine
  new_sides <- data.frame(format = "test", team1_elo_found = c(TRUE, FALSE), team2_elo_found = c(TRUE, FALSE),
                          team1_in_history = c(TRUE, FALSE), team2_in_history = c(TRUE, FALSE))
  cov <- suppressMessages(check_fixture_coverage(new_sides))
  expect_equal(cov$in_history_unrated, 0)
  expect_equal(cov$both_rated, 1)

  # Known teams whose rating lookup fails: the 2026-10-13 failure
  broken <- data.frame(format = "t20", team1_elo_found = FALSE, team2_elo_found = c(TRUE, FALSE, FALSE),
                       team1_in_history = TRUE, team2_in_history = TRUE)
  expect_error(suppressMessages(check_fixture_coverage(broken)), "lookup is probably broken")
})

test_that("drop_unrated_fixtures withholds fixtures with an unrated team and names the teams", {
  f <- data.frame(
    format = "t20", match_id = c("1555123", "2", "3"),
    team1 = c("Zimbabwe", "India", "England Lions"), team2 = c("Afghanistan", "Australia", "Zimbabwe"),
    team1_elo_found = c(TRUE, TRUE, FALSE), team2_elo_found = c(FALSE, TRUE, TRUE),
    team1_in_history = c(TRUE, TRUE, FALSE), team2_in_history = c(FALSE, TRUE, TRUE),
    stringsAsFactors = FALSE)
  msgs <- character(0)
  out <- withCallingHandlers(drop_unrated_fixtures(f),
    message = function(m) { msgs <<- c(msgs, conditionMessage(m)); invokeRestart("muffleMessage") })
  expect_equal(out$match_id, "2")
  expect_true(any(grepl("Withholding 2 of 3", msgs)))
  expect_true(any(grepl("T20 Afghanistan \\(no match history\\)", msgs)))
  expect_true(any(grepl("T20 England Lions", msgs)))
  # Everything rated: untouched and silent
  all_ok <- f[2, ]
  expect_silent(res <- drop_unrated_fixtures(all_ok))
  expect_equal(res, all_ok)
})

test_that("drop_unrated_fixtures withholds an in-history unrated team loudly, and aborts on an empty result", {
  base <- data.frame(
    format = "t20", match_id = c("1", "2"), team1 = c("India", "Afghanistan"),
    team2 = c("Australia", "Nepal"),
    team1_elo_found = TRUE, team2_elo_found = TRUE,
    team1_in_history = TRUE, team2_in_history = TRUE, stringsAsFactors = FALSE)
  # In match history but no rating: check_fixture_coverage() aborts above its
  # 10% share; below it the fixture is withheld and named as a possible
  # broken lookup (one glitch must not block every prediction).
  broken <- base
  broken$team1_elo_found[2] <- FALSE
  msgs <- character(0)
  out <- withCallingHandlers(drop_unrated_fixtures(broken),
    message = function(m) { msgs <<- c(msgs, conditionMessage(m)); invokeRestart("muffleMessage") })
  expect_equal(out$match_id, "1")
  expect_true(any(grepl("possible broken team lookup", msgs)))
  expect_true(any(grepl("T20 Afghanistan", msgs)))
  # NA flags are "not found", and never become an all-NA row in the message.
  na_flag <- base
  na_flag$team1_elo_found[2] <- NA; na_flag$team1_in_history[2] <- NA
  msgs <- character(0)
  out <- withCallingHandlers(drop_unrated_fixtures(na_flag),
    message = function(m) { msgs <<- c(msgs, conditionMessage(m)); invokeRestart("muffleMessage") })
  expect_equal(out$match_id, "1")
  expect_false(any(grepl("NA NA", msgs)))
  # Every fixture has a no-history team: nothing left to publish
  none <- base
  none$team1_elo_found <- FALSE; none$team1_in_history <- FALSE
  expect_error(suppressMessages(drop_unrated_fixtures(none)), "refusing to publish")
  # Mixed: no-history team dropped, the rest kept
  some <- base
  some$team1_elo_found[2] <- FALSE; some$team1_in_history[2] <- FALSE
  expect_equal(suppressMessages(drop_unrated_fixtures(some))$match_id, "1")
})

test_that("predict_fixture_probs reads a flat 3-class vector row by row", {
  feats <- data.frame(match_id = c("a", "b"))
  local_mocked_bindings(
    prepare_prediction_features = function(df) df,
    get_prediction_feature_cols = function() character(0)
  )
  # Older xgboost returns softprob as a flat vector, row-major: a's 3 classes, then b's
  local_mocked_bindings(predict = function(object, newdata, ...) c(0.6, 0.1, 0.3, 0.2, 0.5, 0.3), .package = "stats")
  local_mocked_bindings(xgb.DMatrix = function(x, ...) x, .package = "xgboost")
  out <- suppressMessages(predict_fixture_probs(feats, model = NULL, margin_model = NULL, mirror = FALSE))
  expect_equal(out$team1_win_prob, c(0.6, 0.2))
  expect_equal(out$draw_prob, c(0.1, 0.5))
})

test_that("load_pre_match_inputs works without a season column and strict mode refuses missing tables", {
  skip_if_not_installed("duckdb")
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
  DBI::dbExecute(con, "CREATE SCHEMA cricsheet")
  # The prediction cache's fallback matches file has no season column
  DBI::dbExecute(con, "CREATE TABLE cricsheet.matches AS SELECT '1' AS match_id, DATE '2026-01-01' AS match_date,
    'T20' AS match_type, 'male' AS gender, 'international' AS team_type, NULL::VARCHAR AS event_name,
    'V' AS venue, 'India' AS team1, 'West Indies' AS team2, 'India' AS outcome_winner,
    NULL::VARCHAR AS toss_winner, NULL::VARCHAR AS toss_decision, NULL::INTEGER AS event_match_number,
    NULL::VARCHAR AS event_group")
  DBI::dbExecute(con, "CREATE TABLE cricsheet.match_innings AS SELECT '1' AS match_id, 1 AS innings, 180 AS total_runs, 'India' AS batting_team")
  DBI::dbExecute(con, "CREATE TABLE cricsheet.deliveries AS SELECT '1' AS match_id, DATE '2026-01-01' AS match_date,
    'T20' AS match_type, 'India' AS batting_team, 'West Indies' AS bowling_team, 'p1' AS batter_id, 'p2' AS bowler_id")
  DBI::dbExecute(con, "CREATE TABLE team_elo AS SELECT 'india_male_t20_international' AS team_id, '1' AS match_id,
    DATE '2026-01-01' AS match_date, 1600.0 AS elo_result")

  inp <- suppressMessages(load_pre_match_inputs(con, "t20"))
  expect_equal(nrow(inp$matches_dt), 1)
  expect_true(all(c("t20_team_skill", "t20_venue_skill", "t20_player_skill") %in% inp$missing))
  expect_error(suppressMessages(load_pre_match_inputs(con, "t20", strict = TRUE)), "missing or empty")
})

test_that("resolve_fixture_format fixes mislabelled formats and skips T10/Sixes", {
  # Multi-format tour titles override corrupted raw format
  expect_equal(
    resolve_fixture_format(
      c("test", "test", "t20i", "odi", "t20i"),
      title = c("1st T20I", "2nd ODI", "1st Test", "3rd T20I", "2nd ODI"),
      series_name = c("India Women tour of South Africa", "India Women tour of South Africa",
                      "Afghanistan v Zimbabwe", "Sri Lanka tour of India",
                      "Bangladesh Women tour of New Zealand")
    ),
    c("t20", "odi", "test", "t20", "odi")
  )

  # Series-level markers fix generic titles ("1st Match", etc.)
  expect_equal(
    resolve_fixture_format(
      c("test", "test", "test"),
      title = c("1st Match", "7th Match", "Elite, Group A"),
      series_name = c("Women's Premier League", "Bangladesh Premier League", "Vijay Hazare Trophy")
    ),
    c("t20", "t20", "odi")
  )

  # Unsupported short formats (T10, International Sixes, ISPL) return "unsupported",
  # while "Super Sixes" stage names are NOT mistakenly dropped.
  expect_equal(
    resolve_fixture_format(
      c("test", "test", "odi", "odi"),
      title = c("1st Match", "Final", "Group D", "29th Match, Super Sixes, Group 2"),
      series_name = c("Indian Street Premier League", "Abu Dhabi T10",
                      "Hong Kong International Sixes", "Under-19 World Cup")
    ),
    c("unsupported", "unsupported", "unsupported", "odi")
  )
})

test_that("normalize_fixture_teams strips NPL/Hundred tags, fixes female gender, and maps aliases", {
  res <- normalize_fixture_teams(
    team1 = c("Karnali Yaks (NPL)", "Southern Brave (Men)", "Southern Brave (Women)",
              "Perth Scorchers Women", "Keralam", "Hyderabad (India)", "USA",
              "AUS Women", "SA Women", "NL Women"),
    team2 = c("Lumbini Lions (NPL)", "Trent Rockets (Men)", "Trent Rockets (Women)",
              "Sydney Thunder Women", "Mumbai", "Tamil Nadu", "UAE",
              "ENG Women", "WI Women", "Australia Women"),
    gender = c("male", "male", "female", "male", "male", "male", "male",
               "female", "female", "female")
  )
  expect_equal(res$team1, c("Karnali Yaks", "Southern Brave", "Southern Brave",
                            "Perth Scorchers", "Kerala", "Hyderabad (India)",
                            "United States of America",
                            "Australia", "South Africa", "Netherlands"))
  expect_equal(res$team2, c("Lumbini Lions", "Trent Rockets", "Trent Rockets",
                            "Sydney Thunder", "Mumbai", "Tamil Nadu",
                            "United Arab Emirates",
                            "England", "West Indies", "Australia"))
  expect_equal(res$gender, c("male", "male", "female", "female", "male", "male", "male",
                             "female", "female", "female"))
})

test_that("build_fixture_features matches NPL, Hundred, and mislabelled female club sides", {
  inp <- make_inputs()
  extra_elo <- data.table(
    team_id = c("karnali_yaks_male_t20_club", "lumbini_lions_male_t20_club",
                "perth_scorchers_female_t20_club", "sydney_thunder_female_t20_club"),
    match_id = c("e1", "e1", "e2", "e2"),
    match_date = as.Date("2026-01-10"),
    elo_result = c(1550, 1480, 1620, 1510),
    elo_roster_combined = c(1550, 1480, 1620, 1510)
  )
  inp$team_elo_dt <- rbindlist(list(inp$team_elo_dt, extra_elo))
  setkey(inp$team_elo_dt, team_id, match_date)

  fx <- data.frame(
    match_id = c("npl1", "spring1"),
    match_date = as.Date("2026-03-01"),
    team1 = c("Karnali Yaks (NPL)", "Perth Scorchers Women"),
    team2 = c("Lumbini Lions (NPL)", "Sydney Thunder Women"),
    gender = c("male", "male"),
    stringsAsFactors = FALSE
  )
  out <- build_fixture_features(fx, inp)
  expect_equal(out$team_type_resolved, c("club", "club"))
  expect_true(all(out$team1_elo_found & out$team2_elo_found))
  expect_equal(out$team1_elo_result, c(1550, 1620))
  expect_equal(out$team2_elo_result, c(1480, 1510))
})

test_that("parse_cricinfo_winner handles decisive wins, super overs, and draws/NR", {
  expect_equal(
    parse_cricinfo_winner(
      c("Afghanistan won by 19 runs",
        "Match tied (India won Super Over)",
        "Match drawn",
        "Match abandoned without a ball bowled",
        "No result"),
      team1 = rep("Afghanistan", 5),
      team2 = c("Zimbabwe", "India", "Zimbabwe", "India", "Zimbabwe")
    ),
    c("Afghanistan", "India", NA_character_, NA_character_, NA_character_)
  )
})

test_that("augment_inputs_with_cricinfo_elo backfills missing international team from completed Cricinfo results", {
  skip_if_not_installed("duckdb")
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
  DBI::dbExecute(con, "CREATE SCHEMA cricinfo")
  DBI::dbExecute(con, "CREATE TABLE team_elo AS SELECT 'india_male_t20_international' AS team_id UNION ALL SELECT 'karnataka_male_t20_club'")
  DBI::dbExecute(con, "
    CREATE TABLE cricinfo.fixtures (
      match_id VARCHAR, format VARCHAR, gender VARCHAR, status VARCHAR,
      start_date VARCHAR, series_name VARCHAR, title VARCHAR,
      team1 VARCHAR, team2 VARCHAR, venue VARCHAR, status_text VARCHAR
    )
  ")
  # 6 completed T20Is for Afghanistan (5W-1L vs India/West Indies), plus 5 tour games for Karnataka (club)
  DBI::dbExecute(con, "
    INSERT INTO cricinfo.fixtures VALUES
      ('a1', 't20i', 'male', 'POST', '2026-01-05', 'Afg v WI', '1st T20I', 'Afghanistan', 'West Indies', 'V1', 'Afghanistan won by 20 runs'),
      ('a2', 't20i', 'male', 'POST', '2026-01-07', 'Afg v WI', '2nd T20I', 'Afghanistan', 'West Indies', 'V1', 'Afghanistan won by 5 wickets'),
      ('a3', 't20i', 'male', 'POST', '2026-01-09', 'Afg v WI', '3rd T20I', 'West Indies', 'Afghanistan', 'V1', 'West Indies won by 10 runs'),
      ('a4', 't20i', 'male', 'POST', '2026-01-12', 'Afg v Ind', '1st T20I', 'Afghanistan', 'India', 'V2', 'Afghanistan won by 4 runs'),
      ('a5', 't20i', 'male', 'POST', '2026-01-14', 'Afg v Ind', '2nd T20I', 'India', 'Afghanistan', 'V2', 'Afghanistan won by 3 wickets'),
      ('a6', 't20i', 'male', 'POST', '2026-01-16', 'Afg v Ind', '3rd T20I', 'India', 'Afghanistan', 'V2', 'Afghanistan won by 15 runs'),
      ('k1', 't20i', 'male', 'POST', '2026-01-05', 'Tour', '1st T20', 'Karnataka', 'West Indies', 'V1', 'Karnataka won by 10 runs'),
      ('k2', 't20i', 'male', 'POST', '2026-01-06', 'Tour', '2nd T20', 'Karnataka', 'West Indies', 'V1', 'Karnataka won by 10 runs'),
      ('k3', 't20i', 'male', 'POST', '2026-01-07', 'Tour', '3rd T20', 'Karnataka', 'West Indies', 'V1', 'Karnataka won by 10 runs'),
      ('k4', 't20i', 'male', 'POST', '2026-01-08', 'Tour', '4th T20', 'Karnataka', 'West Indies', 'V1', 'Karnataka won by 10 runs'),
      ('k5', 't20i', 'male', 'POST', '2026-01-09', 'Tour', '5th T20', 'Karnataka', 'West Indies', 'V1', 'Karnataka won by 10 runs')
  ")

  inp <- make_inputs()
  # Duplicate (team_id, match_date) rows in team_elo_dt (e.g. double-header)
  # must still resolve 1-to-1 via mult = "last".
  dup_row <- inp$team_elo_dt[team_id == "west_indies_male_t20_international"][1L]
  dup_row$match_date <- as.Date("2026-01-05")
  inp$team_elo_dt <- rbindlist(list(inp$team_elo_dt, dup_row, dup_row))
  setkey(inp$team_elo_dt, team_id, match_date)
  aug <- suppressMessages(augment_inputs_with_cricinfo_elo(inp, con, "t20", min_matches = 5L))
  expect_true("afghanistan_male_t20_international" %in% aug$team_elo_dt$team_id)
  # Domestic club Karnataka must NOT be promoted to international Elo
  expect_false("karnataka_male_t20_international" %in% aug$team_elo_dt$team_id)

  # Building features for an upcoming Afghanistan v West Indies T20I now finds real Elo
  fx <- data.frame(
    match_id = "afg_upcoming", match_date = as.Date("2026-03-01"),
    team1 = "West Indies", team2 = "Afghanistan", gender = "male",
    stringsAsFactors = FALSE
  )
  feats <- build_fixture_features(fx, aug)
  expect_true(feats$team1_elo_found)
  expect_true(feats$team2_elo_found)
  expect_true(feats$team2_in_history)
  expect_gt(feats$team2_elo_result, feats$team1_elo_result)
})

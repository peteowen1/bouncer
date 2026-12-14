# Cricsheet-sourced player_game_data (bouncerverse#84, 2026-08-29).
#
# player_game_data.R's original path is built on cricinfo.balls as its base
# table, which stalled scraping 2026-02-20 across every format -- a season
# missing from cricinfo returns ZERO rows, not just missing WPA, blocking RAA/
# WPA/ERA/stat-ratings/BOUNCER composite value for anything since. cricsheet
# is current and already primary everywhere else in this package, so
# create_player_game_data(source = "cricsheet") rebuilds the same aggregation
# onto cricsheet.deliveries/cricsheet.matches instead.

test_that(".cricsheet_format_sql maps formats to cricsheet's match_type vocabulary", {
  expect_equal(.cricsheet_format_sql("m.match_type", "t20"),
              "LOWER(m.match_type) IN ('t20', 'it20')")
  expect_equal(.cricsheet_format_sql("m.match_type", "odi"),
              "LOWER(m.match_type) IN ('odi', 'odm')")
  expect_equal(.cricsheet_format_sql("m.match_type", "test"),
              "LOWER(m.match_type) IN ('test', 'mdm')")
  expect_error(.cricsheet_format_sql("m.match_type", "not_a_format"), "Unknown format")
})

skip_if_no_cricsheet_db <- function() {
  conn <- tryCatch(get_db_connection(read_only = TRUE), error = function(e) NULL)
  skip_if(is.null(conn), "database unavailable")
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE))
  has_wp <- nrow(DBI::dbGetQuery(conn, "
    SELECT 1 FROM information_schema.tables
    WHERE table_schema = 'main' AND table_name = 'bouncer_wp_from_cricsheet'")) > 0
  has_raa <- nrow(DBI::dbGetQuery(conn, "
    SELECT 1 FROM information_schema.tables
    WHERE table_schema = 'main' AND table_name = 'cricsheet_ball_raa'")) > 0
  skip_if(!has_wp || !has_raa, "cricsheet WP/RAA tables unavailable")
}

test_that("create_player_game_data(source='cricsheet') matches an independently-computed IPL 2026 bowling figure", {
  skip_if_no_cricsheet_db()
  conn <- get_db_connection(read_only = TRUE)
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE))

  ipl_2026 <- DBI::dbGetQuery(conn, "
    SELECT match_id FROM cricsheet.matches
    WHERE event_name LIKE '%Indian Premier League%' AND season = '2026'
  ")$match_id
  skip_if(length(ipl_2026) == 0, "no IPL 2026 matches in this database")

  pgd <- create_player_game_data(format = "t20", conn = conn,
                                 match_ids = ipl_2026, source = "cricsheet")

  # Kagiso Rabada, IPL 2026 -- cross-checked independently (2026-08-29) via a
  # standalone query joining cricsheet.deliveries/cricsheet_ball_raa/
  # bouncer_wp_from_cricsheet by hand: 388 balls, RAA/100b +13.92 (was -18.55 before the 268b0cf rescore; see below),
  # WPA/100b 0.1417. This test asserts create_player_game_data() reproduces
  # that exactly, not just "runs without erroring" -- the two computations
  # were written independently and agreeing to this precision is the real
  # signal the aggregation is correct.
  rabada <- pgd[pgd$player_id == "e62dd25d" & !is.na(pgd$bowling_balls_bowled), ]
  skip_if(nrow(rabada) == 0, "Rabada not in this database's IPL 2026 data")

  total_balls <- sum(rabada$bowling_balls_bowled)
  raa_100b <- 100 * sum(rabada$bowling_raa, na.rm = TRUE) / total_balls
  wpa_100b <- 100 * sum(rabada$bowling_wpa, na.rm = TRUE) / total_balls

  expect_equal(total_balls, 388L)
  # RE-CROSS-CHECKED 2026-11-07: the -18.55 first written here was measured
  # against main.cricsheet_ball_raa BEFORE that table was rescored by 268b0cf
  # (same day, "Fix IPL 2026 calibration gap"), which raised IPL 2026 expected
  # runs. A standalone query of the rescored table (-SUM(raa) over Rabada's 388
  # balls = 53.99: run part +41.82 conceded above expectation, wicket part
  # -95.81 from 29 wickets vs 18.35 expected) gives +13.9; the aggregation
  # agrees with it, which is what this test checks. If the table is rescored
  # again, re-derive this by the same query rather than editing the number.
  expect_equal(raa_100b, 13.92, tolerance = 0.05)
  # RE-CROSS-CHECKED 2026-12-14: main.bouncer_wp_from_cricsheet was rescored in
  # 73cd601 (fixing Innings-1 silent heuristic fallback, gender/era calibration,
  # and is_knockout), shifting Rabada's IPL 2026 WPA/100b from +0.1417 to
  # -0.0365. Verify create_player_game_data() reproduces an independent SQL
  # aggregation of main.bouncer_wp_from_cricsheet (team1-perspective sign flip)
  # directly against the live table.
  indep_wpa <- DBI::dbGetQuery(conn, "
    WITH ipl26 AS (
      SELECT match_id FROM cricsheet.matches
      WHERE event_name LIKE '%Indian Premier League%' AND season = '2026'
    ),
    t1 AS (
      SELECT match_id, ANY_VALUE(batting_team) AS team1_bat
      FROM cricsheet.deliveries
      WHERE innings = 1 AND match_id IN (SELECT match_id FROM ipl26)
      GROUP BY match_id
    )
    SELECT SUM(CASE WHEN d.batting_team = t1.team1_bat
                    THEN -w.delta_wp ELSE w.delta_wp END) AS bwl_wpa
    FROM main.bouncer_wp_from_cricsheet w
    JOIN cricsheet.deliveries d ON d.delivery_id = w.delivery_id
    JOIN t1 ON t1.match_id = w.match_id
    WHERE w.match_id IN (SELECT match_id FROM ipl26)
      AND w.bowler_id = 'e62dd25d'
  ")$bwl_wpa
  expect_equal(wpa_100b, 100 * indep_wpa / total_balls, tolerance = 0.001)
})

test_that("REGRESSION: team1_batting resolves from innings 1 only, not innings 1+3 combined", {
  # Caught by review (2026-08-29), confirmed independently by two reviewers
  # with live-DB evidence (224/344 Test matches, 55/108 T20/ODI Super Over
  # matches disagreed under the bug). The bug: MAX(CASE WHEN innings IN (1,3)
  # THEN batting_team END) picks whichever of the two teams' names sorts
  # alphabetically last, not "the team that actually batted innings 1" -- on
  # a Super Over/follow-on where innings 1 and 3 are different teams, this
  # silently corrupts WPA sign for the WHOLE match whenever the innings-3
  # team's name outranks the innings-1 team's alphabetically.
  #
  # Real match 1187680 (T20I, India batted innings 1, New Zealand batted a
  # Super Over as innings 3): MAX("India", "New Zealand") = "New Zealand"
  # (N > I) -- exactly the case that produced a wrong answer pre-fix. A
  # match where the two names happen to sort the "right" way (e.g. Kings XI
  # Punjab vs Chennai Super Kings, where the buggy MAX() coincidentally
  # matches the correct answer) would NOT have caught this regression.
  skip_if_no_cricsheet_db()
  conn <- get_db_connection(read_only = TRUE)
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE))

  match_id <- "1187680"
  exists <- DBI::dbGetQuery(conn,
    "SELECT COUNT(*) AS n FROM cricsheet.deliveries WHERE match_id = ?",
    params = list(match_id))$n
  skip_if(exists == 0, "reference Super Over match not in this database")

  team1_batting <- DBI::dbGetQuery(conn, "
    SELECT MAX(CASE WHEN innings = 1 THEN batting_team END) AS team1_batting
    FROM cricsheet.deliveries WHERE match_id = ?
  ", params = list(match_id))$team1_batting

  inn1_team <- DBI::dbGetQuery(conn, "
    SELECT DISTINCT batting_team FROM cricsheet.deliveries
    WHERE match_id = ? AND innings = 1
  ", params = list(match_id))$batting_team

  expect_equal(team1_batting, inn1_team)
  # The buggy version would have returned this instead -- assert we do NOT:
  buggy <- DBI::dbGetQuery(conn, "
    SELECT MAX(CASE WHEN innings IN (1, 3) THEN batting_team END) AS x
    FROM cricsheet.deliveries WHERE match_id = ?
  ", params = list(match_id))$x
  expect_false(identical(team1_batting, buggy))
})

test_that("create_player_game_data(source='cricsheet') resolves teams for every row and names for nearly all", {
  skip_if_no_cricsheet_db()
  conn <- get_db_connection(read_only = TRUE)
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE))

  ipl_2026 <- DBI::dbGetQuery(conn, "
    SELECT match_id FROM cricsheet.matches
    WHERE event_name LIKE '%Indian Premier League%' AND season = '2026'
    LIMIT 10
  ")$match_id
  skip_if(length(ipl_2026) == 0, "no IPL 2026 matches in this database")

  pgd <- create_player_game_data(format = "t20", conn = conn,
                                 match_ids = ipl_2026, source = "cricsheet")

  expect_equal(sum(is.na(pgd$team)), 0L)
  expect_gt(mean(!is.na(pgd$player_name)), 0.85)
})

test_that("cricsheet source produces the Hawkeye columns, always NA/0 (not missing, not erroring downstream)", {
  skip_if_no_cricsheet_db()
  conn <- get_db_connection(read_only = TRUE)
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE))

  one_match <- DBI::dbGetQuery(conn,
    "SELECT match_id FROM cricsheet.matches WHERE LOWER(match_type) IN ('t20','it20') LIMIT 1")$match_id
  skip_if(length(one_match) == 0, "no T20 matches in this database")

  pgd <- create_player_game_data(format = "t20", conn = conn,
                                 match_ids = one_match, source = "cricsheet")

  bat_hawkeye_cols <- c("batting_pct_controlled", "batting_pct_attacking", "batting_pct_leg_side")
  bowl_hawkeye_cols <- c("bowling_pct_good_length", "bowling_pct_on_stump", "bowling_pct_beat_bat")
  expect_true(all(c(bat_hawkeye_cols, bowl_hawkeye_cols) %in% names(pgd)))

  # .merge_batting_bowling() zero-fills any NA in a column not listed in its
  # own value_cols (unchanged, pre-existing behaviour) -- Hawkeye percentage
  # columns aren't in that list (unlike WPA/RAA/ERA), so they always become 0
  # after the merge, for every row, not just a non-performed role. The real
  # "no Hawkeye coverage" signal downstream consumers read is the
  # *_hawkeye_balls counter, which stays a genuine 0 -- tested below.
  expect_true(all(vapply(pgd[, ..bat_hawkeye_cols], function(x) all(x == 0), logical(1))))
  expect_true(all(vapply(pgd[, ..bowl_hawkeye_cols], function(x) all(x == 0), logical(1))))
  expect_true(all(pgd$batting_hawkeye_balls == 0))
  expect_true(all(pgd$bowling_hawkeye_balls == 0))
})

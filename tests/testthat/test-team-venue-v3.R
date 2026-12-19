# Tests for Layer 4: Unified Team BOUNCER Ratings & Causal Venue Profiles (v3)

# Helper: build a self-contained in-memory DuckDB fixture
.make_v3_test_db <- function(add_future_rows = FALSE) {
  con <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  DBI::dbExecute(con, "CREATE SCHEMA cricsheet")

  DBI::dbExecute(con, "
    CREATE TABLE cricsheet.matches (
      match_id VARCHAR,
      match_type VARCHAR,
      match_date DATE,
      venue VARCHAR,
      gender VARCHAR,
      team_type VARCHAR,
      team1 VARCHAR,
      team2 VARCHAR,
      balls_per_over INTEGER,
      event_name VARCHAR,
      outcome_type VARCHAR,
      outcome_winner VARCHAR,
      outcome_by_runs INTEGER,
      outcome_by_wickets INTEGER,
      unified_margin DOUBLE
    )
  ")

  DBI::dbExecute(con, "
    CREATE TABLE cricsheet.match_innings (
      match_id VARCHAR,
      innings INTEGER,
      batting_team VARCHAR,
      bowling_team VARCHAR,
      total_runs INTEGER,
      total_wickets INTEGER,
      total_overs DOUBLE,
      is_super_over BOOLEAN
    )
  ")

  DBI::dbExecute(con, "
    CREATE TABLE cricsheet.deliveries (
      delivery_id VARCHAR,
      match_id VARCHAR,
      match_type VARCHAR,
      match_date DATE,
      venue VARCHAR,
      gender VARCHAR,
      batting_team VARCHAR,
      bowling_team VARCHAR,
      innings INTEGER,
      over INTEGER,
      ball INTEGER,
      batter_id VARCHAR,
      bowler_id VARCHAR,
      non_striker_id VARCHAR,
      runs_batter INTEGER,
      runs_total INTEGER,
      wides INTEGER,
      is_wicket BOOLEAN,
      fielder1_id VARCHAR,
      fielder1_is_sub BOOLEAN,
      total_runs INTEGER,
      wickets_fallen INTEGER
    )
  ")

  DBI::dbExecute(con, "
    CREATE TABLE main.cricsheet_ball_raa (
      delivery_id VARCHAR,
      match_id VARCHAR,
      match_date DATE,
      innings_number INTEGER,
      over_number INTEGER,
      ball_number INTEGER,
      format VARCHAR,
      gender VARCHAR,
      batter_id VARCHAR,
      bowler_id VARCHAR,
      exp_runs DOUBLE,
      exp_wicket DOUBLE,
      actual_runs INTEGER,
      is_wicket INTEGER,
      raa_run DOUBLE,
      waa DOUBLE,
      raa_wicket DOUBLE,
      raa DOUBLE
    )
  ")

  DBI::dbExecute(con, "
    CREATE TABLE main.venue_aliases (
      alias VARCHAR,
      canonical_venue VARCHAR,
      country VARCHAR
    )
  ")
  DBI::dbExecute(con, "
    INSERT INTO main.venue_aliases VALUES
      ('Wankhede Alias', 'Wankhede Stadium', 'India'),
      ('MCG Alias', 'Melbourne Cricket Ground', 'Australia')
  ")

  # 6 T20 matches between 2025-01-01 and 2025-03-01:
  # India dominates Australia (4 wins to 1) and beats England (1 win)
  matches_df <- data.frame(
    match_id           = c("m1", "m2", "m3", "m4", "m5", "m6"),
    match_type         = rep("T20", 6),
    match_date         = as.Date(c("2025-01-10", "2025-01-20", "2025-02-01",
                                   "2025-02-10", "2025-02-20", "2025-03-01")),
    venue              = c("Wankhede Alias", "Wankhede Stadium", "Chepauk Stadium",
                           "Chepauk Stadium", "MCG Alias", "Melbourne Cricket Ground"),
    gender             = rep("male", 6),
    team_type          = rep("international", 6),
    team1              = c("India", "India", "Australia", "India", "Australia", "England"),
    team2              = c("Australia", "Australia", "India", "England", "England", "India"),
    balls_per_over     = rep(6L, 6),
    event_name         = rep("Bilateral T20I Series", 6),
    outcome_type       = rep("normal", 6),
    outcome_winner     = c("India", "India", "India", "India", "Australia", "India"),
    outcome_by_runs    = c(35L, 25L, NA_integer_, 40L, 15L, NA_integer_),
    outcome_by_wickets = c(NA_integer_, NA_integer_, 7L, NA_integer_, NA_integer_, 6L),
    unified_margin     = c(35.0, 25.0, -32.0, 40.0, 15.0, -28.0),
    stringsAsFactors   = FALSE
  )

  # 1st innings: Wankhede high scoring (205, 198), Chepauk low scoring (132, 128), MCG mid (168, 172)
  inn_df <- data.frame(
    match_id      = c("m1", "m2", "m3", "m4", "m5", "m6"),
    innings       = rep(1L, 6),
    batting_team  = c("India", "India", "Australia", "India", "Australia", "England"),
    bowling_team  = c("Australia", "Australia", "India", "England", "England", "India"),
    total_runs    = c(205L, 198L, 132L, 128L, 168L, 172L),
    total_wickets = c(4L, 5L, 9L, 8L, 6L, 7L),
    total_overs   = rep(20.0, 6),
    is_super_over = rep(FALSE, 6),
    stringsAsFactors = FALSE
  )

  # Construct deliveries + RAA for each match (20 balls per innings = 240 deliveries total)
  # Design India to have STRONGLY POSITIVE batting RAA AND STRONGLY POSITIVE bowling RAA,
  # while Australia has NEGATIVE batting RAA AND NEGATIVE bowling RAA.
  # Also make Chepauk spin-friendly and MCG pace-friendly!
  deliv_list <- list()
  raa_list <- list()
  did <- 0L

  for (i in seq_len(nrow(matches_df))) {
    m <- matches_df[i, ]
    teams_pair <- list(
      list(inn = 1L, bat = m$team1, bowl = m$team2),
      list(inn = 2L, bat = m$team2, bowl = m$team1)
    )
    for (tp in teams_pair) {
      # 10 players on each team so XI has >= 7 rated players
      bat_prefix <- tolower(substr(tp$bat, 1, 3))
      bwl_prefix <- tolower(substr(tp$bowl, 1, 3))

      for (b in 1:20) {
        did <- did + 1L
        d_id <- sprintf("d_%05d", did)
        # Alternate pace (bowler 8) and spin (bowler 9)
        is_pace <- (b <= 10)
        bowler_id <- if (is_pace) paste0(bwl_prefix, "_p8") else paste0(bwl_prefix, "_s9")
        batter_idx <- ((b - 1L) %% 7L) + 1L
        ns_idx <- (batter_idx %% 7L) + 1L
        batter_id <- paste0(bat_prefix, "_b", batter_idx)
        ns_id <- paste0(bat_prefix, "_b", ns_idx)
        fielder_id <- paste0(bwl_prefix, "_f10")

        # Team skill signal:
        # When India bats: batter scores well (+0.50 raa_run, +0.20 raa_wicket -> +0.70 raa)
        # When Australia bats: batter struggles (-0.40 raa_run, -0.20 raa_wicket -> -0.60 raa)
        # When England bats: neutral (0.00)
        base_run <- if (tp$bat == "India") 0.50 else if (tp$bat == "Australia") -0.40 else 0.00
        base_waa <- if (tp$bat == "India") 0.015 else if (tp$bat == "Australia") -0.015 else 0.00

        # Venue signal:
        # Wankhede: +0.30 runs, fewer wickets
        # Chepauk: spin dominates (spin bowls => batter raa -0.45, pace => +0.25)
        # MCG: pace dominates (pace bowls => batter raa -0.45, spin => +0.25)
        v_run <- 0.0
        v_waa <- 0.0
        if (grepl("Wankhede", m$venue)) {
          v_run <- 0.30
          v_waa <- 0.01
        } else if (grepl("Chepauk", m$venue)) {
          v_run <- if (is_pace) 0.25 else -0.45
          v_waa <- if (is_pace) 0.005 else -0.03
        } else if (grepl("MCG|Melbourne", m$venue)) {
          v_run <- if (is_pace) -0.45 else 0.25
          v_waa <- if (is_pace) -0.03 else 0.005
        }

        raa_run <- base_run + v_run
        waa <- base_waa + v_waa
        raa_wkt <- 15.0 * waa
        raa_tot <- raa_run + raa_wkt

        runs_b <- if (raa_run > 0.3) 4L else if (raa_run < -0.2) 0L else 1L
        is_wkt <- (waa < -0.02)

        deliv_list[[did]] <- data.frame(
          delivery_id = d_id, match_id = m$match_id, match_type = "T20",
          match_date = m$match_date, venue = m$venue, gender = "male",
          batting_team = tp$bat, bowling_team = tp$bowl, innings = tp$inn,
          over = (b - 1L) %/% 6L, ball = ((b - 1L) %% 6L) + 1L,
          batter_id = batter_id, bowler_id = bowler_id, non_striker_id = ns_id,
          runs_batter = runs_b, runs_total = runs_b, wides = 0L,
          is_wicket = is_wkt, fielder1_id = fielder_id, fielder1_is_sub = FALSE,
          total_runs = b * 2L, wickets_fallen = as.integer(is_wkt),
          stringsAsFactors = FALSE
        )
        raa_list[[did]] <- data.frame(
          delivery_id = d_id, match_id = m$match_id, match_date = m$match_date,
          innings_number = tp$inn, over_number = (b - 1L) %/% 6L,
          ball_number = ((b - 1L) %% 6L) + 1L, format = "T20", gender = "male",
          batter_id = batter_id, bowler_id = bowler_id,
          exp_runs = 1.2, exp_wicket = 0.05, actual_runs = runs_b,
          is_wicket = as.integer(is_wkt),
          raa_run = raa_run, waa = waa, raa_wicket = raa_wkt, raa = raa_tot,
          stringsAsFactors = FALSE
        )
      }
    }
  }

  deliv_df <- do.call(rbind, deliv_list)
  raa_df <- do.call(rbind, raa_list)

  if (add_future_rows) {
    # Massive future upset & extreme venue scores AFTER 2025-03-01
    fut_m <- data.frame(
      match_id = "m_future", match_type = "T20", match_date = as.Date("2025-06-15"),
      venue = "Wankhede Stadium", gender = "male", team_type = "international",
      team1 = "Australia", team2 = "India", balls_per_over = 6L,
      event_name = "Future Series", outcome_type = "normal",
      outcome_winner = "Australia", outcome_by_runs = 180L,
      outcome_by_wickets = NA_integer_, unified_margin = 180.0,
      stringsAsFactors = FALSE
    )
    matches_df <- rbind(matches_df, fut_m)

    fut_inn <- data.frame(
      match_id = "m_future", innings = 1L, batting_team = "Australia",
      bowling_team = "India", total_runs = 450L, total_wickets = 1L,
      total_overs = 20.0, is_super_over = FALSE, stringsAsFactors = FALSE
    )
    inn_df <- rbind(inn_df, fut_inn)

    fut_d <- deliv_df[1:10, ]
    fut_d$delivery_id <- paste0("fut_", seq_len(10))
    fut_d$match_id <- "m_future"
    fut_d$match_date <- as.Date("2025-06-15")
    fut_d$venue <- "Wankhede Stadium"
    fut_d$batting_team <- "Australia"
    fut_d$bowling_team <- "India"
    fut_d$runs_batter <- 6L
    fut_d$runs_total <- 6L
    deliv_df <- rbind(deliv_df, fut_d)

    fut_r <- raa_df[1:10, ]
    fut_r$delivery_id <- paste0("fut_", seq_len(10))
    fut_r$match_id <- "m_future"
    fut_r$match_date <- as.Date("2025-06-15")
    fut_r$raa_run <- 5.0
    fut_r$waa <- 0.05
    fut_r$raa_wicket <- 0.75
    fut_r$raa <- 5.75
    raa_df <- rbind(raa_df, fut_r)
  }

  DBI::dbWriteTable(con, DBI::Id(schema = "cricsheet", table = "matches"), matches_df, append = TRUE)
  DBI::dbWriteTable(con, DBI::Id(schema = "cricsheet", table = "match_innings"), inn_df, append = TRUE)
  DBI::dbWriteTable(con, DBI::Id(schema = "cricsheet", table = "deliveries"), deliv_df, append = TRUE)
  DBI::dbWriteTable(con, DBI::Id(schema = "main", table = "cricsheet_ball_raa"), raa_df, append = TRUE)
  con
}

.make_v3_player_details <- function() {
  data.frame(
    player_id = c("ind_p8", "ind_s9", "aus_p8", "aus_s9", "eng_p8", "eng_s9"),
    bowling_style = c("rf", "ob", "rfm", "lb", "lfm", "sla"),
    stringsAsFactors = FALSE
  )
}

# ============================================================================
# 1. TEAM TYPE CLASSIFICATION & TIER PRIORS (OPUS FINDING #1)
# ============================================================================

test_that("classify_cricket_team_type fixes domestic mislabelling and classifies all tiers", {
  # Ranji Trophy sides mislabelled as db_team_type='international' MUST be 'domestic'
  expect_equal(
    classify_cricket_team_type("Tamil Nadu", event_name = "Ranji Trophy",
                               match_type = "MDM", db_team_type = "international"),
    "domestic"
  )
  expect_equal(
    classify_cricket_team_type("Railways", event_name = "Ranji Trophy",
                               match_type = "MDM", db_team_type = "international"),
    "domestic"
  )
  expect_equal(
    classify_cricket_team_type("Tamil Nadu", db_team_type = "international"),
    "domestic"
  )

  # Domestic FC / List-A / provincial cups
  expect_equal(
    classify_cricket_team_type(
      c("New South Wales", "Yorkshire", "Canterbury", "Mountaineers", "Southern Vipers"),
      event_name = c("Sheffield Shield", "County Championship", "Plunket Shield",
                     "Logan Cup", "Rachael Heyhoe Flint Trophy"),
      db_team_type = rep("club", 5)
    ),
    rep("domestic", 5)
  )

  # Major franchise leagues
  expect_equal(
    classify_cricket_team_type(
      c("Mumbai Indians", "Perth Scorchers", "Lahore Qalandars", "Trinbago Knight Riders",
        "Sunrisers Eastern Cape", "MI Emirates", "Texas Super Kings", "Oval Invincibles",
        "Yorkshire", "Auckland Aces"),
      event_name = c("Indian Premier League", "Big Bash League", "Pakistan Super League",
                     "Caribbean Premier League", "SA20", "International League T20",
                     "Major League Cricket", "The Hundred Men's Competition",
                     "Vitality Blast", "Super Smash")
    ),
    rep("franchise", 10)
  )

  # True international national teams
  expect_equal(
    classify_cricket_team_type(
      c("India", "Australia", "England", "Nepal", "Scotland"),
      event_name = c("ICC Men's T20 World Cup", "Border-Gavaskar Trophy", "The Ashes",
                     "ICC Men's Cricket World Cup League 2", "ICC Men's T20 World Cup"),
      match_type = c("T20", "Test", "Test", "ODI", "T20"),
      db_team_type = rep("international", 5)
    ),
    rep("international", 5)
  )

  # Tier priors for Ridge BT
  priors <- get_cricket_team_tier_priors(
    c("India", "Australia", "Nepal", "Mumbai Indians", "Tamil Nadu"),
    team_types = c("international", "international", "international", "franchise", "domestic")
  )
  expect_equal(unname(priors["India"]),          0.45)
  expect_equal(unname(priors["Australia"]),      0.45)
  expect_equal(unname(priors["Nepal"]),         -0.45)
  expect_equal(unname(priors["Mumbai Indians"]), 0.00)
  expect_equal(unname(priors["Tamil Nadu"]),     0.00)
})


# ============================================================================
# 2. SEPARATED TEAM BATTING vs BOWLING RAA (OPUS FINDING #5)
# ============================================================================

test_that("calculate_team_ratings_v3 separates batting_team and bowling_team RAA (Opus Finding #5)", {
  con <- .make_v3_test_db(add_future_rows = FALSE)
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  # Create a crystal-clear asymmetric test:
  # Clear all rows and insert 1 match where:
  # - India bats vs Australia: batting RAA = +30 (India great batting, Australia poor bowling)
  # - Australia bats vs India: batting RAA = -25 (Australia poor batting, India great bowling)
  DBI::dbExecute(con, "DELETE FROM cricsheet.matches")
  DBI::dbExecute(con, "DELETE FROM cricsheet.deliveries")
  DBI::dbExecute(con, "DELETE FROM main.cricsheet_ball_raa")

  DBI::dbExecute(con, "
    INSERT INTO cricsheet.matches VALUES
      ('m_sep', 'T20', DATE '2025-03-01', 'Wankhede Stadium', 'male', 'international',
       'India', 'Australia', 6, 'Test Series', 'normal', 'India', 55, NULL, 55.0)
  ")

  # 10 balls India batting (raa = +3.0/ball => +30 total)
  # 10 balls Australia batting (raa = -2.5/ball => -25 total => India bowling = +25!)
  for (i in 1:10) {
    DBI::dbExecute(con, sprintf("
      INSERT INTO cricsheet.deliveries VALUES
        ('ib_%d', 'm_sep', 'T20', DATE '2025-03-01', 'Wankhede Stadium', 'male',
         'India', 'Australia', 1, 0, %d, 'ind_b1', 'aus_p1', 'ind_b2', 4, 4, 0, FALSE, NULL, FALSE, %d, 0),
        ('ab_%d', 'm_sep', 'T20', DATE '2025-03-01', 'Wankhede Stadium', 'male',
         'Australia', 'India', 2, 0, %d, 'aus_b1', 'ind_p1', 'aus_b2', 0, 0, 0, TRUE, NULL, FALSE, 0, %d)
    ", i, i, i * 4L, i, i, i))

    DBI::dbExecute(con, sprintf("
      INSERT INTO main.cricsheet_ball_raa VALUES
        ('ib_%d', 'm_sep', DATE '2025-03-01', 1, 0, %d, 'T20', 'male', 'ind_b1', 'aus_p1',
         1.0, 0.05, 4, 0, 2.5, 0.033333, 0.5, 3.0),
        ('ab_%d', 'm_sep', DATE '2025-03-01', 2, 0, %d, 'T20', 'male', 'aus_b1', 'ind_p1',
         1.0, 0.05, 0, 1, -1.5, -0.066667, -1.0, -2.5)
    ", i, i, i, i))
  }

  tr <- calculate_team_ratings_v3("t20", "male", conn = con, as_at = "2025-03-01")
  ind <- tr[team == "India"]
  aus <- tr[team == "Australia"]

  # India batting comes from batting_team == 'India' (+30 / (1 + 10) = +2.727)
  expect_equal(ind$team_bat_raa,  30 / 11, tolerance = 1e-6)
  # India bowling MUST come from bowling_team == 'India' (-(-25) / 11 = +2.273),
  # NOT from Australia's bowling during India's batting innings (which would be -30/11)!
  expect_equal(ind$team_bowl_raa, 25 / 11, tolerance = 1e-6)
  expect_gt(ind$team_bat_raa, 0)
  expect_gt(ind$team_bowl_raa, 0)

  # Australia batting = -25 / 11, Australia bowling = -30 / 11
  expect_equal(aus$team_bat_raa,  -25 / 11, tolerance = 1e-6)
  expect_equal(aus$team_bowl_raa, -30 / 11, tolerance = 1e-6)
  expect_lt(aus$team_bat_raa, 0)
  expect_lt(aus$team_bowl_raa, 0)
})


# ============================================================================
# 3. FULL 3-PILLAR RATING SCHEMA & EXPECTED XI BLEND
# ============================================================================

test_that("calculate_team_ratings_v3 produces full schema and blends Pillar 3 XI when >= 7 rated", {
  con <- .make_v3_test_db(add_future_rows = FALSE)
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  # Without player_ratings_v3: falls back cleanly to bt_runs
  tr_no_xi <- calculate_team_ratings_v3("t20", "male", conn = con, as_at = "2025-03-01")
  req_cols <- c(
    "team", "format", "gender", "team_type", "rank",
    "team_bouncer_rating", "bt_runs", "xi_rating", "xi_n_rated",
    "team_bat_raa", "team_bowl_raa",
    "bt_theta", "bt_se", "elo_equiv", "form_delta",
    "matches", "eff_matches", "win_pct_last10", "last_match", "as_at"
  )
  expect_true(all(req_cols %in% names(tr_no_xi)))
  expect_equal(tr_no_xi$rank, seq_len(nrow(tr_no_xi)))
  expect_equal(tr_no_xi$team[1], "India")
  expect_equal(tr_no_xi$team_bouncer_rating, tr_no_xi$bt_runs)
  expect_true(all(tr_no_xi$xi_n_rated == 0L))

  # With player_ratings_v3: 10 rated players for India (+2 each = +20 XI),
  # only 4 rated players for Australia (< 7 -> fallback to bt_runs)
  pr_df <- data.frame(
    player_id = c(
      paste0("ind_b", 1:7), "ind_p8", "ind_s9", "ind_f10",
      paste0("aus_b", 1:4)
    ),
    bouncer_rating  = c(rep(2.0, 10), rep(-1.5, 4)),
    batting_rating  = c(rep(1.2, 10), rep(-1.0, 4)),
    bowling_rating  = c(rep(0.6, 10), rep(-0.5, 4)),
    fielding_rating = c(rep(0.2, 10), rep( 0.0, 4)),
    stringsAsFactors = FALSE
  )

  tr_xi <- calculate_team_ratings_v3("t20", "male", conn = con, as_at = "2025-03-01",
                                     player_ratings_v3 = pr_df)
  ind <- tr_xi[team == "India"]
  aus <- tr_xi[team == "Australia"]

  expect_equal(ind$xi_n_rated, 10L)
  expect_equal(ind$xi_rating,  20.0, tolerance = 1e-9)
  expect_equal(ind$xi_bat,     12.0, tolerance = 1e-9)
  expect_equal(ind$xi_bowl,     6.0, tolerance = 1e-9)
  expect_equal(ind$xi_field,    2.0, tolerance = 1e-9)
  expect_equal(ind$team_bouncer_rating, 0.70 * ind$bt_runs + 0.30 * ind$xi_rating, tolerance = 1e-9)

  # Australia has only 4 rated (< 7), so team_bouncer_rating falls back to bt_runs
  expect_equal(aus$xi_n_rated, 4L)
  expect_equal(aus$team_bouncer_rating, aus$bt_runs, tolerance = 1e-9)
})


# ============================================================================
# 4. EXACT MATCHUP ANTISYMMETRY
# ============================================================================

test_that("predict_team_matchup_v3 satisfies exact antisymmetry to 1e-12", {
  con <- .make_v3_test_db(add_future_rows = FALSE)
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  tr <- calculate_team_ratings_v3("t20", "male", conn = con, as_at = "2025-03-01")

  # Home vs Away antisymmetry: P(A, B, home=1) + P(B, A, home=-1) == 1.0
  p_ab_h <- predict_team_matchup_v3("India", "Australia", tr, home_side = 1, format = "t20")$p_team1
  p_ba_a <- predict_team_matchup_v3("Australia", "India", tr, home_side = -1, format = "t20")$p_team1
  expect_equal(p_ab_h + p_ba_a, 1.0, tolerance = 1e-12)

  # Neutral antisymmetry: P(A, B, home=0) + P(B, A, home=0) == 1.0
  p_ab_n <- predict_team_matchup_v3("India", "England", tr, home_side = 0, format = "t20")$p_team1
  p_ba_n <- predict_team_matchup_v3("England", "India", tr, home_side = 0, format = "t20")$p_team1
  expect_equal(p_ab_n + p_ba_n, 1.0, tolerance = 1e-12)

  # Unseen team antisymmetry
  p_un1 <- predict_team_matchup_v3("India", "Unseen XI", tr, home_side = 1, format = "t20")$p_team1
  p_un2 <- predict_team_matchup_v3("Unseen XI", "India", tr, home_side = -1, format = "t20")$p_team1
  expect_equal(p_un1 + p_un2, 1.0, tolerance = 1e-12)
})


# ============================================================================
# 5. FORMAT-SPECIFIC VENUE PROFILES & UNKNOWN VENUE FALLBACK (OPUS FINDING #9)
# ============================================================================

test_that("get_venue_profile_or_default returns format-specific par (NEVER 160 in ODI/Test)", {
  odi_def <- get_venue_profile_or_default("Brand New Unknown Stadium", NULL, format = "odi", gender = "male")
  test_def <- get_venue_profile_or_default("Brand New Unknown Stadium", NULL, format = "test", gender = "male")
  t20_f_def <- get_venue_profile_or_default("Brand New Unknown Stadium", NULL, format = "t20", gender = "female")

  expect_gt(odi_def$par_score, 220)
  expect_gt(test_def$par_score, 260)
  expect_true(odi_def$par_score != 160)
  expect_true(test_def$par_score != 160)
  expect_lt(t20_f_def$par_score, 145)

  expect_equal(odi_def$run_factor, 0.0)
  expect_equal(odi_def$wicket_factor, 0.0)
  expect_equal(odi_def$pace_vs_spin_edge, 0.0)
  expect_equal(odi_def$chase_bias, 0.0)
  expect_true(is.na(test_def$chase_bias))
  expect_true(is.finite(test_def$draw_rate))
  expect_true(odi_def$is_default)
})

test_that("calculate_venue_profiles_v3 canonicalises aliases and detects pace vs spin & scoring", {
  con <- .make_v3_test_db(add_future_rows = FALSE)
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  vp <- calculate_venue_profiles_v3(
    "t20", "male", conn = con, as_at = "2025-03-01",
    prior_matches = 2, player_details = .make_v3_player_details()
  )

  # Aliases canonicalised: Wankhede Alias -> Wankhede Stadium, MCG Alias -> Melbourne Cricket Ground
  expect_false("Wankhede Alias" %in% vp$venue)
  expect_false("MCG Alias" %in% vp$venue)
  expect_equal(vp[venue == "Wankhede Stadium", matches], 2L)
  expect_equal(vp[venue == "Melbourne Cricket Ground", matches], 2L)

  # Scoring hierarchy: Wankhede > MCG > Chepauk
  expect_gt(vp[venue == "Wankhede Stadium", par_score], vp[venue == "Chepauk Stadium", par_score])
  expect_gt(vp[venue == "Wankhede Stadium", run_factor], 0)

  # Pace vs Spin edge: MCG (pace-friendly) > 0, Chepauk (spin-friendly) < 0
  expect_gt(vp[venue == "Melbourne Cricket Ground", pace_vs_spin_edge], 0)
  expect_lt(vp[venue == "Chepauk Stadium", pace_vs_spin_edge], 0)

  # Alias lookup in get_venue_profile_or_default resolves to canonical Wankhede row
  lk <- get_venue_profile_or_default("Wankhede Alias", vp, format = "t20", gender = "male", conn = con)
  expect_false(lk$is_default)
  expect_equal(lk$venue, "Wankhede Stadium")
  expect_equal(lk$par_score, vp[venue == "Wankhede Stadium", par_score])
})


# ============================================================================
# 6. STRICT as_at ZERO-LEAKAGE TEST
# ============================================================================

test_that("calculate_team_ratings_v3 and calculate_venue_profiles_v3 have zero as_at leakage", {
  con_clean <- .make_v3_test_db(add_future_rows = FALSE)
  con_fut   <- .make_v3_test_db(add_future_rows = TRUE)
  on.exit({
    DBI::dbDisconnect(con_clean, shutdown = TRUE)
    DBI::dbDisconnect(con_fut,   shutdown = TRUE)
  }, add = TRUE)

  cutoff <- as.Date("2025-03-01")
  pd <- .make_v3_player_details()

  tr_clean <- calculate_team_ratings_v3("t20", "male", conn = con_clean, as_at = cutoff)
  tr_fut   <- calculate_team_ratings_v3("t20", "male", conn = con_fut,   as_at = cutoff)
  expect_equal(tr_clean, tr_fut, tolerance = 1e-12)

  vp_clean <- calculate_venue_profiles_v3("t20", "male", conn = con_clean, as_at = cutoff, player_details = pd)
  vp_fut   <- calculate_venue_profiles_v3("t20", "male", conn = con_fut,   as_at = cutoff, player_details = pd)
  expect_equal(vp_clean, vp_fut, tolerance = 1e-12)
})


# ============================================================================
# 7. UPSTREAM CRICSHEET VENUE ALIAS & PREFIX DEDUPLICATION IN VENUE PROFILES
# ============================================================================

test_that("calculate_venue_profiles_v3 merges Cricsheet aliases/prefixes upstream and protects generic names", {
  con <- .make_v3_test_db(add_future_rows = FALSE)
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  # Replace venues with real Cricsheet duplicate pairs + protected generic ground:
  # m1/m2: Old Trafford + Old Trafford, Manchester -> should merge to Old Trafford, Manchester
  # m3/m4: Chittagong + Chattogram -> should merge to Zahur Ahmed Chowdhury Stadium, Chattogram
  # m5/m6: County Ground + County Ground, Bristol -> MUST STAY SEPARATE
  venue_updates <- list(
    m1 = "Old Trafford",
    m2 = "Old Trafford, Manchester",
    m3 = "Zahur Ahmed Chowdhury Stadium, Chittagong",
    m4 = "Zahur Ahmed Chowdhury Stadium, Chattogram",
    m5 = "County Ground",
    m6 = "County Ground, Bristol"
  )
  for (mid in names(venue_updates)) {
    DBI::dbExecute(con, "UPDATE cricsheet.matches SET venue = ? WHERE match_id = ?",
                   params = list(venue_updates[[mid]], mid))
    DBI::dbExecute(con, "UPDATE cricsheet.deliveries SET venue = ? WHERE match_id = ?",
                   params = list(venue_updates[[mid]], mid))
  }

  vp <- calculate_venue_profiles_v3(
    "t20", "male", conn = con, as_at = "2025-03-01",
    prior_matches = 2, player_details = .make_v3_player_details()
  )

  expect_equal(nrow(vp), 4L)
  expect_false("Old Trafford" %in% vp$venue)
  expect_false("Zahur Ahmed Chowdhury Stadium, Chittagong" %in% vp$venue)
  expect_equal(vp[venue == "Old Trafford, Manchester", matches], 2L)
  expect_equal(vp[venue == "Old Trafford, Manchester", balls], 80L)
  expect_equal(vp[venue == "Zahur Ahmed Chowdhury Stadium, Chattogram", matches], 2L)
  expect_equal(vp[venue == "Zahur Ahmed Chowdhury Stadium, Chattogram", balls], 80L)

  # Generic County Ground MUST NOT merge into County Ground, Bristol
  expect_equal(vp[venue == "County Ground", matches], 1L)
  expect_equal(vp[venue == "County Ground, Bristol", matches], 1L)

  # Lookups via get_venue_profile_or_default() resolve aliases even without conn
  lk_ot <- get_venue_profile_or_default("Old Trafford", vp, format = "t20", gender = "male")
  expect_false(lk_ot$is_default)
  expect_equal(lk_ot$venue, "Old Trafford, Manchester")

  lk_ch <- get_venue_profile_or_default("Zahur Ahmed Chowdhury Stadium, Chittagong", vp, format = "t20", gender = "male")
  expect_false(lk_ch$is_default)
  expect_equal(lk_ch$venue, "Zahur Ahmed Chowdhury Stadium, Chattogram")

  # Removing bare "County Ground" from vp: lookup of bare "County Ground" must NOT fall into Bristol
  vp_no_bare <- vp[venue != "County Ground"]
  lk_cg <- get_venue_profile_or_default("County Ground", vp_no_bare, format = "t20", gender = "male")
  expect_true(lk_cg$is_default)
  expect_equal(lk_cg$venue, "County Ground")
})

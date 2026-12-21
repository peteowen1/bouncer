# Regression tests for the full win probability audit fixes (in-match + pre-match + post-toss)

test_that(".test_wp_features() populates prior_declared_inn1..3 and handles follow-on ownership", {
  # Follow-on match: Team A (id=1) makes 500/8d (Inn 1), Team B (id=2) makes 200/10 (Inn 2)
  # and follows on to make 350/10 (Inn 3); Team A chases 51 in Inn 4 (currently 20/0).
  dt <- data.table::data.table(
    innings = c(3L, 4L),
    over_number = c(50, 10),
    ball_number = c(6, 0),
    overs_frac = c(50, 9),
    score = c(150L, 20L),
    wickets = c(3L, 0L),
    runs_1 = c(500, 500), runs_2 = c(200, 200), runs_3 = c(NA_real_, 350),
    wkts_1 = c(8, 8),     wkts_2 = c(10, 10),   wkts_3 = c(NA_real_, 10),
    overs_1 = c(130, 130), overs_2 = c(65, 65), overs_3 = c(NA_real_, 105),
    team_id_1 = c("1", "1"), team_id_2 = c("2", "2"),
    team_id_3 = c("2", "2"), team_id_4 = c("1", "1"),
    venue_avg = c(340, 340), venue_result_rate = c(0.65, 0.65)
  )
  f <- .test_wp_features(dt)

  # Declaration flags
  expect_equal(f$prior_declared_inn1, c(1L, 1L))
  expect_equal(f$prior_declared_inn2, c(0L, 0L))
  expect_equal(f$prior_declared_inn3, c(0L, 0L))

  # Follow-on Inn 3: Team 2 is batting (batting_is_team1 = 0), Team 1 leads by 500 - (200 + 150) = +150
  expect_equal(f$batting_is_team1[1], 0L)
  expect_equal(f$team1_lead[1], 150)

  # Follow-on Inn 4: Team 1 is batting (batting_is_team1 = 1), target = (200+350) - 500 + 1 = 51
  expect_equal(f$batting_is_team1[2], 1L)
  expect_equal(f$target[2], 51)
  expect_equal(f$runs_needed[2], 31)
  expect_equal(f$team1_lead[2], -30)
})

test_that("predict_win_probability() and batch enforce exact 2nd-innings terminal states", {
  models_dir <- "C:/dev/bouncerverse/bouncerdata/models"
  skip_if_not(file.exists(file.path(models_dir, "t20_stage2_results.rds")),
              "local T20 models unavailable")
  withr::local_options(bouncer.warn_momentum_impute = FALSE)
  m <- load_in_match_models("t20", models_path = models_dir)

  # Chase won (runs_needed <= 0) -> batting-first win_prob = 0
  won <- predict_win_probability(175, 4, 18.3, innings = 2, target = 175, format = "t20", models = m)
  expect_equal(won$win_prob, 0)

  # All out short -> batting-first win_prob = 1
  all_out <- predict_win_probability(160, 10, 18.2, innings = 2, target = 175, format = "t20", models = m)
  expect_equal(all_out$win_prob, 1)

  # Exact tie after 20 overs -> 0.5
  tied <- predict_win_probability(174, 7, 20.0, innings = 2, target = 175, format = "t20", models = m)
  expect_equal(tied$win_prob, 0.5)

  # Batch matches scalar on all three terminal states
  st <- data.frame(
    current_score = c(175, 160, 174),
    wickets = c(4, 10, 7),
    overs = c(18.3, 18.2, 20.0),
    innings = c(2L, 2L, 2L),
    target = c(175, 175, 175)
  )
  expect_equal(predict_win_probability_batch(st, format = "t20", models = m), c(0, 1, 0.5))
})

test_that("predict_test_win_probability() enforces terminal innings defeat & follow-on 4th-innings target", {
  models_dir <- "C:/dev/bouncerverse/bouncerdata/models"
  skip_if_not(file.exists(file.path(models_dir, "test_winprob_v3_results.rds")),
              "local Test v3 models unavailable")
  m <- load_in_match_models("test", models_path = models_dir)

  # Innings defeat: Team 2 bowled out in Inn 3 following on, still trailing by 60
  defeat <- predict_test_win_probability(
    current_score = 240, wickets = 10, overs = 80, innings = 3,
    match_state = list(
      batting_is_team1 = FALSE,
      completed_innings = list(
        list(runs = 500, wickets = 8, overs = 130, batting_is_team1 = TRUE),
        list(runs = 200, wickets = 10, overs = 65, batting_is_team1 = FALSE)
      )
    ),
    models = m
  )
  expect_equal(defeat$team1_win, 1)
  expect_equal(defeat$draw_prob, 0)
  expect_equal(defeat$team2_win, 0)

  # Follow-on Inn 4: Team 1 chasing 51 (currently 51/1 -> chase won!)
  chased <- predict_test_win_probability(
    current_score = 51, wickets = 1, overs = 12, innings = 4,
    match_state = list(
      batting_is_team1 = TRUE,
      completed_innings = list(
        list(runs = 500, wickets = 8, overs = 130, batting_is_team1 = TRUE),
        list(runs = 200, wickets = 10, overs = 65, batting_is_team1 = FALSE),
        list(runs = 350, wickets = 10, overs = 100, batting_is_team1 = FALSE)
      )
    ),
    models = m
  )
  expect_equal(chased$target, 51L)
  expect_equal(chased$team1_win, 1)
  expect_equal(chased$draw_prob, 0)
})

test_that("simulate_before_state() respects illegal deliveries and resets leaked terminal flags", {
  df <- data.frame(
    match_type = c("T20", "T20"),
    total_runs = c(175, 160),
    runs_total = c(6, 1),
    wickets_fallen = c(4L, 4L),
    is_wicket = c(FALSE, FALSE),
    wides = c(0L, 1L),
    noballs = c(0L, 0L),
    balls_bowled = c(118L, 110L),
    balls_remaining = c(2L, 10L),
    overs_completed = c(118 / 6, 110 / 6),
    overs_remaining = c(2 / 6, 10 / 6),
    current_run_rate = c(8.9, 8.7),
    target_runs = c(175, 175),
    runs_needed = c(0, 15),
    chase_completed = c(1L, 0L),
    chase_impossible = c(0L, 0L),
    stringsAsFactors = FALSE
  )
  before <- simulate_before_state(df)
  # Row 1 (legal winning six): balls_bowled rolled back by 1, chase_completed reset to 0!
  expect_equal(before$balls_bowled[1], 117L)
  expect_equal(before$balls_remaining[1], 3L)
  expect_equal(before$runs_needed[1], 6)
  expect_equal(before$chase_completed[1], 0L)
  # Row 2 (wide): legal ball count unchanged!
  expect_equal(before$balls_bowled[2], 110L)
  expect_equal(before$balls_remaining[2], 10L)
})

test_that("assign_delivery_credit() preserves batter credit on no-balls and zeroes wides", {
  d <- data.frame(
    wides = c(0L, 1L, 0L),
    noballs = c(0L, 0L, 1L),
    byes = c(0L, 0L, 0L),
    legbyes = c(0L, 0L, 0L)
  )
  cr <- assign_delivery_credit(d, c(0.10, 0.05, 0.12), "wpa")
  expect_equal(cr$batter_wpa, c(0.10, 0.00, 0.12))
  expect_equal(cr$bowler_wpa, c(-0.10, -0.05, -0.12))
})

test_that("detect_home_team() is antisymmetric on shared club grounds and normalizes international venues", {
  club_home <- c("A_club" = "Shere Bangla National Stadium", "B_club" = "Shere Bangla National Stadium")
  expect_equal(detect_home_team("A", "B", "A_club", "B_club", "Shere Bangla National Stadium", "club", club_home, character(0)), 0L)
  expect_equal(detect_home_team("B", "A", "B_club", "A_club", "Shere Bangla National Stadium", "club", club_home, character(0)), 0L)

  vc <- c("The Wanderers Stadium, Johannesburg" = "South Africa")
  expect_equal(detect_home_team("South Africa", "England", "sa", "eng", "the wanderers stadium, johannesburg", "international", character(0), vc), 1L)
})

test_that("get_venue_skill_fast() returns NA defaults so Test/ODI format defaults run", {
  empty_dt <- data.table::data.table(venue = character(0), match_date = as.Date(character(0)))
  res <- get_venue_skill_fast("Unknown Ground", as.Date("2026-12-01"), empty_dt)
  expect_true(is.na(res$boundary_rate))
  expect_true(is.na(res$dot_rate))
})

test_that("add_cricket_venue_dew_features() handles Women's toss_winner without flipping chasing_side", {
  df <- data.frame(
    match_id = "m1",
    match_date = as.Date("2026-12-01"),
    venue = "Wankhede Stadium, Mumbai",
    team1 = "India",
    team2 = "Australia",
    toss_winner = "India Women",
    toss_decision = "field",
    country = "India",
    stringsAsFactors = FALSE
  )
  out <- add_cricket_venue_dew_features(df)
  # India (team1) won toss and fielded -> team1 chases -> chasing_side = +1
  expect_equal(out$chasing_side, 1.0)
  expect_equal(out$toss_field_side, 1.0)
})

test_that("reprice_cricket_post_toss() works with base_innings_runs and update_predictions_post_toss() protects Test rows", {
  rp <- reprice_cricket_post_toss(
    p_team1_pre = 0.55,
    toss_winner = "team1",
    toss_decision = "field",
    format = "t20",
    base_innings_runs = 165
  )
  expect_true(is.finite(rp$p_team1))
  expect_false(is.null(rp$innings_totals))

  test_preds <- data.frame(
    match_id = "1528713",
    format = "test",
    team1 = "Australia",
    team2 = "New Zealand",
    team1_win_prob = 0.65,
    draw_prob = 0.12,
    team2_win_prob = 0.23,
    stringsAsFactors = FALSE
  )
  out <- update_predictions_post_toss(test_preds, live_info = list())
  expect_equal(out$prob_team1_post_toss, 0.65)
  expect_equal(out$prob_team2_post_toss, 0.23)
  expect_equal(out$post_toss_shift_pp, 0)
})

test_that("predict_fixture_probs() is exactly orientation-symmetric on real ODI XGBoost models", {
  models_dir <- "C:/dev/bouncerverse/bouncerdata/models"
  odi_mod_path <- file.path(models_dir, "odi_prediction_model.ubj")
  odi_mrg_path <- file.path(models_dir, "odi_margin_model.ubj")
  odi_feat_path <- file.path(models_dir, "odi_prediction_features.rds")
  skip_if_not(all(file.exists(odi_mod_path, odi_mrg_path, odi_feat_path)),
              "local ODI models unavailable")

  mod <- xgboost::xgb.load(odi_mod_path)
  mrg <- xgboost::xgb.load(odi_mrg_path)
  f_raw <- readRDS(odi_feat_path)
  f_tbl <- if (is.list(f_raw) && !is.data.frame(f_raw)) (f_raw$test %||% f_raw$features %||% f_raw$data) else f_raw
  sub <- utils::tail(as.data.frame(f_tbl), 10)
  sub$toss_winner <- NA_character_
  sub$toss_decision <- NA_character_
  sub$team1_won_toss <- 0L
  sub$toss_elect_bat <- 0L

  # Build swapped orientation frame
  rev <- sub
  swap_cols <- list(
    c("team1", "team2"), c("team1_elo_result", "team2_elo_result"),
    c("team1_elo_roster", "team2_elo_roster"),
    c("team1_form_last5", "team2_form_last5"),
    c("team1_bat_scoring_avg", "team2_bat_scoring_avg"),
    c("team1_bat_scoring_top5", "team2_bat_scoring_top5"),
    c("team1_bat_survival_avg", "team2_bat_survival_avg"),
    c("team1_bowl_economy_avg", "team2_bowl_economy_avg"),
    c("team1_bowl_economy_top5", "team2_bowl_economy_top5"),
    c("team1_bowl_strike_avg", "team2_bowl_strike_avg"),
    c("team1_team_runs_skill", "team2_team_runs_skill"),
    c("team1_team_wicket_skill", "team2_team_wicket_skill")
  )
  for (pr in swap_cols) {
    if (all(pr %in% names(rev))) {
      tmp <- rev[[pr[1]]]; rev[[pr[1]]] <- rev[[pr[2]]]; rev[[pr[2]]] <- tmp
    }
  }
  if (all(c("team1_h2h_wins", "team1_h2h_total") %in% names(rev))) {
    rev$team1_h2h_wins <- rev$team1_h2h_total - rev$team1_h2h_wins
  }
  if ("home_side" %in% names(rev)) rev$home_side <- -rev$home_side

  p_ab <- predict_fixture_probs(sub, mod, mrg, mirror = TRUE)
  p_ba <- predict_fixture_probs(rev, mod, mrg, mirror = TRUE)
  max_asym <- max(abs(p_ab$team1_win_prob + p_ba$team1_win_prob - 1))
  expect_lt(max_asym, 1e-10)
})

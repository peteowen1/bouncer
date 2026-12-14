# Regression tests for the 3 in-match WP & knockout bugs:
#   1. Broken is_knockout (event_match_number is INTEGER in DuckDB -> 0 matches flagged)
#   2. Hardcoded TEST_SEASONS leaking 2025/26, 2026, 2026/27+ into training
#   3. Innings-1 silent fallback to logistic heuristic (7/36 features missing)
#      plus gender bias & Men's T20 chasing drift calibration.

test_that("classify_match_outcomes() detects knockouts from title/stage when event_match_number is INTEGER", {
  df <- data.frame(
    match_id = c("1", "2", "3", "4", "5", "6"),
    outcome_type = c("result", "result", "result", "result", "tie", "no result"),
    outcome_method = c(NA, "D/L", NA, NA, "Super Over", NA),
    outcome_winner = c("A", "B", "A", "B", "A", NA),
    event_match_number = c(74L, 12L, 71L, 72L, 45L, 10L),
    event_group = c(NA_character_, "Group A", NA_character_, NA_character_, "Playoff", "Group B"),
    event_name = c("Indian Premier League", "ICC Men's T20 World Cup Qualifier",
                   "Indian Premier League", "ICC Men's T20 World Cup",
                   "Vitality Blast", "Big Bash League"),
    title = c("Final", "12th Match, Group A", "Qualifier 1", "2nd Semi-Final", "Match 45", "10th Match"),
    stringsAsFactors = FALSE
  )

  out <- classify_match_outcomes(df)
  expect_equal(out$is_knockout, c(TRUE, FALSE, TRUE, TRUE, TRUE, FALSE))
  expect_equal(out$is_dls_match, c(FALSE, TRUE, FALSE, FALSE, FALSE, FALSE))
  expect_equal(out$is_super_over, c(FALSE, FALSE, FALSE, FALSE, TRUE, FALSE))
  expect_equal(out$is_no_result, c(FALSE, FALSE, FALSE, FALSE, FALSE, TRUE))
})

test_that("classify_match_outcomes() works when optional title/event_stage columns are absent", {
  df <- data.frame(
    outcome_type = c("result", "result"),
    outcome_method = c(NA, NA),
    outcome_winner = c("A", "B"),
    event_match_number = c("Final", "14"),
    event_group = c(NA_character_, "B"),
    stringsAsFactors = FALSE
  )
  out <- classify_match_outcomes(df)
  expect_equal(out$is_knockout, c(TRUE, FALSE))
})

test_that("detect_knockout_match() checks title and event_stage in addition to event_match_number/group", {
  expect_true(detect_knockout_match(74L, NA, title = "Final"))
  expect_true(detect_knockout_match(71L, NA, title = "Eliminator"))
  expect_true(detect_knockout_match(30L, NA, event_stage = "Semi-Final"))
  expect_false(detect_knockout_match(12L, "Group A", title = "12th Match, Group A"))
})

test_that("is_test_season() holds out 2023/24, 2024, 2025/26, 2026, 2026/27 and all future seasons", {
  seasons <- c("2019", "2022/23", "2023", "2023/24", "2024", "2024/25",
               "2025", "2025/26", "2026", "2026/27", "2029/30", NA_character_, NA_character_)
  dates <- as.Date(c("2019-05-01", "2023-02-01", "2023-06-01", "2024-01-15",
                     "2024-05-01", "2025-01-10", "2025-05-01", "2026-01-10",
                     "2026-05-01", "2026-11-15", "2030-01-01", "2023-11-01", "2026-03-01"))

  got <- is_test_season(seasons, match_date = dates, cutoff_year = 2024L)
  expect_equal(got, c(FALSE, FALSE, FALSE, TRUE, TRUE, TRUE,
                      TRUE, TRUE, TRUE, TRUE, TRUE, FALSE, TRUE))
})

test_that(".add_innings1_derived_features() populates all 8 innings-1 features cleanly", {
  df <- data.frame(
    total_runs = 85,
    balls_bowled = 60,
    projected_final_score = 172,
    venue_avg_first_innings = 160,
    venue_avg_score = 168,
    venue_chase_success_rate = 0.52
  )
  out_t20 <- .add_innings1_derived_features(df, format = "t20")
  expect_equal(out_t20$baseline_projected_score, 160)
  expect_equal(out_t20$projected_vs_baseline, 12)
  expect_equal(out_t20$projected_vs_baseline_pct, 12 / 160)
  expect_equal(out_t20$innings_progress, 0.5)
  expect_equal(out_t20$current_vs_projected, 85 - 172 * 0.5)
  expect_equal(out_t20$projected_run_rate, 172 / 20)
  expect_equal(out_t20$venue_favors_batting, 1L)
  expect_equal(out_t20$venue_favors_chasing, 1L)

  # Newly trained ODI model config uses format-aware 300/50/265
  out_odi_new <- .add_innings1_derived_features(
    data.frame(total_runs = 130, balls_bowled = 150, projected_final_score = 275,
               venue_avg_first_innings = 260, venue_avg_score = 260,
               venue_chase_success_rate = 0.45),
    format = "odi",
    innings1_config = list(max_balls = 300, max_overs = 50, venue_batting_threshold = 265)
  )
  expect_equal(out_odi_new$innings_progress, 0.5)
  expect_equal(out_odi_new$projected_run_rate, 275 / 50)
  expect_equal(out_odi_new$venue_favors_batting, 0L)
})

test_that(".apply_wp_logit_calibration() shifts male/female interior probs and preserves boundaries", {
  cal <- list(male = 0.10, female = -0.15)
  probs <- c(0.0, 0.5, 0.5, 1.0, NA_real_)
  gm <- c(1L, 1L, 0L, 0L, 1L)
  out <- .apply_wp_logit_calibration(probs, gm, cal)

  expect_equal(out[1], 0.0)
  expect_equal(out[2], stats::plogis(0.10), tolerance = 1e-8)
  expect_equal(out[3], stats::plogis(-0.15), tolerance = 1e-8)
  expect_equal(out[4], 1.0)
  expect_true(is.na(out[5]))
})

test_that("REGRESSION: innings1 model actually executes (no silent fallback) and matches batch-vs-scalar parity", {
  models_dir <- "C:/dev/bouncerverse/bouncerdata/models"
  skip_if_not(file.exists(file.path(models_dir, "t20_innings1_results.rds")),
              "local T20 models unavailable")
  withr::local_options(bouncer.warn_momentum_impute = FALSE)

  m <- load_in_match_models("t20", models_path = models_dir, force_reload = TRUE)
  res_m <- predict_win_probability(80, 2, 10.0, innings = 1, format = "t20",
                                   models = m, gender = "male", is_knockout = 1L)
  res_f <- predict_win_probability(60, 2, 10.0, innings = 1, format = "t20",
                                   models = m, gender = "female", is_knockout = 0L)

  expect_identical(res_m$method, "model")
  expect_identical(res_f$method, "model")

  # Confirm it did NOT silently fall back to the logistic heuristic 1/(1+exp(-(proj-160)/40))
  heur_m <- pmax(0.05, pmin(0.95, 1 / (1 + exp(-(res_m$projected_score - 160) / 40))))
  heur_f <- pmax(0.05, pmin(0.95, 1 / (1 + exp(-(res_f$projected_score - 160) / 40))))
  expect_gt(abs(res_m$win_prob - heur_m), 1e-4)
  expect_gt(abs(res_f$win_prob - heur_f), 1e-4)

  # Batch-vs-scalar parity across gender, innings, and knockout flags
  st <- data.frame(
    current_score = c(80, 60, 100, 85),
    wickets       = c(2, 2, 3, 4),
    overs         = c(10.0, 10.0, 12.2, 14.1),
    innings       = c(1L, 1L, 2L, 2L),
    target        = c(NA, NA, 175, 135),
    gender_male   = c(1L, 0L, 1L, 0L),
    is_knockout   = c(1L, 0L, 1L, 0L)
  )
  batched <- predict_win_probability_batch(st, format = "t20", models = m)
  scalar <- vapply(seq_len(nrow(st)), function(i) {
    predict_win_probability(
      current_score = st$current_score[i],
      wickets = st$wickets[i],
      overs = st$overs[i],
      innings = st$innings[i],
      target = if (st$innings[i] == 2L) st$target[i] else NULL,
      format = "t20",
      models = m,
      gender = if (st$gender_male[i] == 1L) "male" else "female",
      is_knockout = st$is_knockout[i]
    )$win_prob
  }, numeric(1))

  expect_equal(batched, scalar, tolerance = 1e-8)
})

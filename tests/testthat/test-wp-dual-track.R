# Unit tests for Dual-Track Win Probability (wp_neutral + wp_full)

test_that("elo_diff_to_pre_match_wp() is symmetric, monotone, and format-aware", {
  # Exact neutrality at elo_diff == 0
  expect_equal(elo_diff_to_pre_match_wp(0, "t20"), 0.5)
  expect_equal(elo_diff_to_pre_match_wp(0, "odi"), 0.5)
  expect_equal(elo_diff_to_pre_match_wp(0, "test"), 0.5)

  # Exact antisymmetry: f(-d) + f(d) == 1
  diffs <- c(-300, -100, -25, 25, 100, 300)
  for (fmt in c("t20", "odi", "test")) {
    p_pos <- elo_diff_to_pre_match_wp(diffs, fmt)
    p_neg <- elo_diff_to_pre_match_wp(-diffs, fmt)
    expect_equal(p_pos + p_neg, rep(1.0, length(diffs)), tolerance = 1e-12)
    expect_true(all(diff(p_pos) > 0))
  }

  # Standard 400 override recovers exact 1 / (1 + 10^(-d/400))
  expect_equal(elo_diff_to_pre_match_wp(400, "t20", elo_divisor = 400), 10 / 11, tolerance = 1e-12)
  # NA preserved
  expect_true(is.na(elo_diff_to_pre_match_wp(NA_real_, "t20")))
  # Invalid divisor aborts
  expect_error(elo_diff_to_pre_match_wp(100, "t20", elo_divisor = 0))
  expect_error(elo_diff_to_pre_match_wp(100, "t20", elo_divisor = -10))
})

test_that("wp_match_resource_remaining() is continuous across innings break and bounded [0, 1]", {
  # Ball 0 -> 1.0, end of Inn 1 -> 0.5, start of Inn 2 -> 0.5, end of Inn 2 -> 0.0
  r_t20 <- wp_match_resource_remaining(
    innings = c(1L, 1L, 1L, 2L, 2L, 2L),
    overs   = c(0.0, 20.0, 10.0, 0.0, 20.0, 12.0),
    wickets = c(0L, 6L, 10L, 0L, 4L, 10L),
    format  = "t20"
  )
  expect_equal(r_t20[1], 1.0, tolerance = 1e-12)
  expect_equal(r_t20[2], 0.5, tolerance = 1e-12)
  expect_equal(r_t20[3], 0.5, tolerance = 1e-12)
  expect_equal(r_t20[4], 0.5, tolerance = 1e-12)
  expect_equal(r_t20[5], 0.0, tolerance = 1e-12)
  expect_equal(r_t20[6], 0.0, tolerance = 1e-12)

  # Strictly decreasing as overs advance in both innings (T20 & ODI)
  r_seq_1 <- wp_match_resource_remaining(
    innings = rep(1L, 5), overs = c(0, 5, 10, 15, 20), wickets = rep(0L, 5), format = "t20"
  )
  r_seq_2 <- wp_match_resource_remaining(
    innings = rep(2L, 5), overs = c(0, 5, 10, 15, 20), wickets = rep(0L, 5), format = "t20"
  )
  expect_true(all(diff(r_seq_1) < 0))
  expect_true(all(diff(r_seq_2) < 0))

  # ODI scale (50 overs)
  r_odi <- wp_match_resource_remaining(
    innings = c(1L, 1L, 2L, 2L), overs = c(0, 50, 0, 50), wickets = c(0, 5, 0, 5), format = "odi"
  )
  expect_equal(r_odi, c(1.0, 0.5, 0.5, 0.0), tolerance = 1e-12)
})

test_that("compute_wp_full() obeys neutrality, antisymmetry, damping, and zero endgame distortion", {
  # 1. Exact neutrality: pre_match_wp == 0.5 (or elo_diff == 0 or NULL) -> wp_full == wp_neutral
  wp_n <- c(0.20, 0.50, 0.78, 0.92)
  inn  <- c(1L,   1L,   2L,   2L)
  ovs  <- c(2.0,  12.0, 4.0,  18.0)
  wkts <- c(1L,   3L,   1L,   6L)

  expect_equal(compute_wp_full(wp_n, inn, pre_match_wp = 0.5, overs = ovs, wickets = wkts, format = "t20"),
               wp_n, tolerance = 1e-12)
  expect_equal(compute_wp_full(wp_n, inn, elo_diff = 0, overs = ovs, wickets = wkts, format = "t20"),
               wp_n, tolerance = 1e-12)
  expect_equal(compute_wp_full(wp_n, inn, overs = ovs, wickets = wkts, format = "t20"),
               wp_n, tolerance = 1e-12)

  # 2. Ball 0 with neutral scoreboard 0.50 recovers pre_match_wp exactly (prior_scale = 1)
  expect_equal(
    compute_wp_full(0.50, innings = 1L, pre_match_wp = 0.72, overs = 0.0, wickets = 0L, format = "t20"),
    0.72, tolerance = 1e-12
  )

  # 3. Antisymmetry under team swap (wp_neutral -> 1 - wp_neutral, pre_match_wp -> 1 - pre_match_wp)
  p_a <- compute_wp_full(0.62, innings = 1L, pre_match_wp = 0.70, overs = 8.0, wickets = 2L, format = "t20")
  p_b <- compute_wp_full(0.38, innings = 1L, pre_match_wp = 0.30, overs = 8.0, wickets = 2L, format = "t20")
  expect_equal(p_a + p_b, 1.0, tolerance = 1e-12)

  # 4. Smooth damping: for identical wp_neutral = 0.50 and pre_match_wp = 0.75,
  #    shift decreases strictly from Inn 1 PP -> Inn 1 Death -> Inn 2 PP -> Inn 2 Death -> terminal
  p_path <- compute_wp_full(
    wp_neutral   = rep(0.50, 5),
    innings      = c(1L,  1L,   2L,   2L,   2L),
    pre_match_wp = 0.75,
    overs        = c(0.0, 16.0, 4.0,  18.0, 20.0),
    wickets      = c(0L,  5L,   1L,   7L,   8L),
    format       = "t20"
  )
  expect_true(all(diff(p_path) < 0))
  expect_equal(p_path[1], 0.75, tolerance = 1e-12)
  expect_equal(p_path[5], 0.50, tolerance = 1e-12)  # balls exhausted in Inn 2 -> zero shift

  # 5. Exact terminal preservation (zero endgame distortion)
  p_term <- compute_wp_full(
    wp_neutral   = c(0.0, 1.0, 0.42, 0.88),
    innings      = c(2L,  2L,  2L,   2L),
    pre_match_wp = 0.85,
    overs        = c(18.3, 19.2, 19.4, 17.0),
    wickets      = c(4L,   10L,  10L,  5L),
    runs_needed  = c(0,    12,   5,    0),
    format       = "t20"
  )
  expect_equal(p_term, c(0.0, 1.0, 0.42, 0.88), tolerance = 1e-12)
})

test_that("add_wp_full_column() preserves wp_neutral and appends calibrated wp_full columns", {
  wp_dt <- data.table::data.table(
    match_id        = c("m1", "m1", "m1", "m2"),
    innings_number  = c(1L,   1L,   2L,   2L),
    over_number     = c(0L,   19L,  18L,  10L),
    ball_number     = c(1L,   6L,   6L,   3L),
    wickets_fallen  = c(0L,   6L,   7L,   3L),
    is_wicket       = c(0L,   0L,   1L,   0L),
    win_prob_before = c(0.50, 0.55, 0.60, 0.45),
    win_prob_after  = c(0.51, 0.56, 0.72, 0.44),
    delta_wp        = c(0.01, 0.01, 0.12, -0.01)
  )
  pm_dt <- data.table::data.table(
    match_id     = c("m1", "m2"),
    pre_match_wp = c(0.75, 0.50)
  )

  res <- add_wp_full_column(wp_dt, pre_match_dt = pm_dt, format = "t20")

  # Existing neutral columns untouched
  expect_equal(res$win_prob_before, wp_dt$win_prob_before)
  expect_equal(res$win_prob_after,  wp_dt$win_prob_after)
  expect_equal(res$wp_neutral_after, wp_dt$win_prob_after)

  # Strong favourite m1 gets large boost in Inn 1 ball 1, smaller boost in Inn 2 over 19
  expect_gt(res$wp_full_after[1] - res$wp_neutral_after[1], 0.18)
  expect_lt(res$wp_full_after[3] - res$wp_neutral_after[3], 0.08)
  expect_gt(res$wp_full_after[3] - res$wp_neutral_after[3], 0.00)

  # Even matchup m2 (pre_match_wp == 0.50) has exact parity wp_full == wp_neutral
  expect_equal(res$wp_full_before[4], res$wp_neutral_before[4], tolerance = 1e-12)
  expect_equal(res$wp_full_after[4],  res$wp_neutral_after[4],  tolerance = 1e-12)
  expect_equal(res$delta_wp_full[4],  wp_dt$delta_wp[4],        tolerance = 1e-12)
})

test_that("predict_win_probability_dual_track() integrates cleanly with local T20 models", {
  models_dir <- "C:/dev/bouncerverse/bouncerdata/models"
  skip_if_not(file.exists(file.path(models_dir, "t20_stage2_results.rds")),
              "local T20 models unavailable")
  withr::local_options(bouncer.warn_momentum_impute = FALSE)
  m <- load_in_match_models("t20", models_path = models_dir)

  # Without pre-match prior -> wp_full == wp_neutral == predict_win_probability()$win_prob
  base <- predict_win_probability(48, 1, 6.0, innings = 1, format = "t20", models = m)
  dt_null <- predict_win_probability_dual_track(48, 1, 6.0, innings = 1, format = "t20", models = m)
  expect_equal(dt_null$wp_neutral, base$win_prob, tolerance = 1e-12)
  expect_equal(dt_null$wp_full, base$win_prob, tolerance = 1e-12)

  # With strong favourite pre_match_wp = 0.78 -> wp_full > wp_neutral in Inn 1 PP
  dt_fav <- predict_win_probability_dual_track(
    48, 1, 6.0, innings = 1, format = "t20", pre_match_wp = 0.78, models = m
  )
  expect_equal(dt_fav$wp_neutral, base$win_prob, tolerance = 1e-12)
  expect_gt(dt_fav$wp_full, dt_fav$wp_neutral + 0.15)

  # Terminal chase won -> wp_full == wp_neutral == 0 even with strong batting-first pre_match_wp
  dt_done <- predict_win_probability_dual_track(
    175, 4, 18.3, innings = 2, target = 175, format = "t20", pre_match_wp = 0.85, models = m
  )
  expect_equal(dt_done$wp_neutral, 0)
  expect_equal(dt_done$wp_full, 0)
})

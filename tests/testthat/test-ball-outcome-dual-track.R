# Unit tests for Dual-Track Cricket Ball-Outcome Model & Impact Ratings

make_synth_ball_data <- function(n_matches = 24L, format = "t20", seed = 123L) {
  set.seed(seed)
  max_ov <- if (format == "t20") 20L else 50L
  batters <- paste0("bat_", seq_len(12L))
  bowlers <- paste0("bwl_", seq_len(8L))
  # Make bat_1..3 strong hitters, bat_10..12 weak; bwl_1..2 elite spin, bwl_3..4 elite pace
  bat_true <- c(0.45, 0.35, 0.25, rep(0.0, 6L), -0.25, -0.35, -0.45)
  names(bat_true) <- batters
  bwl_true <- c(-0.35, -0.25, -0.30, -0.20, 0.0, 0.0, 0.25, 0.35)
  names(bwl_true) <- bowlers
  is_spin_true <- c(TRUE, TRUE, FALSE, FALSE, TRUE, FALSE, TRUE, FALSE)
  names(is_spin_true) <- bowlers

  dates <- as.Date("2023-01-01") + seq_len(n_matches) * 14L
  rows <- vector("list", n_matches)
  for (m in seq_len(n_matches)) {
    n_b <- 48L
    ovs <- sample(0:(max_ov - 1L), n_b, replace = TRUE)
    bls <- rep(1:6, length.out = n_b)
    inns <- rep(c(1L, 2L), each = n_b / 2L)
    bi <- sample(batters, n_b, replace = TRUE)
    wi <- sample(bowlers, n_b, replace = TRUE)
    # Assign overs consistent with spin/pace signatures
    ovs[is_spin_true[wi]] <- sample(if (format == "t20") 6:14 else 11:39, sum(is_spin_true[wi]), replace = TRUE)
    ovs[!is_spin_true[wi]] <- sample(c(0L, 1L, max_ov - 2L, max_ov - 1L), sum(!is_spin_true[wi]), replace = TRUE)

    base_r <- ifelse(ovs >= max_ov - 5L, 1.5, 1.1)
    mu_r <- pmax(0.2, pmin(3.5, base_r + bat_true[bi] + bwl_true[wi]))
    rb <- pmin(6L, stats::rpois(n_b, lambda = mu_r))
    rb[rb == 5L] <- 4L
    p_w <- stats::plogis(-2.8 - 0.8 * bat_true[bi] - 1.2 * bwl_true[wi])
    iw <- as.integer(stats::rbinom(n_b, 1L, p_w))
    wk_kind <- ifelse(iw == 1L & is_spin_true[wi] & stats::runif(n_b) < 0.35, "stumped",
                      ifelse(iw == 1L, "caught", NA_character_))

    # Compute post-delivery cumulative totals per innings (mirroring raw Cricsheet)
    tr_v <- integer(n_b); wf_v <- integer(n_b)
    for (inn_i in 1:2) {
      idx <- which(inns == inn_i)
      tr_v[idx] <- cumsum(rb[idx])
      wf_v[idx] <- pmin(10L, cumsum(iw[idx]))
    }

    rows[[m]] <- data.table::data.table(
      delivery_id   = sprintf("m%03d_%d_%03d_%02d_%d", m, inns, ovs, bls, seq_len(n_b)),
      match_id      = sprintf("m%03d", m),
      match_date    = dates[m],
      innings       = inns,
      over          = ovs,
      ball          = bls,
      gender        = if (m %% 4L == 0L) "female" else "male",
      team_type     = if (m %% 2L == 0L) "club" else "international",
      batting_team  = ifelse(inns == 1L, "TeamA", "TeamB"),
      bowling_team  = ifelse(inns == 1L, "TeamB", "TeamA"),
      batter_id     = bi,
      bowler_id     = wi,
      runs_batter   = rb,
      runs_extras   = 0L,
      is_wicket     = iw,
      wicket_kind   = wk_kind,
      wides         = 0L,
      noballs       = as.integer(!is_spin_true[wi] & stats::runif(n_b) < 0.04),
      total_runs    = tr_v,
      wickets_fallen = wf_v,
      bowling_score = ifelse(inns == 2L, max(tr_v[inns == 1L]), 0L),
      is_knockout   = as.integer(m %% 6L == 0L),
      event_tier    = if (m %% 3L == 0L) 1 else 2,
      is_free_hit   = FALSE,
      league_avg_runs   = if (format == "t20") 1.25 else 0.85,
      league_avg_wicket = if (format == "t20") 0.052 else 0.028
    )
  }
  data.table::rbindlist(rows)
}

test_that("prepare_ball_dual_track_features() enforces pre-delivery state and player-blind Track A", {
  raw <- data.table::data.table(
    match_id       = c("m1", "m1", "m1", "m1"),
    match_date     = as.Date("2025-05-01"),
    innings        = c(1L, 1L, 2L, 2L),
    over           = c(0L, 18L, 5L, 19L),
    ball           = c(1L, 6L, 3L, 6L),
    runs_batter    = c(4L, 0L, 6L, 1L),
    runs_extras    = c(0L, 0L, 0L, 0L),
    total_runs     = c(4L, 160L, 50L, 175L),
    is_wicket      = c(0L, 1L, 0L, 1L),
    wickets_fallen = c(0L, 5L, 1L, 8L),
    bowling_score  = c(0L, 0L, 180L, 180L),
    gender         = "male",
    team_type      = "international",
    batter_id      = c("b1", "b2", "b3", "b4"),
    bowler_id      = c("w1", "w2", "w3", "w4")
  )

  prep <- prepare_ball_dual_track_features(raw, format = "t20")
  # Strictly pre-delivery scores & wickets
  expect_equal(prep$batting_score_pre, c(0, 160, 44, 174))
  expect_equal(prep$wickets_pre, c(0L, 4L, 1L, 7L))
  expect_equal(prep$wickets_in_hand, c(10L, 6L, 9L, 3L))
  expect_equal(prep$phase, c("powerplay", "death", "powerplay", "death"))
  # RRR pressure strictly 0 in Inn 1 and positive in Inn 2
  expect_equal(prep$rrr_pressure[1:2], c(0, 0))
  expect_true(all(prep$rrr_pressure[3:4] > 0))

  # ODI phase boundaries
  prep_odi <- prepare_ball_dual_track_features(
    data.table::copy(raw)[, over := c(0L, 9L, 10L, 45L)],
    format = "odi"
  )
  expect_equal(prep_odi$phase, c("powerplay", "powerplay", "middle", "death"))

  # Track A column list must contain ZERO player or team identity features
  expect_false(any(grepl("batter|bowler|player|team", bouncer:::.DUAL_TRACK_A_COLS)))
})

test_that("compute_causal_ball_skill_state() has zero same-day or future leakage", {
  dt1 <- prepare_ball_dual_track_features(make_synth_ball_data(12L, "t20", seed = 7L), format = "t20")
  xr <- rep(1.25, nrow(dt1))
  xw <- rep(0.052, nrow(dt1))

  sk1 <- compute_causal_ball_skill_state(dt1, xruns_geo = xr, xwkt_geo = xw, format = "t20")

  # Perturb ALL outcomes on and after the 8th match date; earlier & same-day match 8 skills must be bit-identical!
  cutoff_d <- sort(unique(dt1$match_date))[8L]
  dt2 <- data.table::copy(dt1)
  dt2[match_date >= cutoff_d, `:=`(runs_batter = 6L, is_wicket = 1L)]
  sk2 <- compute_causal_ball_skill_state(dt2, xruns_geo = xr, xwkt_geo = xw, format = "t20")

  idx_check <- which(dt1$match_date <= cutoff_d)
  for (cc in c("bat_runs_skill", "bat_wkt_skill", "bwl_runs_skill", "bwl_wkt_skill",
               "bat_phase_runs_skill", "bwl_phase_runs_skill", "bat_vs_pace_runs",
               "bat_vs_spin_runs", "bowler_spin_prob", "cold_prior_runs")) {
    expect_equal(sk1[[cc]][idx_check], sk2[[cc]][idx_check], tolerance = 1e-12,
                 info = paste("Leak detected in column:", cc))
  }

  # Match 1 (debutants with zero prior history) has bat_eff_balls == 0 and bwl_eff_balls == 0
  idx_first <- which(dt1$match_date == min(dt1$match_date))
  expect_true(all(sk1$bat_eff_balls[idx_first] == 0))
  expect_true(all(sk1$bwl_eff_balls[idx_first] == 0))
})

test_that("fit_ball_outcome_dual_track() and predict_ball_outcome_dual_track() obey player-blind Track A & bounded Track B", {
  dt <- make_synth_ball_data(28L, "t20", seed = 42L)
  tr <- dt[match_date < as.Date("2023-10-01")]
  te <- dt[match_date >= as.Date("2023-10-01")]

  fit <- fit_ball_outcome_dual_track(
    train_dt = tr, format = "t20", oof_start_year = 2023L,
    nrounds_a = 25L, nrounds_b = 20L, nthread = 2L, seed = 42L
  )
  expect_s3_class(fit, "ball_outcome_dual_track")

  # Prepare history with OOF Track A from training fit
  tr_prep <- prepare_ball_dual_track_features(tr, format = "t20")
  tr_prep[, `:=`(xruns_geo = fit$oof_xruns_geo, xwkt_geo = fit$oof_xwkt_geo)]

  pred1 <- predict_ball_outcome_dual_track(fit, te, history_deliveries = tr_prep)
  expect_equal(nrow(pred1), nrow(te))
  expect_true(all(pred1$xruns_geo >= 0 & pred1$xruns_geo <= 6))
  expect_true(all(pred1$xruns_full >= 0 & pred1$xruns_full <= 6))
  expect_true(all(pred1$xwkt_geo > 0 & pred1$xwkt_geo < 1))
  expect_true(all(pred1$xwkt_full > 0 & pred1$xwkt_full < 1))

  # Track A MUST be bit-identical when batter/bowler IDs are shuffled (strictly player-blind!)
  te_swap <- data.table::copy(te)
  te_swap[, `:=`(batter_id = rev(batter_id), bowler_id = rev(bowler_id))]
  pred2 <- predict_ball_outcome_dual_track(fit, te_swap, history_deliveries = tr_prep)
  expect_equal(pred1$xruns_geo, pred2$xruns_geo, tolerance = 1e-12)
  expect_equal(pred1$xwkt_geo,  pred2$xwkt_geo,  tolerance = 1e-12)
  # Track B responds to swapped player skills
  expect_true(max(abs(pred1$xruns_full - pred2$xruns_full)) > 1e-5)

  # Evaluation summary returns overall + by_phase + bootstrap CIs
  ev <- evaluate_ball_outcome_dual_track(pred1, n_boot = 30L, seed = 42L)
  expect_equal(nrow(ev$overall), 1L)
  expect_true(all(c("delta_rmse_ci_lo", "delta_logloss_ci_lo", "delta_brier_ci_lo") %in% names(ev$overall)))
  expect_true(nrow(ev$by_phase) >= 2L)
})

test_that("build_cricket_impact_ratings() produces clean leaderboards and strictly causal monthly trajectories", {
  dt <- prepare_ball_dual_track_features(make_synth_ball_data(20L, "t20", seed = 99L), format = "t20")
  dt[, `:=`(xruns_geo = 1.25, xwkt_geo = 0.052, bowler_kind = ifelse(bowler_id %in% c("bwl_1", "bwl_2"), "spin", "pace"))]
  meta <- data.table::data.table(
    player_id = c("bat_1", "bat_12", "bwl_1", "bwl_8"),
    player_name = c("Star Batter", "Weak Batter", "Star Spinner", "Expensive Pacer"),
    full_name = c("Star Batter", "Weak Batter", "Star Spinner", "Expensive Pacer"),
    country = c("India", "England", "Afghanistan", "Australia")
  )

  r1 <- build_cricket_impact_ratings(dt, player_meta = meta, format = "t20",
                                     min_balls_rank = 10L, weekly_start_date = "2023-01-01", top_n_weekly = 10L)
  expect_true(nrow(r1$current) > 0L)
  expect_true(nrow(r1$weekly) > 0L)
  expect_equal(unique(r1$current$format), "T20")
  # Zero NaN or Inf
  for (cc in names(r1$current)) {
    if (is.numeric(r1$current[[cc]])) {
      expect_false(any(is.nan(r1$current[[cc]]) | is.infinite(r1$current[[cc]]), na.rm = TRUE))
    }
  }

  # Strict causality check on weekly trajectory: perturbing dates > 2023-06-30 must NOT change <= 2023-06-30 snapshots!
  dt_pert <- data.table::copy(dt)
  dt_pert[match_date > as.Date("2023-06-30"), `:=`(runs_batter = 6L, is_wicket = 1L)]
  r2 <- build_cricket_impact_ratings(dt_pert, player_meta = meta, format = "t20",
                                     min_balls_rank = 10L, weekly_start_date = "2023-01-01", top_n_weekly = 10L)
  w1 <- r1$weekly[period_date <= as.Date("2023-06-30")]
  w2 <- r2$weekly[period_date <= as.Date("2023-06-30")]
  m_w <- merge(w1, w2, by = c("player_id", "gender", "period_date"), suffixes = c("_1", "_2"))
  expect_true(nrow(m_w) > 0L)
  expect_equal(m_w$bat_impact_100_1, m_w$bat_impact_100_2, tolerance = 1e-10)
  expect_equal(m_w$bowl_impact_100_1, m_w$bowl_impact_100_2, tolerance = 1e-10)
})

test_that("aggregate_dual_track_xi_features() is strictly causal (< match_date) and projects pace/spin matchups", {
  br <- data.table::data.table(
    match_date  = as.Date(c(rep("2025-01-01", 6), rep("2025-01-10", 6))),
    phase       = rep(c("powerplay", "middle", "death"), 4L),
    batter_id   = rep("b1", 12),
    bowler_id   = rep("w1", 12),
    actual_runs = c(rep(4, 6), rep(0, 6)),
    is_wicket   = c(rep(0L, 6), rep(1L, 6)),
    xruns_geo   = rep(1.0, 12),
    xwkt_geo    = rep(0.05, 12),
    bowler_kind = rep("spin", 12)
  )
  sq <- data.table::data.table(
    match_id   = c("m1", "m1", "m2", "m2"),
    team       = c("TeamA", "TeamB", "TeamA", "TeamB"),
    opponent   = c("TeamB", "TeamA", "TeamB", "TeamA"),
    player_id  = c("b1", "w1", "b1", "w1"),
    match_date = as.Date(c("2025-01-01", "2025-01-01", "2025-01-10", "2025-01-10"))
  )

  agg1 <- aggregate_dual_track_xi_features(br, sq, format = "t20")
  # Match 1 sees zero prior history
  expect_equal(agg1[match_id == "m1" & team == "TeamA", dt_bat_pp], 0.0, tolerance = 1e-12)
  # Match 2 sees positive batting impact from Jan 1, completely unaffected by Jan 10 disaster
  expect_gt(agg1[match_id == "m2" & team == "TeamA", dt_bat_pp], 0.0)
  # Opponent TeamB's bowler w1 bowled 100% spin on Jan 1 -> TeamA sees dt_opp_spin_share == 1.0 on Jan 10
  expect_equal(agg1[match_id == "m2" & team == "TeamA", dt_opp_spin_share], 1.0, tolerance = 1e-12)

  # Changing Jan 10 outcomes leaves Jan 10 pre-match XI features bit-identical
  br_alt <- data.table::copy(br)
  br_alt[match_date == as.Date("2025-01-10"), `:=`(actual_runs = 6, is_wicket = 0L)]
  agg2 <- aggregate_dual_track_xi_features(br_alt, sq, format = "t20")
  expect_equal(as.data.frame(agg1), as.data.frame(agg2), tolerance = 1e-12)
})

make_synth_test_ball_data <- function(n_matches = 20L, seed = 321L) {
  set.seed(seed)
  batters <- paste0("tbat_", seq_len(10L))
  bowlers <- paste0("tbwl_", seq_len(8L))
  bat_true <- c(0.35, 0.25, 0.15, rep(0.0, 4L), -0.15, -0.25, -0.35)
  names(bat_true) <- batters
  bwl_true <- c(-0.25, -0.20, -0.15, 0.0, 0.0, 0.15, 0.20, 0.25)
  names(bwl_true) <- bowlers
  is_spin_true <- c(TRUE, TRUE, FALSE, FALSE, TRUE, FALSE, TRUE, FALSE)
  names(is_spin_true) <- bowlers

  dates <- as.Date("2022-01-01") + seq_len(n_matches) * 30L
  rows <- vector("list", n_matches)
  for (m in seq_len(n_matches)) {
    n_b <- 64L
    inns <- rep(1:4, each = n_b / 4L)
    bi <- sample(batters, n_b, replace = TRUE)
    wi <- sample(bowlers, n_b, replace = TRUE)
    ovs <- integer(n_b)
    ovs[is_spin_true[wi]]  <- sample(c(25L, 45L, 65L, 105L), sum(is_spin_true[wi]), replace = TRUE)
    ovs[!is_spin_true[wi]] <- sample(c(2L, 10L, 68L, 82L),   sum(!is_spin_true[wi]), replace = TRUE)
    bls <- rep(1:6, length.out = n_b)
    ball_age <- ovs %% 80L

    base_r <- ifelse(ball_age < 20L, 0.45, ifelse(ball_age < 60L, 0.55, 0.62))
    mu_r <- pmax(0.10, pmin(2.5, base_r + bat_true[bi] + bwl_true[wi]))
    rb <- pmin(6L, stats::rpois(n_b, lambda = mu_r))
    rb[rb == 5L] <- 4L
    p_w <- stats::plogis(-3.8 - 0.9 * bat_true[bi] - 1.1 * bwl_true[wi] + 0.3 * (ball_age < 20L))
    iw <- as.integer(stats::rbinom(n_b, 1L, p_w))
    wk_kind <- ifelse(iw == 1L & is_spin_true[wi] & stats::runif(n_b) < 0.30, "stumped",
                      ifelse(iw == 1L, "caught", NA_character_))

    tr_v <- integer(n_b); wf_v <- integer(n_b)
    for (inn_i in 1:4) {
      idx <- which(inns == inn_i)
      tr_v[idx] <- cumsum(rb[idx])
      wf_v[idx] <- pmin(9L, cumsum(iw[idx]))
    }
    comp_ov <- (inns - 1L) * 85.0
    rows[[m]] <- data.table::data.table(
      delivery_id         = sprintf("tm%03d_%d_%03d_%02d_%d", m, inns, ovs, bls, seq_len(n_b)),
      match_id            = sprintf("tm%03d", m),
      match_date          = dates[m],
      innings             = inns,
      over                = ovs,
      ball                = bls,
      gender              = "male",
      team_type           = "international",
      batting_team        = ifelse(inns %in% c(1L, 3L), "Aus", "Eng"),
      bowling_team        = ifelse(inns %in% c(1L, 3L), "Eng", "Aus"),
      batter_id           = bi,
      bowler_id           = wi,
      runs_batter         = rb,
      runs_extras         = 0L,
      is_wicket           = iw,
      wicket_kind         = wk_kind,
      wides               = 0L,
      noballs             = as.integer(!is_spin_true[wi] & stats::runif(n_b) < 0.03),
      total_runs          = tr_v,
      wickets_fallen      = wf_v,
      runs_difference     = ifelse(inns == 4L, -120 + tr_v - rb, tr_v - rb),
      completed_overs_pre = comp_ov,
      is_knockout         = 0L,
      event_tier          = 1.0,
      is_free_hit         = FALSE,
      league_avg_runs     = 0.52,
      league_avg_wicket   = 0.017
    )
  }
  data.table::rbindlist(rows)
}

test_that("Test format prepare_ball_dual_track_features() builds ball_age phases, pitch wear, and player-blind Track A", {
  raw <- data.table::data.table(
    match_id            = rep("tm1", 6L),
    match_date          = as.Date("2025-07-01"),
    innings             = c(1L, 1L, 1L, 1L, 2L, 4L),
    over                = c(0L, 19L, 20L, 65L, 82L, 105L),
    ball                = c(1L, 6L, 1L, 3L, 2L, 4L),
    runs_batter         = c(0L, 4L, 1L, 0L, 2L, 1L),
    runs_extras         = rep(0L, 6L),
    total_runs          = c(0L, 60L, 61L, 210L, 260L, 180L),
    is_wicket           = c(0L, 0L, 1L, 0L, 0L, 0L),
    wickets_fallen      = c(0L, 1L, 2L, 5L, 6L, 4L),
    runs_difference     = c(0, 56, 60, 210, -40, -100),
    completed_overs_pre = c(0, 0, 0, 0, 95, 290),
    gender              = "male",
    team_type           = "international",
    batter_id           = paste0("b", 1:6),
    bowler_id           = paste0("w", 1:6)
  )

  prep <- prepare_ball_dual_track_features(raw, format = "test")
  expect_equal(prep$ball_age, c(0L, 19L, 20L, 65L, 2L, 25L))
  expect_equal(prep$phase, c("new_ball", "new_ball", "middle", "old_ball", "new_ball", "middle"))
  expect_equal(prep$phase_id, c(1L, 1L, 2L, 3L, 1L, 2L))
  expect_equal(prep$approx_day, c(1, 1, 1, 1, 2, 5))
  # RRR pressure strictly 0 in Inn 1-3 and positive in Inn 4 chase
  expect_equal(prep$rrr_pressure[1:5], rep(0, 5L))
  expect_gt(prep$rrr_pressure[6], 0)
  # Track A Test column list must contain ZERO player or team identity features
  expect_false(any(grepl("batter|bowler|player|team", bouncer:::.DUAL_TRACK_A_COLS_TEST)))
})

test_that("Test format Dual-Track ball-outcome model is causal, player-blind on Track A, and builds Test Impact Ratings", {
  dt <- make_synth_test_ball_data(24L, seed = 77L)
  tr <- dt[match_date < as.Date("2023-06-01")]
  te <- dt[match_date >= as.Date("2023-06-01")]

  # Zero same-day or future leakage in compute_causal_ball_skill_state(format = 'test')
  prep_all <- prepare_ball_dual_track_features(dt, format = "test")
  sk1 <- compute_causal_ball_skill_state(prep_all, xruns_geo = rep(0.52, nrow(prep_all)),
                                         xwkt_geo = rep(0.017, nrow(prep_all)), format = "test")
  cut_d <- sort(unique(prep_all$match_date))[10L]
  prep_pert <- data.table::copy(prep_all)
  prep_pert[match_date >= cut_d, `:=`(runs_batter = 6L, is_wicket = 1L)]
  sk2 <- compute_causal_ball_skill_state(prep_pert, xruns_geo = rep(0.52, nrow(prep_pert)),
                                         xwkt_geo = rep(0.017, nrow(prep_pert)), format = "test")
  idx_chk <- which(prep_all$match_date <= cut_d)
  expect_equal(sk1$bat_runs_skill[idx_chk], sk2$bat_runs_skill[idx_chk], tolerance = 1e-12)
  expect_equal(sk1$bwl_runs_skill[idx_chk], sk2$bwl_runs_skill[idx_chk], tolerance = 1e-12)
  expect_equal(sk1$bowler_spin_prob[idx_chk], sk2$bowler_spin_prob[idx_chk], tolerance = 1e-12)

  # Fit & predict dual-track Test model
  fit <- fit_ball_outcome_dual_track(
    train_dt = tr, format = "test", oof_start_year = 2022L,
    nrounds_a = 20L, nrounds_b = 15L, nthread = 2L, seed = 42L
  )
  expect_s3_class(fit, "ball_outcome_dual_track")
  expect_equal(fit$format, "test")

  tr_prep <- prepare_ball_dual_track_features(tr, format = "test")
  tr_prep[, `:=`(xruns_geo = fit$oof_xruns_geo, xwkt_geo = fit$oof_xwkt_geo)]
  pred1 <- predict_ball_outcome_dual_track(fit, te, history_deliveries = tr_prep)
  expect_equal(nrow(pred1), nrow(te))
  expect_true(all(pred1$phase %in% c("new_ball", "middle", "old_ball")))
  expect_true(all(pred1$innings %in% 1:4))
  expect_true(all(pred1$xruns_geo >= 0 & pred1$xruns_geo <= 6))
  expect_true(all(pred1$xwkt_geo > 0 & pred1$xwkt_geo < 1))
  expect_true(all(pred1$xwkt_full > 0 & pred1$xwkt_full < 1))

  # Track A bit-identical under player ID shuffle
  te_swap <- data.table::copy(te)
  te_swap[, `:=`(batter_id = rev(batter_id), bowler_id = rev(bowler_id))]
  pred2 <- predict_ball_outcome_dual_track(fit, te_swap, history_deliveries = tr_prep)
  expect_equal(pred1$xruns_geo, pred2$xruns_geo, tolerance = 1e-12)
  expect_equal(pred1$xwkt_geo,  pred2$xwkt_geo,  tolerance = 1e-12)
  expect_true(max(abs(pred1$xruns_full - pred2$xruns_full)) > 1e-5)

  # Evaluation includes overall, by_phase (new_ball/middle/old_ball), and by_innings (1..4)
  ev <- evaluate_ball_outcome_dual_track(pred1, n_boot = 25L, seed = 42L)
  expect_equal(nrow(ev$overall), 1L)
  expect_setequal(ev$by_phase$slice, c("new_ball", "middle", "old_ball"))
  expect_setequal(ev$by_innings$slice, paste0("innings_", 1:4))
  expect_true("delta_rmse_ci_lo" %in% names(ev$by_phase))
  expect_true("delta_logloss_ci_lo" %in% names(ev$by_innings))

  # build_cricket_impact_ratings(format = 'test') works cleanly with zero NaN/Inf
  prep_all[, `:=`(xruns_geo = 0.52, xwkt_geo = 0.017, bowler_kind = sk1$bowler_kind, bowler_spin_prob = sk1$bowler_spin_prob)]
  rt <- build_cricket_impact_ratings(prep_all, format = "test", min_balls_rank = 10L, weekly_start_date = "2022-01-01")
  expect_equal(unique(rt$current$format), "TEST")
  expect_true(nrow(rt$current) > 0L && nrow(rt$weekly) > 0L)
  for (cc in names(rt$current)) {
    if (is.numeric(rt$current[[cc]])) {
      expect_false(any(is.nan(rt$current[[cc]]) | is.infinite(rt$current[[cc]]), na.rm = TRUE))
    }
  }
})

test_that("build_cricket_impact_ratings() opponent_adjust + use_situational_lambda credits harder opposition and aggregates WPA", {
  # Construct a controlled 2-tier matchup where bat_hard and bat_easy produce
  # IDENTICAL raw residuals (0.50 runs/ball, 0 wickets) but bat_hard faces
  # elite_bwl while bat_easy faces weak_bwl (with bridge batters connecting both).
  set.seed(7L)
  mk_block <- function(b, w, n, r, wk, m_id, dt_str, w_pre = 1L, wpa = 0.002) {
    data.table::data.table(
      match_id = m_id, match_date = as.Date(dt_str), gender = "male",
      innings = 1L, phase = "new_ball", batting_team = "A", bowling_team = "B",
      batter_id = b, bowler_id = w,
      actual_runs = r, runs_batter = r, is_wicket = wk, wicket_kind = ifelse(wk == 1L, "bowled", NA_character_),
      xruns_geo = 0.50, xwkt_geo = 0.02,
      total_runs = seq_len(n), wickets_fallen = pmin(9L, rep(w_pre, n) + wk),
      lambda_sit = ifelse(w_pre <= 2L, 40.0, 15.0),
      bat_delta_wp = wpa, bowler_kind = "pace", event_tier = 1.0
    )
  }
  d <- rbind(
    # Bridge batters establish elite_bwl (0.2 r/b, 6% wkt) vs weak_bwl (1.0 r/b, 0% wkt)
    mk_block("bridge1", "elite_bwl", 120L, 0.20, rep(c(1L, rep(0L, 19L)), 6L), "m1", "2024-01-01", 1L, -0.005),
    mk_block("bridge2", "elite_bwl", 120L, 0.20, rep(c(1L, rep(0L, 19L)), 6L), "m2", "2024-01-10", 1L, -0.005),
    mk_block("bridge1", "weak_bwl",  120L, 1.00, 0L,                           "m3", "2024-01-20", 1L,  0.005),
    mk_block("bridge2", "weak_bwl",  120L, 1.00, 0L,                           "m4", "2024-02-01", 1L,  0.005),
    # Focal batters with IDENTICAL raw numbers (0.50 r/b, 0 wkts, 0.001 WPA/ball)
    mk_block("bat_hard", "elite_bwl", 150L, 0.50, 0L, "m5", "2024-03-01", 1L, 0.001),
    mk_block("bat_easy", "weak_bwl",  150L, 0.50, 0L, "m6", "2024-03-01", 1L, 0.001)
  )

  r_raw <- build_cricket_impact_ratings(d, format = "test", min_balls_rank = 50L,
                                        opponent_adjust = FALSE, use_situational_lambda = FALSE)
  r_adj <- build_cricket_impact_ratings(d, format = "test", min_balls_rank = 50L,
                                        opponent_adjust = TRUE, use_situational_lambda = TRUE)

  # Raw: bat_hard and bat_easy are identical
  expect_equal(r_raw$current[player_id == "bat_hard", bat_impact_100],
               r_raw$current[player_id == "bat_easy", bat_impact_100], tolerance = 1e-6)
  # Opponent-adjusted: bat_hard (faced elite_bwl) MUST strictly beat bat_easy (faced weak_bwl) on RAA, Impact/100, and WPA!
  expect_gt(r_adj$current[player_id == "bat_hard", bat_impact_100],
            r_adj$current[player_id == "bat_easy", bat_impact_100])
  expect_gt(r_adj$current[player_id == "bat_hard", bat_opp_qual_100],
            r_adj$current[player_id == "bat_easy", bat_opp_qual_100])
  expect_gt(r_adj$current[player_id == "bat_hard", bat_wpa_total],
            r_adj$current[player_id == "bat_easy", bat_wpa_total])
})

test_that("white-ball milestone state features are strictly causal, exclude wides, and stay out of Track A & Test Track B", {
  # Construct an innings where batter b1 crosses 45-49, 50-59, 90-99, and 100-109, including a wide ball
  raw <- data.table::data.table(
    delivery_id = sprintf("m1_1_%03d_%02d", c(1L, 2L, 3L, 4L, 5L, 6L, 7L), c(1L, 1L, 2L, 1L, 1L, 1L, 2L)),
    match_id    = "m1",
    match_date  = as.Date("2026-06-01"),
    innings     = 1L,
    over        = c(1L, 2L, 3L, 4L, 5L, 6L, 7L),
    ball        = c(1L, 1L, 2L, 1L, 1L, 1L, 2L),
    batter_id   = "b1",
    bowler_id   = "w1",
    runs_batter = c(46L, 0L, 4L, 42L, 8L, 4L, 6L),
    runs_extras = c(0L, 1L, 0L, 0L, 0L, 0L, 0L),
    wides       = c(0L, 1L, 0L, 0L, 0L, 0L, 0L),
    is_wicket   = 0L,
    total_runs  = c(46L, 47L, 51L, 93L, 101L, 105L, 111L),
    wickets_fallen = 0L
  )

  p1 <- prepare_ball_dual_track_features(raw, format = "odi")
  # Strictly pre-delivery cumulative batter runs: 0, 46, 46, 50, 92, 100, 104
  expect_equal(p1$batter_runs_before_ball,  c(0, 46, 46, 50, 92, 100, 104))
  # Wide on row 2 must NOT increment batter_balls_before_ball for row 3!
  expect_equal(p1$batter_balls_before_ball, c(0, 1, 1, 2, 3, 4, 5))
  expect_equal(p1$is_45_49,   c(0, 1, 1, 0, 0, 0, 0))
  expect_equal(p1$is_50_59,   c(0, 0, 0, 1, 0, 0, 0))
  expect_equal(p1$is_90_99,   c(0, 0, 0, 0, 1, 0, 0))
  expect_equal(p1$is_100_109, c(0, 0, 0, 0, 0, 1, 1))

  # Zero current-ball or future-ball leakage: perturbing rows 5..7 MUST NOT change rows 1..5 pre-ball features!
  raw_pert <- data.table::copy(raw)
  raw_pert[5:7, runs_batter := c(0L, 0L, 0L)]
  p2 <- prepare_ball_dual_track_features(raw_pert, format = "odi")
  for (cc in c("batter_runs_before_ball", "batter_balls_before_ball",
               "is_45_49", "is_50_59", "is_90_99", "is_100_109")) {
    expect_equal(p1[[cc]][1:5], p2[[cc]][1:5], tolerance = 1e-12, info = paste("Leak in", cc))
  }

  # Track A stays 100% player-blind; Test Track B excludes white-ball milestone cols; T20/ODI Track B includes them
  ms_cols <- c("batter_runs_before_ball", "batter_balls_before_ball",
               "is_45_49", "is_50_59", "is_90_99", "is_100_109")
  expect_false(any(ms_cols %in% bouncer:::.dt_track_a_cols("t20")))
  expect_false(any(ms_cols %in% bouncer:::.dt_track_a_cols("odi")))
  expect_false(any(ms_cols %in% bouncer:::.dt_track_b_cols("test")))
  expect_true(all(ms_cols %in% bouncer:::.dt_track_b_cols("t20")))
  expect_true(all(ms_cols %in% bouncer:::.dt_track_b_cols("odi")))
})

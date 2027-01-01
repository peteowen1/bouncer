# Tests for Test / First-Class v15 Hierarchical 3-Class Antisymmetric Champion Model

make_test_v15_synthetic <- function(n = 260L) {
  set.seed(20261215L)
  is_5d <- rep(c(1, 0), each = n %/% 2L)
  is_cl <- 1 - is_5d
  elo1 <- 1500 + rnorm(n, 0, 110)
  elo2 <- 1500 + rnorm(n, 0, 110)
  elo_diff <- elo1 - elo2
  kal <- elo_diff / 140 + rnorm(n, 0, 0.25)
  bat_sc <- rnorm(n, 0, 0.06)
  bwl_ec <- rnorm(n, 0, 0.06)
  form_d <- rnorm(n, 0, 0.25)
  h2h_adv <- rnorm(n, 0, 0.20)
  home_s <- sample(c(-1, 0, 1), n, TRUE)
  venues <- rep(c("Lord's", "Melbourne Cricket Ground", "Kennington Oval", "Trent Bridge"), length.out = n)
  v_avg <- rep(c(330, 315, 360, 295), length.out = n)

  p_draw_true <- stats::plogis(ifelse(is_5d == 1, -1.6, -0.3) - 0.004 * abs(elo_diff) + 0.005 * (v_avg - 330))
  is_dr <- as.integer(runif(n) < p_draw_true)
  p_cond_true <- stats::plogis(0.008 * elo_diff + 0.40 * kal + 0.30 * home_s)
  t1_win <- ifelse(is_dr == 1L, NA_real_, as.numeric(runif(n) < p_cond_true))
  dates <- as.Date("2019-01-01") + seq_len(n) * 8L

  data.table::data.table(
    match_id = sprintf("tst_%04d", seq_len(n)),
    match_date = dates,
    match_year = as.integer(format(dates, "%Y")),
    match_type = ifelse(is_5d == 1, "test", "mdm"),
    team_type = ifelse(is_5d == 1, "international", "club"),
    gender = "male",
    event_name = ifelse(is_5d == 1, "World Test Championship", "County Championship"),
    venue = venues,
    team1 = ifelse(is_5d == 1, "Australia", "Surrey"),
    team2 = ifelse(is_5d == 1, "England", "Yorkshire"),
    is_club = is_cl,
    is_female = 0.0,
    is_test_5d = is_5d,
    team1_elo_result = elo1,
    team2_elo_result = elo2,
    elo_diff_result = elo_diff,
    elo_diff_roster = elo_diff,
    kal_eta = kal,
    kal_diff = kal,
    kal_burst_diff = rnorm(n, 0, 0.1),
    bat_scoring_diff = bat_sc,
    bat_scoring_top5_diff = bat_sc * 1.1,
    bat_survival_diff = rnorm(n, 0, 0.02),
    bowl_economy_diff = bwl_ec,
    bowl_economy_top5_diff = bwl_ec * 1.1,
    bowl_strike_diff = rnorm(n, 0, 0.02),
    team_runs_skill_diff = bat_sc,
    team_wicket_skill_diff = bwl_ec,
    form_diff = form_d,
    h2h_advantage = h2h_adv,
    team1_is_home = home_s,
    match_quality = 0.5 * (elo1 + elo2) - 1500,
    venue_avg_score = v_avg,
    venue_run_skill = rnorm(n, 0, 0.04),
    venue_wicket_skill = rnorm(n, 0, 0.04),
    venue_boundary = 0.08,
    venue_dot = 0.65,
    is_knockout = 0.0,
    is_draw = is_dr,
    team1_wins = t1_win
  )
}


test_that("fit_cricket_test_v15 and predict_cricket_test_v15 guarantee exact 3-class symmetry, slice invariance, and weather monotonicity", {
  df <- make_test_v15_synthetic(260L)
  fit <- fit_cricket_test_v15(df, min_cv_rows = 500L)
  expect_s3_class(fit, "cricket_test_v15")
  expect_equal(fit$model_version, "v15_hier_lp")

  te <- df[c(1L, 2L, 140L, 141L), !c("team1_wins", "is_draw")]
  p1 <- predict_cricket_test_v15(fit, te)
  p2 <- predict_cricket_test_v15(fit, mirror_cricket_match_features(te))

  # Probabilities sum to 1 and stay strictly in (0, 1)
  expect_equal(p1$team1_win_prob + p1$draw_prob + p1$team2_win_prob, rep(1.0, nrow(te)), tolerance = 1e-12)
  expect_true(all(p1$team1_win_prob > 0 & p1$team1_win_prob < 1))
  expect_true(all(p1$draw_prob > 0 & p1$draw_prob < 1))
  expect_true(all(p1$team2_win_prob > 0 & p1$team2_win_prob < 1))

  # Exact 3-class orientation symmetry: p_t1(A,B) == p_t2(B,A) and p_draw(A,B) == p_draw(B,A)
  expect_equal(p1$team1_win_prob, p2$team2_win_prob, tolerance = 1e-12)
  expect_equal(p1$team2_win_prob, p2$team1_win_prob, tolerance = 1e-12)
  expect_equal(p1$draw_prob, p2$draw_prob, tolerance = 1e-12)
  expect_equal(p1$p_cond_win + p2$p_cond_win, rep(1.0, nrow(te)), tolerance = 1e-12)

  # 5-day Test has lower base draw rate than 4-day FC/MDM
  expect_lt(mean(p1$draw_prob[1:2]), mean(p1$draw_prob[3:4]))

  # Exact slice invariance (single row vs batch)
  p_single <- predict_cricket_test_v15(fit, te[3L])
  expect_equal(p_single$team1_win_prob, p1$team1_win_prob[3L], tolerance = 1e-12)
  expect_equal(p_single$draw_prob, p1$draw_prob[3L], tolerance = 1e-12)
  expect_equal(p_single$team2_win_prob, p1$team2_win_prob[3L], tolerance = 1e-12)

  # Weather rain increases draw probability while preserving conditional win ratio; lead_days >= 5 damps weather to 0
  p_wet <- predict_cricket_test_v15(fit, te, rain_5d_mm = rep(85.0, nrow(te)), rain_days = rep(3, nrow(te)), lead_days = 1)
  p_dry <- predict_cricket_test_v15(fit, te, rain_5d_mm = rep(0.0, nrow(te)), rain_days = rep(0, nrow(te)), lead_days = 1)
  p_far <- predict_cricket_test_v15(fit, te, rain_5d_mm = rep(85.0, nrow(te)), rain_days = rep(3, nrow(te)), lead_days = 6)

  expect_true(all(p_wet$draw_prob > p1$draw_prob))
  expect_true(all(p_dry$draw_prob < p1$draw_prob))
  expect_equal(p_far$draw_prob, p1$draw_prob, tolerance = 1e-12)

  # Conditional ratio preserved under weather shift
  r_base <- p1$team1_win_prob / (p1$team1_win_prob + p1$team2_win_prob)
  r_wet  <- p_wet$team1_win_prob / (p_wet$team1_win_prob + p_wet$team2_win_prob)
  expect_equal(r_wet, r_base, tolerance = 1e-12)

  # RDS round-trip persistence
  tmp_rds <- tempfile(fileext = ".rds")
  on.exit(unlink(tmp_rds), add = TRUE)
  saveRDS(fit, tmp_rds)
  fit_ld <- readRDS(tmp_rds)
  p_ld <- predict_cricket_test_v15(fit_ld, te)
  expect_equal(p_ld$team1_win_prob, p1$team1_win_prob, tolerance = 1e-12)
  expect_equal(p_ld$draw_prob, p1$draw_prob, tolerance = 1e-12)
})


test_that("score_v15_test_fixtures produces valid, orientation-symmetric live Test/FC predictions", {
  set.seed(20261215L)
  n_hist <- 160L
  intl_teams <- c("Australia", "England", "India", "New Zealand", "South Africa")
  fc_teams <- c("Surrey", "Yorkshire", "Lancashire", "Warwickshire")

  t_type <- c(rep("international", 80L), rep("club", 80L))
  mt <- ifelse(t_type == "international", "Test", "MDM")
  t1 <- c(sample(intl_teams, 80L, TRUE), sample(fc_teams, 80L, TRUE))
  t2 <- vapply(seq_len(n_hist), function(i) {
    pool <- if (t_type[i] == "international") setdiff(intl_teams, t1[i]) else setdiff(fc_teams, t1[i])
    sample(pool, 1L)
  }, character(1L))

  strength <- c(Australia = 1.0, India = 0.8, England = 0.3, `New Zealand` = 0.0, `South Africa` = -0.5,
                Surrey = 0.7, Yorkshire = 0.2, Lancashire = -0.2, Warwickshire = -0.6)
  elo1 <- 1500 + 130 * unname(strength[t1]) + rnorm(n_hist, 0, 20)
  elo2 <- 1500 + 130 * unname(strength[t2]) + rnorm(n_hist, 0, 20)
  home_s <- sample(c(-1L, 0L, 1L), n_hist, TRUE)
  is_dr <- as.integer(runif(n_hist) < ifelse(t_type == "international", 0.16, 0.38))
  t1_w <- as.integer(runif(n_hist) < stats::plogis((elo1 - elo2) / 140 + 0.2 * home_s))
  winner <- ifelse(is_dr == 1L, NA_character_, ifelse(t1_w == 1L, t1, t2))
  otype <- ifelse(is_dr == 1L, "draw", "runs")
  dates <- as.Date("2020-01-01") + seq_len(n_hist) * 10L
  gnd <- rep("male", n_hist)

  matches_dt <- data.table::data.table(
    match_id = sprintf("th_%04d", seq_len(n_hist)),
    match_date = dates,
    match_type = mt,
    gender = gnd,
    team_type = t_type,
    event_name = ifelse(t_type == "international", "Test Series", "County Championship"),
    venue = rep(c("Lord's", "Melbourne Cricket Ground"), length.out = n_hist),
    team1 = t1,
    team2 = t2,
    outcome_winner = winner,
    outcome_type = otype,
    team1_id = make_team_id_vec(t1, gnd, "test", t_type),
    team2_id = make_team_id_vec(t2, gnd, "test", t_type)
  )
  elo_dt <- data.table::rbindlist(list(
    data.table::data.table(team_id = matches_dt$team1_id, match_id = matches_dt$match_id, match_date = dates, elo_result = elo1, elo_roster_combined = elo1),
    data.table::data.table(team_id = matches_dt$team2_id, match_id = matches_dt$match_id, match_date = dates, elo_result = elo2, elo_roster_combined = elo2)
  ))
  data.table::setkeyv(elo_dt, c("team_id", "match_date"))

  hist_features_df <- data.frame(
    match_id = matches_dt$match_id,
    match_date = dates,
    match_type = mt,
    team1 = t1,
    team2 = t2,
    team1_elo_result = elo1,
    team2_elo_result = elo2,
    team1_elo_roster = elo1,
    team2_elo_roster = elo2,
    team1_form_last5 = 0.5,
    team2_form_last5 = 0.5,
    team1_h2h_wins = 1,
    team1_h2h_total = 2,
    team1_bat_scoring_avg = 0.04 * unname(strength[t1]),
    team2_bat_scoring_avg = 0.04 * unname(strength[t2]),
    team1_bat_scoring_top5 = 0.04 * unname(strength[t1]),
    team2_bat_scoring_top5 = 0.04 * unname(strength[t2]),
    team1_bat_survival_avg = 0,
    team2_bat_survival_avg = 0,
    team1_bowl_economy_avg = -0.03 * unname(strength[t1]),
    team2_bowl_economy_avg = -0.03 * unname(strength[t2]),
    team1_bowl_economy_top5 = -0.03 * unname(strength[t1]),
    team2_bowl_economy_top5 = -0.03 * unname(strength[t2]),
    team1_bowl_strike_avg = 0,
    team2_bowl_strike_avg = 0,
    venue = matches_dt$venue,
    venue_avg_score = 330,
    venue_chase_success_rate = 0.45,
    venue_matches = 20L,
    is_knockout = FALSE,
    is_neutral_venue = (home_s == 0L),
    home_side = home_s,
    team1_won_toss = 0L,
    toss_elect_bat = 0L,
    team1_wins = ifelse(is_dr == 1L, NA_real_, as.numeric(t1_w)),
    stringsAsFactors = FALSE
  )

  inputs <- list(matches_dt = matches_dt, team_elo_dt = elo_dt)
  up_date <- max(dates) + 14L
  fixtures <- data.frame(
    match_id = c("tu_1", "tu_2"),
    match_date = c(up_date, up_date + 1L),
    match_type = c("test", "test"),
    team1 = c("Australia", "Surrey"),
    team2 = c("South Africa", "Warwickshire"),
    gender = c("male", "male"),
    venue = c("Melbourne Cricket Ground", "Lord's"),
    event_name = c("Test Series", "County Championship"),
    stringsAsFactors = FALSE
  )
  feats <- data.frame(
    match_id = fixtures$match_id,
    match_date = fixtures$match_date,
    match_type = c("test", "mdm"),
    team1 = fixtures$team1,
    team2 = fixtures$team2,
    team1_elo_result = c(1635, 1590),
    team2_elo_result = c(1430, 1420),
    team1_elo_roster = c(1635, 1590),
    team2_elo_roster = c(1430, 1420),
    team1_form_last5 = c(0.7, 0.6),
    team2_form_last5 = c(0.3, 0.4),
    team1_h2h_wins = c(3, 2),
    team1_h2h_total = c(4, 4),
    team1_bat_scoring_avg = c(0.04, 0.03),
    team2_bat_scoring_avg = c(-0.02, -0.02),
    team1_bat_scoring_top5 = c(0.04, 0.03),
    team2_bat_scoring_top5 = c(-0.02, -0.02),
    team1_bat_survival_avg = c(0, 0),
    team2_bat_survival_avg = c(0, 0),
    team1_bowl_economy_avg = c(-0.03, -0.02),
    team2_bowl_economy_avg = c(0.02, 0.02),
    team1_bowl_economy_top5 = c(-0.03, -0.02),
    team2_bowl_economy_top5 = c(0.02, 0.02),
    team1_bowl_strike_avg = c(0, 0),
    team2_bowl_strike_avg = c(0, 0),
    venue = fixtures$venue,
    venue_avg_score = c(330, 330),
    venue_chase_success_rate = c(0.45, 0.45),
    venue_matches = c(20L, 20L),
    is_knockout = c(FALSE, FALSE),
    is_neutral_venue = c(FALSE, TRUE),
    home_side = c(1L, 0L),
    team1_won_toss = c(0L, 0L),
    toss_elect_bat = c(0L, 0L),
    team_type_resolved = c("international", "club"),
    stringsAsFactors = FALSE
  )
  base_probs <- data.frame(
    match_id = fixtures$match_id,
    team1_win_prob = c(0.55, 0.42),
    draw_prob = c(0.25, 0.35),
    team2_win_prob = c(0.20, 0.23),
    stringsAsFactors = FALSE
  )

  res <- score_v15_test_fixtures(
    fixtures = fixtures, feats = feats, base_probs = base_probs,
    inputs = inputs, hist_features_df = hist_features_df
  )
  expect_equal(res$model_version, "v15_hier_lp")
  expect_equal(res$model_type, "v15_hier_lp")
  expect_equal(res$probs$team1_win_prob + res$probs$draw_prob + res$probs$team2_win_prob, c(1.0, 1.0), tolerance = 1e-12)
  expect_gt(res$probs$team1_win_prob[1], res$probs$team2_win_prob[1])
  expect_gt(res$probs$team1_win_prob[2], res$probs$team2_win_prob[2])

  # Swap team1 <-> team2 and verify exact 3-class orientation symmetry!
  fx_sw <- fixtures; fx_sw$team1 <- fixtures$team2; fx_sw$team2 <- fixtures$team1
  ft_sw <- feats; ft_sw$team1 <- feats$team2; ft_sw$team2 <- feats$team1
  for (pair in list(
    c("team1_elo_result", "team2_elo_result"),
    c("team1_elo_roster", "team2_elo_roster"),
    c("team1_form_last5", "team2_form_last5"),
    c("team1_bat_scoring_avg", "team2_bat_scoring_avg"),
    c("team1_bat_scoring_top5", "team2_bat_scoring_top5"),
    c("team1_bowl_economy_avg", "team2_bowl_economy_avg"),
    c("team1_bowl_economy_top5", "team2_bowl_economy_top5")
  )) {
    ft_sw[[pair[1]]] <- feats[[pair[2]]]
    ft_sw[[pair[2]]] <- feats[[pair[1]]]
  }
  ft_sw$team1_h2h_wins <- feats$team1_h2h_total - feats$team1_h2h_wins
  ft_sw$home_side <- -feats$home_side
  bp_sw <- base_probs
  bp_sw$team1_win_prob <- base_probs$team2_win_prob
  bp_sw$team2_win_prob <- base_probs$team1_win_prob

  res_sw <- score_v15_test_fixtures(
    fixtures = fx_sw, feats = ft_sw, base_probs = bp_sw,
    inputs = inputs, hist_features_df = hist_features_df
  )
  expect_equal(res$probs$team1_win_prob, res_sw$probs$team2_win_prob, tolerance = 1e-10)
  expect_equal(res$probs$draw_prob, res_sw$probs$draw_prob, tolerance = 1e-10)
  expect_equal(res$probs$team2_win_prob, res_sw$probs$team1_win_prob, tolerance = 1e-10)
})


test_that("Wave 4 T1: segmented 5d/4d Draw Ridge uses format-specific weak priors, era_lgt offset, and <1e-12 symmetry", {
  df <- make_test_v15_synthetic(300L)
  priors <- bouncer:::.attach_causal_test_draw_priors(df)
  expect_true("era_lgt" %in% names(priors$data))
  # Early rows (before 10 past matches) use format-specific weak priors (5d: 0.18, 4d: 0.35)
  first_5d <- priors$data[is_test_5d == 1][1L]
  first_4d <- priors$data[is_test_5d == 0][1L]
  expect_equal(first_5d$era_draw_prior, 0.18, tolerance = 1e-12)
  expect_equal(first_4d$era_draw_prior, 0.35, tolerance = 1e-12)
  expect_equal(first_5d$era_lgt, stats::qlogis(0.18), tolerance = 1e-12)

  fit <- fit_cricket_test_v15(df, min_cv_rows = 200L)
  expect_false(is.null(fit$fit_draw_5d))
  expect_false(is.null(fit$fit_draw_4d))
  expect_true(isTRUE(fit$fit_draw_5d$use_offset))
  expect_false(isTRUE(fit$fit_draw_4d$use_offset))
  expect_true(is.finite(fit$best_lam_d5) && is.finite(fit$best_lam_d4))

  # 5d draw head responds cleanly to era_lgt offset shift
  te5 <- df[is_test_5d == 1][1:4, !c("team1_wins", "is_draw")]
  te5_lo <- data.table::copy(te5); te5_lo[, era_draw_prior := 0.12]
  te5_hi <- data.table::copy(te5); te5_hi[, era_draw_prior := 0.30]
  p_lo <- predict_cricket_test_v15(fit, te5_lo)
  p_hi <- predict_cricket_test_v15(fit, te5_hi)
  expect_true(all(p_hi$draw_prob > p_lo$draw_prob))

  # Exact < 1e-12 3-class swap symmetry across both 5d Tests and 4d FC
  te_both <- rbind(df[is_test_5d == 1][1:5], df[is_test_5d == 0][1:5])[, !c("team1_wins", "is_draw")]
  pa <- predict_cricket_test_v15(fit, te_both)
  pb <- predict_cricket_test_v15(fit, mirror_cricket_match_features(te_both))
  expect_lt(max(abs(pa$team1_win_prob - pb$team2_win_prob)), 1e-12)
  expect_lt(max(abs(pa$team2_win_prob - pb$team1_win_prob)), 1e-12)
  expect_lt(max(abs(pa$draw_prob - pb$draw_prob)), 1e-12)
})

# Tests for Cricket T20 Props v2 (Venue Physics + Rolling-XI GBDT/GLM Stack)

make_synth_t20_props_df <- function(n = 240L, seed = 20261216L) {
  set.seed(seed)
  yrs <- rep(2020L:2024L, length.out = n)
  is_fm <- sample(c(0, 1), n, replace = TRUE, prob = c(0.7, 0.3))
  is_cl <- sample(c(0, 1), n, replace = TRUE, prob = c(0.45, 0.55))
  elev  <- pmax(0, rnorm(n, 0.35, 0.45))
  temp  <- rnorm(n, 25, 5)
  hum   <- pmin(95, pmax(25, rnorm(n, 65, 14)))
  ngt   <- sample(c(0, 1), n, replace = TRUE)
  dew_b <- sample(c(0, 1), n, replace = TRUE)

  v_six_pg <- pmax(2.0, 12.0 - 6.0 * is_fm + 1.5 * is_cl + 2.0 * elev + rnorm(n, 0, 2.0))
  v_pp_pg  <- pmax(24.0, 47.0 - 10.0 * is_fm + 2.5 * is_cl + rnorm(n, 0, 3.5))
  v_inn_pg <- pmax(95.0, 162.0 - 30.0 * is_fm + 8.0 * is_cl + 4.0 * elev + rnorm(n, 0, 10.0))

  b1_six <- pmax(0.005, 0.045 - 0.025 * is_fm + rnorm(n, 0, 0.010))
  b2_six <- pmax(0.005, 0.045 - 0.025 * is_fm + rnorm(n, 0, 0.010))
  w1_six <- pmax(0.005, 0.045 - 0.025 * is_fm + rnorm(n, 0, 0.008))
  w2_six <- pmax(0.005, 0.045 - 0.025 * is_fm + rnorm(n, 0, 0.008))

  b1_sr  <- pmax(0.7, 1.30 - 0.25 * is_fm + rnorm(n, 0, 0.12))
  b2_sr  <- pmax(0.7, 1.30 - 0.25 * is_fm + rnorm(n, 0, 0.12))
  w1_rpb <- pmax(0.7, 1.28 - 0.22 * is_fm + rnorm(n, 0, 0.10))
  w2_rpb <- pmax(0.7, 1.28 - 0.22 * is_fm + rnorm(n, 0, 0.10))

  b1_pp_sr  <- pmax(0.7, b1_sr + rnorm(n, 0.04, 0.08))
  b2_pp_sr  <- pmax(0.7, b2_sr + rnorm(n, 0.04, 0.08))
  w1_pp_rpb <- pmax(0.7, w1_rpb + rnorm(n, -0.02, 0.08))
  w2_pp_rpb <- pmax(0.7, w2_rpb + rnorm(n, -0.02, 0.08))

  elo1 <- 1500 + rnorm(n, 0, 140)
  elo2 <- 1500 + rnorm(n, 0, 140)
  elo_diff <- elo1 - elo2
  elo_gap  <- abs(elo_diff)
  elo_qual <- 0.5 * (elo1 + elo2) - 1500.0

  mu_six_true <- pmax(1.5, exp(
    1.95 - 0.95 * is_fm + 0.15 * is_cl + 0.15 * log(v_six_pg) +
      4.0 * (b1_six + b2_six + w1_six + w2_six - 0.16) - 0.0005 * elo_gap
  ))
  y_six <- stats::rnbinom(n, mu = mu_six_true, size = 7.0)
  y_pp  <- pmax(12.0, round(v_pp_pg + 14.0 * (b1_pp_sr - 1.25) + 10.0 * (w1_pp_rpb - 1.25) +
                              0.015 * elo_diff + rnorm(n, 0, 11.0)))
  y_inn <- pmax(55.0, round(v_inn_pg + 45.0 * (b1_sr - 1.25) + 35.0 * (w1_rpb - 1.25) +
                              0.045 * elo_diff + rnorm(n, 0, 28.0)))

  data.table::data.table(
    match_id                = sprintf("m_%04d", seq_len(n)),
    match_date              = as.Date(paste0(yrs, "-06-15")) + (seq_len(n) %% 90L),
    match_year              = yrs,
    team1                   = paste0("TeamA_", (seq_len(n) %% 12L) + 1L),
    team2                   = paste0("TeamB_", (seq_len(n) %% 12L) + 1L),
    is_female               = is_fm,
    is_club                 = is_cl,
    is_night_clean          = ngt,
    is_dew_belt             = dew_b,
    elevation_km            = elev,
    air_density_idx         = exp(-elev / 8.5) * (288.15 / (273.15 + temp)),
    dew_index               = (hum / 100.0) * ngt,
    temp_mean               = temp,
    humidity_mean           = hum,
    wind_max_kmh            = pmax(2, rnorm(n, 14, 5)),
    cloud_cover             = pmin(100, pmax(0, rnorm(n, 40, 25))),
    v_n_matches             = sample(5:80, n, replace = TRUE),
    v_sixes_pg              = v_six_pg,
    v_pp1_runs_pg           = v_pp_pg,
    v_inn1_runs_pg          = v_inn_pg,
    v_six_rate              = v_six_pg / 230.0,
    v_four_rate             = pmax(0.04, 0.11 - 0.02 * is_fm + rnorm(n, 0, 0.015)),
    v_rpo                   = v_inn_pg / 20.0,
    v_wkt_rate              = pmax(0.02, 0.055 + rnorm(n, 0, 0.008)),
    venue_run_rate_skill    = rnorm(n, 0, 0.08),
    venue_wicket_rate_skill = rnorm(n, 0, 0.005),
    venue_boundary_rate     = pmax(0.05, 0.145 - 0.03 * is_fm + rnorm(n, 0, 0.02)),
    venue_dot_rate          = pmax(0.20, 0.38 + rnorm(n, 0, 0.04)),
    bat1_tm_six_rate        = b1_six,
    bat1_tm_rpo             = 6.0 * b1_sr,
    bat1_tm_pp_avg          = 36.0 * b1_pp_sr,
    bat1_tm_inn_avg         = 120.0 * b1_sr,
    bwl1_tm_six_conc        = w1_six,
    bwl1_tm_rpo_conc        = 6.0 * w1_rpb,
    bwl1_tm_pp_conc         = 36.0 * w1_pp_rpb,
    bwl1_tm_inn_conc        = 120.0 * w1_rpb,
    bat2_tm_six_rate        = b2_six,
    bat2_tm_rpo             = 6.0 * b2_sr,
    bat2_tm_pp_avg          = 36.0 * b2_pp_sr,
    bat2_tm_inn_avg         = 120.0 * b2_sr,
    bwl2_tm_six_conc        = w2_six,
    bwl2_tm_rpo_conc        = 6.0 * w2_rpb,
    bwl2_tm_pp_conc         = 36.0 * w2_pp_rpb,
    bwl2_tm_inn_conc        = 120.0 * w2_rpb,
    bat1_xi_six_r           = b1_six * 1.05,
    bat1_xi_bnd_r           = pmax(0.05, 0.15 - 0.03 * is_fm + rnorm(n, 0, 0.015)),
    bat1_xi_sr              = b1_sr,
    bat1_xi_pp_sr           = b1_pp_sr,
    bwl1_xi_six_c           = w1_six * 0.95,
    bwl1_xi_rpb_c           = w1_rpb,
    bwl1_xi_wkt_r           = pmax(0.02, 0.055 + rnorm(n, 0, 0.008)),
    bwl1_xi_pp_rpb          = w1_pp_rpb,
    bat2_xi_six_r           = b2_six * 1.05,
    bat2_xi_bnd_r           = pmax(0.05, 0.15 - 0.03 * is_fm + rnorm(n, 0, 0.015)),
    bat2_xi_sr              = b2_sr,
    bat2_xi_pp_sr           = b2_pp_sr,
    bwl2_xi_six_c           = w2_six * 0.95,
    bwl2_xi_rpb_c           = w2_rpb,
    bwl2_xi_wkt_r           = pmax(0.02, 0.055 + rnorm(n, 0, 0.008)),
    bwl2_xi_pp_rpb          = w2_pp_rpb,
    both_tm_six_sum         = b1_six + b2_six + w1_six + w2_six,
    both_xi_six_sum         = 1.05 * (b1_six + b2_six) + 0.95 * (w1_six + w2_six),
    elo_bat1_diff           = elo_diff,
    elo_abs_gap             = elo_gap,
    elo_match_qual          = elo_qual,
    total_sixes             = y_six,
    pp1_runs                = y_pp,
    inn1_runs               = y_inn
  )
}


test_that("swap_t20_props_orientation swaps paired columns, negates elo_bat1_diff, and is an exact involution", {
  df <- make_synth_t20_props_df(10L)
  sw <- swap_t20_props_orientation(df)

  expect_equal(sw$team1, df$team2)
  expect_equal(sw$team2, df$team1)
  expect_equal(sw$bat1_tm_six_rate, df$bat2_tm_six_rate)
  expect_equal(sw$bat2_tm_six_rate, df$bat1_tm_six_rate)
  expect_equal(sw$bat1_tm_pp_avg, df$bat2_tm_pp_avg)
  expect_equal(sw$bwl1_tm_inn_conc, df$bwl2_tm_inn_conc)
  expect_equal(sw$bat1_xi_pp_sr, df$bat2_xi_pp_sr)
  expect_equal(sw$bwl1_xi_wkt_r, df$bwl2_xi_wkt_r)
  expect_equal(sw$elo_bat1_diff, -df$elo_bat1_diff, tolerance = 1e-15)

  # Symmetric columns remain unchanged
  expect_equal(sw$both_tm_six_sum, df$both_tm_six_sum, tolerance = 1e-15)
  expect_equal(sw$both_xi_six_sum, df$both_xi_six_sum, tolerance = 1e-15)
  expect_equal(sw$elo_abs_gap, df$elo_abs_gap, tolerance = 1e-15)
  expect_equal(sw$v_sixes_pg, df$v_sixes_pg, tolerance = 1e-15)

  # Exact involution
  expect_equal(swap_t20_props_orientation(sw), df, tolerance = 1e-15)
})


test_that("fit/predict/save/load enforce symmetry, positive parameters, zero NaNs, and RDS round-trip", {
  skip_if_not_installed("xgboost")
  df <- make_synth_t20_props_df(240L)
  fit <- fit_cricket_t20_props_v2(df, seeds = c(42L, 101L), nthread = 2L, min_oof_train = 80L)
  expect_s3_class(fit, "cricket_t20_props_v2")
  expect_equal(fit$model_version, "t20_props_v2_wave5_elite_pr2")

  te <- df[1:16, !c("total_sixes", "pp1_runs", "inn1_runs")]

  # 1. Pre-toss symmetry: invariant under team1 <-> team2 swap
  p_a <- predict_cricket_t20_props_v2(fit, te, pre_toss = "always")
  p_b <- predict_cricket_t20_props_v2(fit, swap_t20_props_orientation(te), pre_toss = "always")

  expect_equal(p_a$total_sixes_mu, p_b$total_sixes_mu, tolerance = 1e-12)
  expect_equal(p_a$total_sixes_nb_size, p_b$total_sixes_nb_size, tolerance = 1e-12)
  expect_equal(p_a$pp1_runs_mu, p_b$pp1_runs_mu, tolerance = 1e-12)
  expect_equal(p_a$pp1_runs_sd, p_b$pp1_runs_sd, tolerance = 1e-12)
  expect_equal(p_a$inn1_runs_mu, p_b$inn1_runs_mu, tolerance = 1e-12)
  expect_equal(p_a$inn1_runs_sd, p_b$inn1_runs_sd, tolerance = 1e-12)
  expect_equal(p_a$pp1_runs_mu_t1_bat, p_b$pp1_runs_mu_t2_bat, tolerance = 1e-12)
  expect_equal(p_a$inn1_runs_mu_t1_bat, p_b$inn1_runs_mu_t2_bat, tolerance = 1e-12)
  expect_false(any(p_a$bat_first_known))

  # 2. Positive means/SDs/NB-size and zero NaNs/NAs
  num_out <- c("total_sixes_mu", "total_sixes_nb_size", "pp1_runs_mu", "pp1_runs_sd", "inn1_runs_mu", "inn1_runs_sd")
  for (cc in num_out) {
    expect_true(all(is.finite(p_a[[cc]]) & p_a[[cc]] > 0), info = paste("Invalid values in", cc))
  }

  # 3. Post-toss auto mode switches cleanly to bat-first orientation & activates pitch-read
  te_bf <- data.table::copy(te[1:2])
  te_bf[, bat_first_team := c(team1[1L], team2[2L])]
  p_bf <- predict_cricket_t20_props_v2(fit, te_bf, pre_toss = "auto")
  expect_true(all(p_bf$bat_first_known))
  expect_equal(p_bf$pp1_runs_mu[1L], p_a$pp1_runs_mu_t1_bat[1L], tolerance = 1e-12)
  expect_equal(p_bf$pp1_runs_mu[2L], p_a$pp1_runs_mu_t2_bat[2L], tolerance = 1e-12)
  expect_equal(p_bf$inn1_runs_mu[1L], p_a$inn1_runs_mu_t1_bat[1L], tolerance = 1e-12)
  expect_equal(p_bf$inn1_runs_mu[2L], p_a$inn1_runs_mu_t2_bat[2L], tolerance = 1e-12)

  te_toss <- data.table::copy(te[1:2])
  te_toss[, toss_winner := c(team1[1L], team2[2L])]
  te_toss[, toss_decision := c("bat", "bat")]
  p_toss <- predict_cricket_t20_props_v2(fit, te_toss, pre_toss = "auto")
  expect_true(all(p_toss$bat_first_known))
  expect_equal(p_toss$pp1_runs_mu[1L], p_toss$pp1_runs_mu_t1_bat[1L], tolerance = 1e-12)
  expect_equal(p_toss$pp1_runs_mu[2L], p_toss$pp1_runs_mu_t2_bat[2L], tolerance = 1e-12)
  expect_equal(p_toss$inn1_runs_mu[1L], p_toss$inn1_runs_mu_t1_bat[1L], tolerance = 1e-12)
  expect_equal(p_toss$inn1_runs_mu[2L], p_toss$inn1_runs_mu_t2_bat[2L], tolerance = 1e-12)

  # 3b. Wave 5 Elite-Split seg6 metadata, epistemic_kappa, line_sd, and scale vector dimensions
  expect_equal(fit$wave, "wave5_elite_split_pr2")
  expect_equal(fit$seg_scheme, "seg6")
  expect_equal(length(fit$beta_sz), 10L)
  expect_equal(length(fit$beta_sd_pp), 10L)
  expect_equal(length(fit$beta_sd_inn), 11L)
  expect_equal(fit$epistemic_kappa$inn1, c(club = 0.584, intl = 0.331), tolerance = 1e-12)
  expect_equal(fit$epistemic_kappa_inn1_intl, 0.331, tolerance = 1e-12)
  expect_equal(fit$epistemic_kappa$pp1,  c(club = 0.900, intl = 0.657), tolerance = 1e-12)
  expect_true(all(c("seg6", "pp1_runs_line_sd", "inn1_runs_line_sd") %in% names(p_a)))
  expect_equal(p_a$pp1_runs_line_sd, p_b$pp1_runs_line_sd, tolerance = 1e-12)
  expect_equal(p_a$inn1_runs_line_sd, p_b$inn1_runs_line_sd, tolerance = 1e-12)
  expect_true(data.table::is.data.table(fit$res45_seg_latest))
  expect_true(is.finite(fit$ev45_b_six) && fit$ev45_b_six >= 0.0 && fit$ev45_b_six <= 1.0)
  expect_true(is.finite(fit$ev45_b_pp)  && fit$ev45_b_pp  >= 0.0 && fit$ev45_b_pp  <= 1.0)
  expect_true(is.finite(fit$ev45_b_inn) && fit$ev45_b_inn >= 0.0 && fit$ev45_b_inn <= 1.0)
  expect_equal(sum(fit$w_six4), 1.0, tolerance = 1e-12)
  expect_equal(sum(fit$w_pp4),  1.0, tolerance = 1e-12)
  expect_equal(sum(fit$w_inn4), 1.0, tolerance = 1e-12)
  expect_true(all(is.finite(fit$beta_sz)) && all(is.finite(fit$beta_sd_pp)) && all(is.finite(fit$beta_sd_inn)))

  # 4. Slice invariance (single row vs batch)
  p_one <- predict_cricket_t20_props_v2(fit, te[5L], pre_toss = "always")
  expect_equal(p_one$total_sixes_mu, p_a$total_sixes_mu[5L], tolerance = 1e-12)
  expect_equal(p_one$inn1_runs_mu, p_a$inn1_runs_mu[5L], tolerance = 1e-12)

  # 5. UBJ raw-byte RDS round-trip (both load_cricket_t20_props_v2 and direct readRDS)
  tmp_rds <- tempfile(fileext = ".rds")
  on.exit(unlink(tmp_rds), add = TRUE)
  save_cricket_t20_props_v2(fit, tmp_rds)

  fit_loaded <- load_cricket_t20_props_v2(tmp_rds)
  p_loaded <- predict_cricket_t20_props_v2(fit_loaded, te, pre_toss = "always")
  expect_equal(p_loaded$total_sixes_mu, p_a$total_sixes_mu, tolerance = 1e-12)
  expect_equal(p_loaded$pp1_runs_mu, p_a$pp1_runs_mu, tolerance = 1e-12)
  expect_equal(p_loaded$inn1_runs_mu, p_a$inn1_runs_mu, tolerance = 1e-12)

  fit_raw <- readRDS(tmp_rds)
  expect_true(isTRUE(fit_raw$serialized))
  p_raw <- predict_cricket_t20_props_v2(fit_raw, te, pre_toss = "always")
  expect_equal(p_raw$total_sixes_mu, p_a$total_sixes_mu, tolerance = 1e-12)
})


test_that("score_t20_props_v2_fixtures degrades gracefully on unseen teams/venues and preserves symmetry", {
  skip_if_not_installed("xgboost")
  df <- make_synth_t20_props_df(200L)
  fit <- fit_cricket_t20_props_v2(df, seeds = 42L, nthread = 2L, min_oof_train = 80L)

  # Minimal lookup bundle with only one known team and one known venue
  lk <- list(
    as_of_date = "2026-12-15",
    g_priors = data.table::data.table(
      gender = c("male", "female"),
      p_six = c(12.0, 3.5), p_pp = c(47.0, 36.0), p_i1 = c(162.0, 128.0),
      p_6b = c(0.050, 0.015), p_4b = c(0.11, 0.09), p_rpo = c(8.1, 6.4), p_wkb = c(0.055, 0.050)
    ),
    venue_profiles_latest = data.table::data.table(
      vk = "bellerive", gender = "male", v_n_matches = 45,
      v_sixes_pg = 14.2, v_pp1_runs_pg = 49.5, v_inn1_runs_pg = 171.0,
      v_six_rate = 0.058, v_four_rate = 0.115, v_rpo = 8.45, v_wkt_rate = 0.052
    ),
    venue_skills_latest = data.table::data.table(
      vk = "bellerive", venue_run_rate_skill = 0.05, venue_wicket_rate_skill = -0.002,
      venue_boundary_rate = 0.165, venue_dot_rate = 0.35
    ),
    venue_geo = data.table::data.table(
      vk = "bellerive", latitude = -42.877, longitude = 147.373,
      elevation_m = 25, country = "australia", night_rate = 0.85
    ),
    venue_weather_clim = data.table::data.table(
      vk = "bellerive", match_month = 12L, temp_mean = 18.5, humidity_mean = 62.0,
      wind_max_kmh = 22.0, cloud_cover = 45.0
    ),
    venue_weather_all = data.table::data.table(
      vk = "bellerive", temp_mean = 18.0, humidity_mean = 64.0, wind_max_kmh = 20.0, cloud_cover = 48.0
    ),
    team_bat_latest = data.table::data.table(
      team = c("Hobart Hurricanes", "New Zealand"),
      gender = c("male", "female"),
      tm_six_rate = c(0.058, 0.022), tm_rpo = c(8.5, 6.9),
      tm_pp_avg = c(50.0, 39.0), tm_inn_avg = c(172.0, 142.0)
    ),
    team_bwl_latest = data.table::data.table(
      team = c("Hobart Hurricanes", "New Zealand"),
      gender = c("male", "female"),
      tm_six_conc = c(0.052, 0.016), tm_rpo_conc = c(8.2, 6.2),
      tm_pp_conc = c(48.0, 35.0), tm_inn_conc = c(166.0, 125.0)
    ),
    team_xi_bat_latest = data.table::data.table(
      team = "Hobart Hurricanes", gender = "male",
      xi_six_r = 0.062, xi_bnd_r = 0.168, xi_sr = 1.38, xi_pp_sr = 1.42
    ),
    team_xi_bwl_latest = data.table::data.table(
      team = "Hobart Hurricanes", gender = "male",
      xi_six_c = 0.048, xi_rpb_c = 1.30, xi_wkt_r = 0.058, xi_pp_rpb = 1.24
    ),
    team_elo_latest = data.table::data.table(
      team_id = "hobart_hurricanes_male_t20_club",
      gender = "male", team_type = "club", elo_after = 1580.0
    ),
    team_types = data.table::data.table(
      team = c("Hobart Hurricanes", "New Zealand"),
      gender = c("male", "female"),
      team_type = c("club", "international")
    )
  )
  fit$lookups <- lk

  fx <- data.frame(
    match_id = c("fx1", "fx2", "fx3"),
    match_date = as.Date(c("2026-12-18", "2026-12-19", "2026-12-20")),
    team1 = c("Hobart Hurricanes", "Brand New Club XI", "New Zealand Women"),
    team2 = c("Unseen Expansion Side", "Another Unseen XI", "Unseen Women XI"),
    gender = c("male", "male", "female"),
    venue = c("Bellerive Oval, Hobart", "Completely Unknown Ground, Nowhere", NA_character_),
    event_name = c("Big Bash League", "Mystery Cup", "Women's T20I Series"),
    stringsAsFactors = FALSE
  )
  fx_swapped <- fx
  fx_swapped$team1 <- fx$team2
  fx_swapped$team2 <- fx$team1

  s1 <- score_t20_props_v2_fixtures(fx, fit, pre_toss = "auto")
  s2 <- score_t20_props_v2_fixtures(fx_swapped, fit, pre_toss = "auto")

  req_cols <- c(
    "match_id", "match_date", "team1", "team2", "venue", "event_name", "seg4",
    "total_sixes_mu", "total_sixes_nb_size", "pp1_runs_mu", "pp1_runs_sd",
    "inn1_runs_mu", "inn1_runs_sd", "model_version", "generated_utc"
  )
  expect_true(all(req_cols %in% names(s1)))
  expect_equal(s1$team1, fx$team1)
  expect_equal(s1$seg4, c("M_club", "M_intl", "F_intl"))
  expect_true(all(s1$model_version == "t20_props_v2_wave5_elite_pr2"))

  # Zero NaNs and strictly positive outputs even on completely unseen teams/venues
  for (cc in c("total_sixes_mu", "total_sixes_nb_size", "pp1_runs_mu", "pp1_runs_sd", "inn1_runs_mu", "inn1_runs_sd")) {
    expect_true(all(is.finite(s1[[cc]]) & s1[[cc]] > 0), info = paste("Invalid value in", cc))
  }

  # Exact pre-toss symmetry even with one seen + one unseen team
  expect_equal(s1$total_sixes_mu, s2$total_sixes_mu, tolerance = 1e-4)
  expect_equal(s1$pp1_runs_mu, s2$pp1_runs_mu, tolerance = 1e-4)
  expect_equal(s1$inn1_runs_mu, s2$inn1_runs_mu, tolerance = 1e-4)

  # Graceful degradation when lookups are completely NULL
  fit_no_lk <- fit
  fit_no_lk$lookups <- NULL
  s_no_lk <- score_t20_props_v2_fixtures(fx, fit_no_lk, pre_toss = "always")
  expect_equal(nrow(s_no_lk), 3L)
  expect_true(all(is.finite(s_no_lk$total_sixes_mu) & s_no_lk$total_sixes_mu > 0))
  expect_true(all(is.finite(s_no_lk$pp1_runs_mu) & s_no_lk$pp1_runs_mu > 0))
  expect_true(all(is.finite(s_no_lk$inn1_runs_mu) & s_no_lk$inn1_runs_mu > 0))
})


test_that("ev45 causal 45-day within-tournament EB par is strictly causal, normalizes years, and matches live serving", {
  # 1. Event-name normalization across Cricsheet and Cricinfo year tags
  expect_identical(
    bouncer:::.t20_props_norm_event_key("Big Bash League 2025/26"),
    bouncer:::.t20_props_norm_event_key("Big Bash League")
  )
  expect_identical(
    bouncer:::.t20_props_norm_event_key("Indian Premier League 2026"),
    bouncer:::.t20_props_norm_event_key("  indian premier league  ")
  )

  # 2. Strict date-batched causality (< match_date) & exact train/serve parity
  hist_dt <- data.table::data.table(
    match_id    = sprintf("e_%02d", 1:18),
    match_date  = as.Date("2026-04-01") + c(0:7, 0:7, 8, 8),
    event_name  = c(rep("Hot League 2026", 8), rep("Cold League 2026", 8), "Hot League 2026", "Hot League 2026"),
    is_female   = rep(0, 18),
    is_club     = rep(1, 18),
    total_sixes = c(rep(20, 8), rep(8, 8), 22, 10),
    pp1_runs    = c(rep(62, 8), rep(38, 8), 65, 35),
    inn1_runs   = c(rep(205, 8), rep(135, 8), 210, 120)
  )

  res1 <- bouncer:::.t20_props_build_ev45_causal(hist_dt)
  # Perturb last day's matches heavily; earlier days AND same-day sibling must stay bit-for-bit identical
  hist_pert <- data.table::copy(hist_dt)
  hist_pert[17:18, `:=`(total_sixes = 99, pp1_runs = 99, inn1_runs = 350)]
  res2 <- bouncer:::.t20_props_build_ev45_causal(hist_pert)
  expect_equal(res1$ev45_six[1:18], res2$ev45_six[1:18], tolerance = 1e-15)
  expect_equal(res1$ev45_pp[1:18],  res2$ev45_pp[1:18],  tolerance = 1e-15)
  expect_equal(res1$ev45_inn[1:18], res2$ev45_inn[1:18], tolerance = 1e-15)
  # Hot league has strictly positive deviation by day 8; cold league negative
  expect_true(res1$ev45_inn[17] > 10.0)
  expect_true(res1$ev45_six[17] > 0.10)
  expect_equal(res1$ev45_inn[17], res1$ev45_inn[18], tolerance = 1e-15)

  # Exact train/serve parity: lookups from rows 1:16 scored on day 8 == causal value on row 17!
  res_prior <- bouncer:::.t20_props_build_ev45_causal(hist_dt[1:16])
  lk_ev <- list(ev45_event_latest = res_prior$event_latest, ev45_seg_latest = res_prior$seg_latest)
  live_d8 <- bouncer:::.t20_props_score_ev45_from_lookups(
    event_names = c("Hot League", "Unseen Cup"),
    seg4_v      = c("M_club", "M_club"),
    match_dates = as.Date(c("2026-04-09", "2026-04-09")),
    lk          = lk_ev
  )
  expect_equal(live_d8$ev45_six[1], res1$ev45_six[17], tolerance = 1e-12)
  expect_equal(live_d8$ev45_pp[1],  res1$ev45_pp[17],  tolerance = 1e-12)
  expect_equal(live_d8$ev45_inn[1], res1$ev45_inn[17], tolerance = 1e-12)
  expect_equal(live_d8$ev45_inn[2], 0.0, tolerance = 1e-15)

  # Off-season 365-day gap decays ev45 cleanly toward 0
  live_next_yr <- bouncer:::.t20_props_score_ev45_from_lookups(
    event_names = "Hot League 2027",
    seg4_v      = "M_club",
    match_dates = as.Date("2027-04-09"),
    lk          = lk_ev
  )
  expect_true(abs(live_next_yr$ev45_inn[1]) < 0.5)
})


test_that("res45 residual EWMA is strictly causal, Jensen-free, decays properly, and guards past dates", {
  hist_dt <- data.table::data.table(
    match_id    = sprintf("r_%02d", 1:12),
    match_date  = as.Date("2026-05-01") + c(0:9, 10, 10),
    is_female   = rep(0, 12),
    is_club     = rep(1, 12),
    total_sixes = c(rep(18, 10), 22, 6),
    pp1_runs    = c(rep(56, 10), 65, 30),
    inn1_runs   = c(rep(185, 10), 210, 110)
  )
  mu_six <- rep(12.0, 12)
  mu_pp  <- rep(46.0, 12)
  mu_inn <- rep(160.0, 12)

  r1 <- bouncer:::.t20_props_build_res45_causal(hist_dt, mu_six, mu_pp, mu_inn, hl = 45.0, prior_n = 30.0)
  # Day-0 row has zero prior history -> exact neutral
  expect_equal(r1$mult_six[1], 1.0, tolerance = 1e-15)
  expect_equal(r1$add_pp[1],   0.0, tolerance = 1e-15)
  expect_equal(r1$add_inn[1],  0.0, tolerance = 1e-15)
  # Same-day siblings receive identical offset and perturbing day 10 never leaks into day 10 or earlier
  expect_equal(r1$mult_six[11], r1$mult_six[12], tolerance = 1e-15)
  expect_equal(r1$add_inn[11],  r1$add_inn[12],  tolerance = 1e-15)
  hist_pert <- data.table::copy(hist_dt)
  hist_pert[11:12, `:=`(total_sixes = 50, pp1_runs = 99, inn1_runs = 300)]
  r2 <- bouncer:::.t20_props_build_res45_causal(hist_pert, mu_six, mu_pp, mu_inn, hl = 45.0, prior_n = 30.0)
  expect_equal(r1$mult_six, r2$mult_six, tolerance = 1e-15)
  expect_equal(r1$add_pp,   r2$add_pp,   tolerance = 1e-15)
  expect_equal(r1$add_inn,  r2$add_inn,  tolerance = 1e-15)
  expect_true(r1$mult_six[11] > 1.05 && r1$add_inn[11] > 4.0)

  # Exact train/serve parity from snapshot built strictly on rows 1:10
  r_prior <- bouncer:::.t20_props_build_res45_causal(hist_dt[1:10], mu_six[1:10], mu_pp[1:10], mu_inn[1:10],
                                                     hl = 45.0, prior_n = 30.0)
  live <- bouncer:::.t20_props_score_res45_from_state(
    seg4_v           = c("M_club", "M_club", "F_intl", "M_club"),
    match_dates      = as.Date(c("2026-05-11", "2026-05-05", "2026-05-11", "2027-05-11")),
    res45_seg_latest = r_prior$seg_latest,
    hl               = 45.0,
    prior_n          = 30.0
  )
  # Exact parity on next day
  expect_equal(live$mult_six[1], r1$mult_six[11], tolerance = 1e-12)
  expect_equal(live$add_pp[1],   r1$add_pp[11],   tolerance = 1e-12)
  expect_equal(live$add_inn[1],  r1$add_inn[11],  tolerance = 1e-12)
  # Past-date guard prevents leaking future snapshot backward
  expect_equal(live$mult_six[2], 1.0, tolerance = 1e-15)
  expect_equal(live$add_inn[2],  0.0, tolerance = 1e-15)
  # Unseen segment fallback -> exact neutral
  expect_equal(live$mult_six[3], 1.0, tolerance = 1e-15)
  # 365-day decay -> shrinks cleanly toward neutral
  expect_true(abs(live$add_inn[4]) < 0.25)

  # Backward compatibility for legacy RDS objects without vn_ep or res45_seg_latest
  skip_if_not_installed("xgboost")
  df <- make_synth_t20_props_df(160L)
  fit <- fit_cricket_t20_props_v2(df, seeds = 42L, nthread = 1L, min_oof_train = 80L)
  legacy <- fit
  legacy$res45_seg_latest <- NULL
  legacy$beta_sz     <- legacy$beta_sz[1:8]
  legacy$beta_sd_pp  <- legacy$beta_sd_pp[1:7]
  legacy$beta_sd_inn <- legacy$beta_sd_inn[1:8]
  legacy$seg_scheme  <- NULL
  p_leg <- predict_cricket_t20_props_v2(legacy, df[1:4, !c("total_sixes", "pp1_runs", "inn1_runs")], pre_toss = "always")
  expect_true(all(is.finite(p_leg$pp1_runs_sd) & p_leg$pp1_runs_sd > 0))
  expect_true(all(is.finite(p_leg$inn1_runs_sd) & p_leg$inn1_runs_sd > 0))
})


test_that("Wave 4 B3_Clean_EpistCal: zero-NA tier-anchored Elo, seg6, and epistemic_kappa line_sd pricing", {
  skip_if_not_installed("xgboost")
  df <- make_synth_t20_props_df(200L)
  # Inject real FM & Associate teams so seg6 covers FM/Assoc/Club cleanly
  df[, `:=`(
    team1 = ifelse(is_club >= 0.5, "Mumbai Indians", ifelse(seq_len(.N) %% 2L == 0L, "India", "Nepal")),
    team2 = ifelse(is_club >= 0.5, "Chennai Super Kings", ifelse(seq_len(.N) %% 2L == 0L, "Australia", "Uganda"))
  )]
  fit <- fit_cricket_t20_props_v2(df, seeds = 42L, nthread = 1L, min_oof_train = 80L)

  # 1. Zero-NA tier-anchored Elo imputation on NA-Elo rows (eliminates Oct-Dec 2026 NA catastrophe)
  te_na <- data.table::copy(df[1:4, !c("total_sixes", "pp1_runs", "inn1_runs")])
  te_na[, `:=`(
    is_club = c(0, 0, 0, 1),
    is_female = c(0, 1, 0, 0),
    team1 = c("India", "AUS Women", "Nepal", "Mumbai Indians"),
    team2 = c("Uganda", "SA Women", "Oman", "Chennai Super Kings"),
    bat1_elo = NA_real_, bwl1_elo = NA_real_,
    elo_bat1_diff = NA_real_, elo_abs_gap = NA_real_, elo_match_qual = NA_real_
  )]
  cl <- bouncer:::.t20_props_v2_clean_features(te_na, stats_ref = fit$defaults, seg6_defaults = fit$seg6_defaults)$dt
  expect_equal(cl$bat1_elo, c(1900, 1900, 1200, 1500), tolerance = 1e-12)
  expect_equal(cl$bwl1_elo, c(1200, 1900, 1200, 1500), tolerance = 1e-12)
  expect_equal(cl$elo_bat1_diff, c(700, 0, 0, 0), tolerance = 1e-12)
  expect_equal(cl$bat1_is_fm, c(1, 1, 0, 0), tolerance = 1e-12)
  expect_equal(cl$bwl1_is_fm, c(0, 1, 0, 0), tolerance = 1e-12)
  expect_equal(cl$fm_bat_minus_bwl, c(1, 0, 0, 0), tolerance = 1e-12)
  expect_equal(cl$seg6, c("M_intl_assoc", "F_intl_fm", "M_intl_assoc", "M_club"))

  # 2. Exact line_sd = sd / kappa relationship across Club and Intl (Wave 5 sharp-peer Intl kappa = 0.331)
  pr <- predict_cricket_t20_props_v2(fit, te_na, pre_toss = "never")
  k_inn_exp <- ifelse(te_na$is_club >= 0.5, 0.584, 0.331)
  k_pp_exp  <- ifelse(te_na$is_club >= 0.5, 0.900, 0.657)
  expect_equal(pr$inn1_runs_line_sd, pr$inn1_runs_sd / k_inn_exp, tolerance = 1e-12)
  expect_equal(pr$pp1_runs_line_sd,  pr$pp1_runs_sd  / k_pp_exp,  tolerance = 1e-12)
  expect_true(all(pr$inn1_runs_line_sd > pr$inn1_runs_sd))
  expect_true(all(pr$pp1_runs_line_sd  > pr$pp1_runs_sd))
  expect_true(all(is.finite(pr$inn1_runs_mu) & is.finite(pr$pp1_runs_mu)))

  # 3. Backward compatibility with legacy Wave 4 RDS (no w5_inn1_intl, intl kappa = 0.578)
  leg_w4 <- fit
  leg_w4$model_version <- "t20_props_v2_gbdt_stack"
  leg_w4$w5_inn1_intl <- NULL
  leg_w4$epistemic_kappa_inn1_intl <- NULL
  leg_w4$epistemic_kappa$inn1[["intl"]] <- 0.578
  pr_w4 <- predict_cricket_t20_props_v2(leg_w4, te_na, pre_toss = "never")
  k_w4_exp <- ifelse(te_na$is_club >= 0.5, 0.584, 0.578)
  expect_equal(pr_w4$inn1_runs_line_sd, pr_w4$inn1_runs_sd / k_w4_exp, tolerance = 1e-12)
  expect_true(all(pr_w4$model_version == "t20_props_v2_gbdt_stack"))
})


test_that("Wave 5: cross-gender venue pitch speed (v_xg_inn_180), toss physics, and host-country bat1_is_home", {
  # 1. Cross-gender venue pitch speed: Men's high-scoring club games at MCG boost Women's Intl v_xg_inn_180
  hist_xg <- data.table::data.table(
    match_id   = sprintf("xg_%02d", 1:14),
    match_date = as.Date("2026-01-01") + c(0:5, 0:5, 10, 10),
    venue      = c(rep("Melbourne Cricket Ground", 6), rep("Slow Ground", 6),
                   "Melbourne Cricket Ground", "Slow Ground"),
    team1      = c(rep("Melbourne Stars", 6), rep("Sydney Thunder", 6), "Australia", "India"),
    team2      = c(rep("Sydney Sixers", 6), rep("Perth Scorchers", 6), "England", "New Zealand"),
    is_female  = c(rep(0, 6), rep(0, 6), 1, 1),
    is_club    = c(rep(1, 6), rep(1, 6), 0, 0),
    pp1_runs   = c(rep(56, 6), rep(38, 6), 44, 34),
    inn1_runs  = c(rep(200, 6), rep(130, 6), 155, 120),
    jbb_inn1_mu = c(rep(160, 6), rep(160, 6), 145, 145)
  )
  # Add prior Women's Intl matches on earlier dates so F_intl_fm seg6_par_inn is established (~140)
  w_prior <- data.table::data.table(
    match_id   = sprintf("wp_%02d", 1:4),
    match_date = as.Date("2025-12-20") + 0:3,
    venue      = rep("Other Ground", 4),
    team1      = rep("Australia", 4),
    team2      = rep("England", 4),
    is_female  = rep(1, 4),
    is_club    = rep(0, 4),
    pp1_runs   = rep(40, 4),
    inn1_runs  = rep(140, 4),
    jbb_inn1_mu = rep(140, 4)
  )
  all_xg <- rbind(w_prior, hist_xg)
  vg1 <- bouncer:::.t20_props_build_vg365_causal(all_xg)

  # Strict causality: perturbing day-10 matches never changes day-10 or earlier v_xg_inn_180
  all_pert <- data.table::copy(all_xg)
  all_pert[17:18, `:=`(inn1_runs = 260, pp1_runs = 80)]
  vg2 <- bouncer:::.t20_props_build_vg365_causal(all_pert)
  expect_equal(vg1$v_xg_inn_180,  vg2$v_xg_inn_180,  tolerance = 1e-15)
  expect_equal(vg1$v_xg_inn_365,  vg2$v_xg_inn_365,  tolerance = 1e-15)
  expect_equal(vg1$v_xg_jres_180, vg2$v_xg_jres_180, tolerance = 1e-15)

  # Row 17 is Women's Intl at MCG (0 prior Women's matches -> vg_n_365 == 0, but 6 Men's games -> v_xg_n_180 > 5!)
  expect_equal(vg1$vg_n_365[17], 0.0, tolerance = 1e-12)
  expect_true(vg1$v_xg_n_180[17] > 5.0)
  expect_true(vg1$v_xg_inn_180[17] > vg1$seg6_par_inn[17] + 5.0)
  expect_true(vg1$v_xg_jres_180[17] > 5.0)
  # Row 18 is Women's Intl at Slow Ground -> v_xg_inn_180 strictly below MCG
  expect_true(vg1$v_xg_inn_180[17] > vg1$v_xg_inn_180[18] + 15.0)

  # Exact train/serve parity from lookup snapshot built strictly on rows 1:16
  vg_prior <- bouncer:::.t20_props_build_vg365_causal(all_xg[1:16])
  lk_xg <- list(
    vg365_seg6_latest  = vg_prior$seg6_latest,
    vg365_venue_latest = vg_prior$vg_latest,
    vg365_xg_latest    = vg_prior$xg_latest
  )
  live_xg <- bouncer:::.t20_props_score_vg365_from_lookups(
    vk_v        = normalise_cricket_venue_key(c("Melbourne Cricket Ground", "Slow Ground")),
    gender_v    = c("female", "female"),
    seg6_v      = c("F_intl_fm", "F_intl_fm"),
    match_dates = as.Date(c("2026-01-11", "2026-01-11")),
    lk          = lk_xg
  )
  expect_equal(live_xg$v_xg_inn_180,  vg1$v_xg_inn_180[17:18],  tolerance = 1e-12)
  expect_equal(live_xg$v_xg_inn_365,  vg1$v_xg_inn_365[17:18],  tolerance = 1e-12)
  expect_equal(live_xg$v_xg_jres_180, vg1$v_xg_jres_180[17:18], tolerance = 1e-12)

  # 2. Toss-decision physics (chose_bat_c, chose_bat_x_night, chose_bat_x_elo) & host-country bat1_is_home
  tf <- make_synth_t20_props_df(4L)
  tf[, `:=`(
    is_club       = c(0, 0, 0, 1),
    is_female     = c(0, 1, 0, 0),
    is_night_clean = c(1, 1, 0, 1),
    team1         = c("Australia", "ENG Women", "India", "Mumbai Indians"),
    team2         = c("India", "AUS Women", "England", "Chennai Super Kings"),
    country       = c("Australia", "UK", "United Arab Emirates", "India"),
    toss_winner   = c("Australia", "AUS Women", "India", "Mumbai Indians"),
    toss_decision = c("bat", "field", "bat", "bat"),
    bat1_elo      = c(2000, 1850, 1950, 1550),
    bwl1_elo      = c(1900, 1950, 1950, 1500),
    elo_bat1_diff = c(100, -100, 0, 50)
  )]
  cl_post <- bouncer:::.t20_props_v2_clean_features(tf, neutral_toss = FALSE)$dt
  expect_equal(cl_post$bat1_chose_bat,    c(1.0, 0.0, 1.0, 1.0), tolerance = 1e-12)
  expect_equal(cl_post$chose_bat_c,       c(0.5, -0.5, 0.5, 0.5), tolerance = 1e-12)
  expect_equal(cl_post$chose_bat_x_night, c(0.5, -0.5, 0.0, 0.5), tolerance = 1e-12)
  expect_equal(cl_post$chose_bat_x_elo,   c(0.5,  0.5, 0.0, 0.25), tolerance = 1e-12)
  expect_equal(cl_post$bat1_is_home,      c(1.0,  1.0, 0.0, 0.0), tolerance = 1e-12)

  cl_pre <- bouncer:::.t20_props_v2_clean_features(tf, neutral_toss = TRUE)$dt
  expect_equal(cl_pre$chose_bat_c,       rep(0.0, 4L), tolerance = 1e-12)
  expect_equal(cl_pre$chose_bat_x_night, rep(0.0, 4L), tolerance = 1e-12)
  expect_equal(cl_pre$chose_bat_x_elo,   rep(0.0, 4L), tolerance = 1e-12)

  # Swap involution preserves antisymmetry on bat1_is_home & pr2 columns
  tf_pr2 <- data.table::copy(cl_post)
  tf_pr2[, `:=`(
    bat1_pr2_wbat8 = c(0.4, 0.2, 0.5, 0.3), bat2_pr2_wbat8 = c(0.1, 0.6, 0.2, 0.4),
    bwl1_pr2_wbwl6 = c(0.2, 0.5, 0.3, 0.1), bwl2_pr2_wbwl6 = c(0.6, 0.1, 0.4, 0.2),
    bat1_pr2_shock = c(0.1, -0.1, 0.0, 0.2), bat2_pr2_shock = c(-0.2, 0.2, 0.1, -0.1),
    bwl1_pr2_shock = c(-0.1, 0.1, 0.2, 0.0), bwl2_pr2_shock = c(0.2, -0.2, -0.1, 0.1)
  )]
  tf_pr2[, `:=`(
    pr2_inn1_matchup   = bat1_pr2_wbat8 - bwl1_pr2_wbwl6,
    pr2_inn1_shock_net = bat1_pr2_shock - bwl1_pr2_shock
  )]
  sw_pr2 <- swap_t20_props_orientation(tf_pr2)
  expect_equal(sw_pr2$bat1_is_home, -tf_pr2$bat1_is_home, tolerance = 1e-15)
  expect_equal(sw_pr2$bat1_pr2_wbat8, tf_pr2$bat2_pr2_wbat8, tolerance = 1e-15)
  expect_equal(sw_pr2$pr2_inn1_matchup, sw_pr2$bat1_pr2_wbat8 - sw_pr2$bwl1_pr2_wbwl6, tolerance = 1e-15)
  expect_equal(swap_t20_props_orientation(sw_pr2), tf_pr2, tolerance = 1e-15)
})


test_that("Wave 5: Elite-vs-Associate decoupled Intl Inn1 head, zero Club/PP1 regression, line_sd monotonicity, and RDS parity", {
  skip_if_not_installed("xgboost")
  df <- make_synth_t20_props_df(320L, seed = 20270101L)
  n <- nrow(df)
  # Populate all 6 seg6 regimes cleanly (M_club, F_club, M_intl_fm, F_intl_fm, M_intl_assoc, F_intl_assoc)
  sg_cycle <- rep(c("M_club", "F_club", "M_intl_fm", "F_intl_fm", "M_intl_assoc", "F_intl_assoc"), length.out = n)
  df[, `:=`(
    is_club   = as.numeric(sg_cycle %in% c("M_club", "F_club")),
    is_female = as.numeric(sg_cycle %in% c("F_club", "F_intl_fm", "F_intl_assoc")),
    team1     = ifelse(sg_cycle %in% c("M_club", "F_club"), "Mumbai Indians",
                       ifelse(sg_cycle %in% c("M_intl_fm", "F_intl_fm"), "India", "Nepal")),
    team2     = ifelse(sg_cycle %in% c("M_club", "F_club"), "Sydney Sixers",
                       ifelse(sg_cycle %in% c("M_intl_fm", "F_intl_fm"), "Australia", "Oman")),
    venue     = rep(c("Melbourne Cricket Ground", "Wankhede Stadium", "Dubai International Cricket Stadium", "Kennington Oval"), length.out = n),
    country   = ifelse(sg_cycle %in% c("M_intl_fm", "F_intl_fm"), "India", "Nepal"),
    bat1_pr2_wbat8 = rnorm(n, 0.2, 0.3),
    bwl1_pr2_wbwl6 = rnorm(n, 0.1, 0.3),
    bat2_pr2_wbat8 = rnorm(n, 0.2, 0.3),
    bwl2_pr2_wbwl6 = rnorm(n, 0.1, 0.3),
    bat1_pr2_stars = sample(0:5, n, replace = TRUE),
    bwl1_pr2_stars = sample(0:4, n, replace = TRUE),
    bat2_pr2_stars = sample(0:5, n, replace = TRUE),
    bwl2_pr2_stars = sample(0:4, n, replace = TRUE),
    bat1_pr2_shock = rnorm(n, 0, 0.1),
    bwl1_pr2_shock = rnorm(n, 0, 0.1),
    bat2_pr2_shock = rnorm(n, 0, 0.1),
    bwl2_pr2_shock = rnorm(n, 0, 0.1)
  )]
  df[, inn1_runs := pmax(55.0, round(inn1_runs + 18.0 * (bat1_pr2_wbat8 - bwl1_pr2_wbwl6)))]

  fit <- fit_cricket_t20_props_v2(df, seeds = c(42L, 101L), nthread = 2L, min_oof_train = 80L)
  expect_false(is.null(fit$w5_inn1_intl))
  expect_equal(fit$w5_inn1_intl$blend_w_resid, 0.50, tolerance = 1e-12)
  expect_equal(fit$w5_inn1_intl$regime_specs$F_intl_fm$w_primary, 3.0, tolerance = 1e-12)
  expect_equal(fit$w5_inn1_intl$regime_specs$F_intl_fm$w_borrow,  0.50, tolerance = 1e-12)
  expect_equal(fit$w5_inn1_intl$regime_specs$M_intl_fm$w_primary, 3.0, tolerance = 1e-12)
  expect_equal(fit$w5_inn1_intl$regime_specs$M_intl_fm$w_borrow,  0.40, tolerance = 1e-12)
  expect_true(all(!vapply(fit$w5_inn1_intl$resid_ridge,  is.null, logical(1L))))
  expect_true(all(!vapply(fit$w5_inn1_intl$direct_ridge, is.null, logical(1L))))

  te <- df[1:18, !c("total_sixes", "pp1_runs", "inn1_runs")]
  p_w5 <- predict_cricket_t20_props_v2(fit, te, pre_toss = "never")

  # 1. Zero regression on Club/Franchise inn1_runs, ALL pp1_runs, and ALL total_sixes
  fit_no_w5 <- fit
  fit_no_w5$w5_inn1_intl <- NULL
  p_base <- predict_cricket_t20_props_v2(fit_no_w5, te, pre_toss = "never")
  club_m <- te$is_club >= 0.5
  intl_m <- te$is_club < 0.5
  expect_equal(p_w5$inn1_runs_mu[club_m], p_base$inn1_runs_mu[club_m], tolerance = 1e-12)
  expect_equal(p_w5$pp1_runs_mu,          p_base$pp1_runs_mu,          tolerance = 1e-12)
  expect_equal(p_w5$total_sixes_mu,       p_base$total_sixes_mu,       tolerance = 1e-12)
  # International inn1_runs actively routes through decoupled Wave 5 head
  expect_true(any(abs(p_w5$inn1_runs_mu[intl_m] - p_base$inn1_runs_mu[intl_m]) > 1e-3))

  # 2. line_sd monotonicity & sharper Intl epistemic damping (1/0.331 > 1/0.584)
  expect_true(all(is.finite(p_w5$inn1_runs_line_sd) & p_w5$inn1_runs_line_sd > p_w5$inn1_runs_sd))
  ratio_intl <- p_w5$inn1_runs_line_sd[intl_m] / p_w5$inn1_runs_sd[intl_m]
  ratio_club <- p_w5$inn1_runs_line_sd[club_m] / p_w5$inn1_runs_sd[club_m]
  expect_equal(ratio_intl, rep(1.0 / 0.331, sum(intl_m)), tolerance = 1e-12)
  expect_equal(ratio_club, rep(1.0 / 0.584, sum(club_m)), tolerance = 1e-12)
  expect_true(all(ratio_intl > ratio_club))

  # 3. Exact pre-toss symmetry on International & Club rows with pr2 + bat1_is_home
  pa <- predict_cricket_t20_props_v2(fit, te, pre_toss = "always")
  pb <- predict_cricket_t20_props_v2(fit, swap_t20_props_orientation(te), pre_toss = "always")
  expect_equal(pa$inn1_runs_mu,      pb$inn1_runs_mu,      tolerance = 1e-12)
  expect_equal(pa$inn1_runs_line_sd, pb$inn1_runs_line_sd, tolerance = 1e-12)

  # 4. Full UBJ RDS serialization round-trip preserves Wave 5 International predictions bit-for-bit
  tmp_rds <- tempfile(fileext = ".rds")
  on.exit(unlink(tmp_rds), add = TRUE)
  save_cricket_t20_props_v2(fit, tmp_rds)
  p_load <- predict_cricket_t20_props_v2(load_cricket_t20_props_v2(tmp_rds), te, pre_toss = "never")
  p_raw  <- predict_cricket_t20_props_v2(readRDS(tmp_rds), te, pre_toss = "never")
  expect_equal(p_load$inn1_runs_mu,      p_w5$inn1_runs_mu,      tolerance = 1e-12)
  expect_equal(p_load$inn1_runs_line_sd, p_w5$inn1_runs_line_sd, tolerance = 1e-12)
  expect_equal(p_raw$inn1_runs_mu,       p_w5$inn1_runs_mu,      tolerance = 1e-12)
})

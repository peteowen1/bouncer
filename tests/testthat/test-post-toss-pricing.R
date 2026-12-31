test_that("adjust_cricket_prob_for_toss is zero-shift on NA toss and strictly orientation-antisymmetric", {
  na_res <- adjust_cricket_prob_for_toss(0.62, toss_winner = NA, toss_decision = NA, venue_chase_rate = 0.65, venue_matches = 40, dew_index = 1.5)
  expect_equal(na_res$p_team1, 0.62, tolerance = 1e-12)
  expect_equal(na_res$toss_logit_shift, 0.0)
  expect_true(is.na(na_res$team1_bats_first))

  # Team 1 wins toss & fields (team1 chases) vs swapping team1 <-> team2 (team2 wins toss & fields)
  r_a <- adjust_cricket_prob_for_toss(0.60, toss_winner = "team1", toss_decision = "field",
                                      venue_chase_rate = 0.62, venue_matches = 50, dew_index = 1.2, swing_index = 0.5)
  r_b <- adjust_cricket_prob_for_toss(0.40, toss_winner = "team2", toss_decision = "field",
                                      venue_chase_rate = 0.62, venue_matches = 50, dew_index = 1.2, swing_index = 0.5)
  expect_gt(r_a$p_team1, 0.60)
  expect_equal(r_a$p_team1 + r_b$p_team1, 1.0, tolerance = 1e-10)
  expect_equal(r_a$toss_logit_shift, -r_b$toss_logit_shift, tolerance = 1e-10)
})

test_that("compute_confirmed_xi_delta detects star batter drop and reprice_cricket_post_toss stays symmetric", {
  ratings <- data.frame(
    player_id = paste0("p", 1:12),
    bat_raa = c(0.90, 0.40, 0.35, 0.30, 0.25, 0.20, 0.05, 0.02, 0.0, 0.0, 0.0, -0.20),
    bowl_raa = c(0.0, 0.0, 0.0, 0.0, 0.10, 0.20, 0.35, 0.40, 0.45, 0.50, 0.55, 0.0)
  )
  exp_xi <- paste0("p", 1:11)
  conf_xi <- c(paste0("p", 2:11), "p12") # star batter p1 out, tailender p12 in

  dx <- compute_confirmed_xi_delta(conf_xi, exp_xi, ratings)
  expect_equal(dx$n_changes, 1L)
  expect_equal(dx$outs, "p1")
  expect_equal(dx$ins, "p12")
  expect_lt(dx$delta_bat, -0.10)
  expect_equal(dx$delta_bowl, 0.0, tolerance = 1e-10)

  rp1 <- reprice_cricket_post_toss(0.55, toss_winner = "team1", toss_decision = "bat",
                                   venue_chase_rate = 0.58, venue_matches = 30,
                                   xi_delta_team1_bat = dx$delta_bat)
  rp2 <- reprice_cricket_post_toss(0.45, toss_winner = "team2", toss_decision = "bat",
                                   venue_chase_rate = 0.58, venue_matches = 30,
                                   xi_delta_team2_bat = dx$delta_bat)
  expect_lt(rp1$p_team1, 0.55)
  expect_equal(rp1$p_team1 + rp2$p_team1, 1.0, tolerance = 1e-10)

  # T20 XI age bias (younger XI boosted) + B2B fatigue penalty are strictly antisymmetric; ODI gates age bias off
  t20_a <- reprice_cricket_post_toss(0.50, xi_age_diff = -3.0, b2b_diff = -1.0, format = "t20")
  t20_b <- reprice_cricket_post_toss(0.50, xi_age_diff =  3.0, b2b_diff =  1.0, format = "t20")
  expect_gt(t20_a$p_team1, 0.50)
  expect_equal(t20_a$p_team1 + t20_b$p_team1, 1.0, tolerance = 1e-12)
  # Exact Tune <=2024 calibrated T20 context slopes: xi_age_beta = -0.0070, b2b_beta = -0.0275
  expect_equal(t20_a$context_logit_shift, (-0.0070) * (-3.0) + (-0.0275) * (-1.0), tolerance = 1e-12)

  odi_age <- reprice_cricket_post_toss(0.50, xi_age_diff = -3.0, b2b_diff = 0.0, format = "odi")
  expect_equal(odi_age$p_team1, 0.50, tolerance = 1e-12)

  # ODI calibrated b2b_beta = -0.0292 and ODI dew_beta = 0.0 (no uncalibrated dew over-shift)
  odi_b2b <- reprice_cricket_post_toss(0.50, toss_winner = "team1", toss_decision = "field",
                                       venue_chase_rate = 0.50, venue_matches = 40,
                                       dew_index = 2.0, swing_index = 0.0,
                                       b2b_diff = 1.0, format = "odi")
  expect_equal(odi_b2b$toss_logit_shift, 0.0, tolerance = 1e-12)
  expect_equal(odi_b2b$context_logit_shift, -0.0292, tolerance = 1e-12)

  # Calibrated venue_chase_beta = 0.107 (T20) prevents unscaled 1.0x over-shift
  t20_vc <- adjust_cricket_prob_for_toss(0.50, toss_winner = "team1", toss_decision = "field",
                                         venue_chase_rate = 0.62, venue_matches = 40,
                                         dew_index = 0.0, swing_index = 0.0, format = "t20")
  expect_equal(t20_vc$toss_logit_shift, 0.107 * stats::qlogis(0.58), tolerance = 1e-12)
  expect_lt(abs(t20_vc$p_team1 - 0.50), 0.02)

  # Cloud-cover swing_beta is retired to 0.0 by default (zero chasing-side shift for any swing_index)
  for (fmt in c("t20", "odi")) {
    sw_def <- adjust_cricket_prob_for_toss(0.55, toss_winner = "team1", toss_decision = "field",
                                           venue_chase_rate = 0.50, venue_matches = 40,
                                           dew_index = 0.0, swing_index = 0.95, format = fmt)
    expect_equal(sw_def$toss_logit_shift, 0.0, tolerance = 1e-12)
    expect_equal(sw_def$p_team1, 0.55, tolerance = 1e-12)
    rp_def <- reprice_cricket_post_toss(0.55, toss_winner = "team1", toss_decision = "field",
                                        venue_chase_rate = 0.50, venue_matches = 40,
                                        dew_index = 0.0, swing_index = 0.95, format = fmt)
    expect_equal(rp_def$toss_logit_shift, 0.0, tolerance = 1e-12)
    # Explicit swing_beta override still works for ablation
    sw_ov <- adjust_cricket_prob_for_toss(0.55, toss_winner = "team1", toss_decision = "field",
                                          venue_chase_rate = 0.50, venue_matches = 40,
                                          dew_index = 0.0, swing_index = 0.50,
                                          swing_beta = 0.04, format = fmt)
    expect_equal(sw_ov$toss_logit_shift, 0.02, tolerance = 1e-12)
  }
})

test_that("compute_phase_xi_raa supports ODI phase boundaries (0-9 / 10-39 / 40-49)", {
  br <- data.frame(
    match_date = as.Date("2025-01-01"),
    over_number = c(2L, 8L, 25L, 45L), # over 8 is PP in ODI, mid in T20
    batter_id = rep("b1", 4),
    bowler_id = rep("w1", 4),
    raa = c(0.40, 0.40, 0.05, 0.30)
  )
  sq <- data.frame(match_id = "m1", team = "AUS", player_id = c("b1", "w1"), match_date = as.Date("2025-02-01"))
  t20_res <- compute_phase_xi_raa(br, sq, pseudo_balls = 10, format = "t20")
  odi_res <- compute_phase_xi_raa(br, sq, pseudo_balls = 10, format = "odi")
  # In ODI, over 8 counts in PP so PP batting RAA is higher than in T20
  expect_gt(odi_res$ph_bat_pp_top5[1], t20_res$ph_bat_pp_top5[1])
})

test_that("compute_dew_night_index resolves local start hour, night flag, and dew_night_idx", {
  # Mumbai (~72.88E => +4.86h): 14:00 UTC = ~18:52 local (Night T20); 05:00 UTC = ~09:52 local (Day T20)
  res_t20 <- compute_dew_night_index(
    start_time = c("2025-04-12T14:00:00.000Z", "2025-04-12T05:00:00.000Z", NA_character_),
    longitude = c(72.88, 72.88, 72.88),
    humidity_mean = c(85.0, 85.0, 85.0),
    format = "t20",
    hum_center = 70.0,
    hum_scale = 15.0
  )
  expect_equal(res_t20$is_night, c(1, 0, NA_real_))
  expect_equal(res_t20$dew_night_idx, c(1.0, 0.0, 0.0), tolerance = 1e-12)

  # ODI Day/Night starting 08:30 UTC in Mumbai (~13:22 local) is classified as is_night = 1
  res_odi <- compute_dew_night_index(
    start_time = c("2025-10-12T08:30:00.000Z", "2025-10-12T04:00:00.000Z"),
    longitude = c(72.88, 72.88),
    humidity_mean = c(85.0, NA_real_),
    format = "odi"
  )
  expect_equal(res_odi$is_night, c(1, 0))
  expect_equal(res_odi$dew_night_idx, c(1.0, 0.0), tolerance = 1e-12)
})

test_that("is_cricket_dew_belt_country identifies evening-dew regions cleanly", {
  res <- is_cricket_dew_belt_country(c("India", "United Arab Emirates", "UAE", "Sri Lanka", "Australia", "England", "New Zealand", NA))
  expect_equal(res, c(TRUE, TRUE, TRUE, TRUE, TRUE, FALSE, FALSE, FALSE))
})

test_that("add_cricket_venue_dew_features is strictly causal, same-day isolated, cutoff-safe, and antisymmetric", {
  df <- data.frame(
    match_id = c("m1", "m2", "m3", "m4"),
    match_date = as.Date(c("2023-05-01", "2023-05-01", "2023-05-10", "2024-06-01")),
    venue = rep("Wankhede Stadium, Mumbai", 4),
    team1 = c("IND", "MI", "IND", "IND"),
    team2 = c("AUS", "CSK", "AUS", "ENG"),
    toss_winner = c("IND", "CSK", "IND", "ENG"),
    toss_decision = c("field", "field", "bat", "field"),
    outcome_winner = c("IND", "CSK", "IND", "ENG"),
    start_time = c("2023-05-01T08:30:00.000Z", "2023-05-01T08:30:00.000Z",
                   "2023-05-10T04:00:00.000Z", "2024-06-01T08:30:00.000Z"),
    longitude = rep(72.82, 4),
    country = rep("India", 4),
    inn1_runs = c(320, 180, 260, 410),
    inn1_overs = c(50, 50, 50, 50),
    inn1_wkts = c(6, 10, 8, 2),
    legal_balls = c(600, 580, 600, 600),
    boundaries = c(70, 35, 50, 110),
    sixes = c(18, 4, 10, 32),
    stringsAsFactors = FALSE
  )

  out <- add_cricket_venue_dew_features(df, format = "odi", fit_cutoff_date = as.Date("2024-01-01"))

  # Same-day isolation: m1 and m2 on 2023-05-01 must both see ZERO prior venue matches
  expect_equal(out$v_prior_n[1:2], c(0, 0))
  expect_equal(out$v_par_eb[1], out$v_par_eb[2], tolerance = 1e-12)
  # m3 on 2023-05-10 sees exactly both 2023-05-01 matches
  expect_equal(out$v_prior_n[3], 2)
  expect_equal(out$v_prior_n[4], 3)

  # Day-Night detection: 08:30Z in Mumbai (~13:21 local) is D/N (1); 04:00Z (~08:51 local) is Day (0)
  expect_equal(out$is_night, c(1, 1, 0, 1))
  expect_equal(out$is_dew_belt, c(1, 1, 1, 1))

  # Zero future leakage + cutoff isolation: changing m4 (post-cutoff 2024) outcomes/runs/sixes
  # MUST NOT change a single value in rows 1..3
  df_mut <- df
  df_mut$outcome_winner[4] <- "IND"
  df_mut$inn1_runs[4] <- 100
  df_mut$sixes[4] <- 0
  df_mut$boundaries[4] <- 5
  out_mut <- add_cricket_venue_dew_features(df_mut, format = "odi", fit_cutoff_date = as.Date("2024-01-01"))
  for (cc in c("v_cr_eb", "v_dn_cr_lgt", "v_par_eb", "z_v_par", "z_v_bnd", "z_v_six",
               "chase_x_night", "chase_x_night_dew_belt", "chase_x_v_dn_lgt", "chase_x_v_par")) {
    expect_equal(out[[cc]][1:3], out_mut[[cc]][1:3], tolerance = 1e-12)
  }

  # Exact orientation antisymmetry under team1 <-> team2 swap
  df_sw <- df
  df_sw$team1 <- df$team2
  df_sw$team2 <- df$team1
  out_sw <- add_cricket_venue_dew_features(df_sw, format = "odi", fit_cutoff_date = as.Date("2024-01-01"))
  for (cc in c("chasing_side", "chase_x_night", "chase_x_night_dew_belt",
               "chase_x_v_dn_lgt", "chase_x_v_par", "chase_x_v_bnd", "chase_x_v_six")) {
    expect_equal(out[[cc]], -out_sw[[cc]], tolerance = 1e-12)
  }
})

test_that("load_odi_pr2_snapshots merges pre-2023 backfill and live DuckDB snapshots with strict precedence", {
  skip_if_not_installed("duckdb")
  skip_if_not_installed("arrow")

  con_mem <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  on.exit(DBI::dbDisconnect(con_mem, shutdown = TRUE), add = TRUE)

  db_rows <- data.frame(
    format = c("odi", "odi", "t20"),
    player_id = c("p1", "p1", "p2"),
    gender = c("male", "male", "male"),
    role = c("batter", "batter", "batter"),
    as_at = as.Date(c("2023-01-01", "2023-02-01", "2023-01-01")),
    rating = c(1.5, 1.6, 2.0),
    stringsAsFactors = FALSE
  )
  DBI::dbWriteTable(con_mem, "player_rating_v2_snapshots", db_rows)

  bf_rows <- data.frame(
    player_id = c("p1", "p1", "p1"),
    gender = c("male", "male", "male"),
    role = c("batter", "batter", "batter"),
    snap_date = as.Date(c("2015-01-01", "2022-07-01", "2023-01-01")),
    rating = c(0.9, 1.2, 99.0), # 2023-01-01 row must be ignored (< cutoff_date)
    stringsAsFactors = FALSE
  )
  tmp_pq <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_pq), add = TRUE)
  arrow::write_parquet(bf_rows, tmp_pq)

  res <- load_odi_pr2_snapshots(conn = con_mem, backfill_path = tmp_pq)
  expect_equal(nrow(res), 4L)
  expect_equal(res$snap_date, as.Date(c("2015-01-01", "2022-07-01", "2023-01-01", "2023-02-01")))
  # Live DB 2023-01-01 (1.5) strictly wins over backfill 2023-01-01 (99.0); t20 excluded
  expect_equal(res$rating[res$snap_date == as.Date("2023-01-01")], 1.5, tolerance = 1e-12)
  expect_false("p2" %in% res$player_id)
})

test_that("score_cricket_t15m_reprice is zero-shift on NA, strictly antisymmetric, and computes market EV", {
  # Exact zero shift when toss is NA and all XI/context deltas are 0
  z_t20 <- score_cricket_t15m_reprice(0.58, format = "t20")
  expect_equal(z_t20$p_team1, 0.58, tolerance = 1e-12)
  expect_equal(z_t20$total_logit_shift, 0.0, tolerance = 1e-12)
  expect_true(is.na(z_t20$team1_bats_first))

  # Exact orientation antisymmetry under team1 <-> team2 swap for both T20 and ODI
  for (fmt in c("t20", "odi")) {
    a <- score_cricket_t15m_reprice(
      p_team1_pre = 0.60, format = fmt,
      toss_winner = "team1", toss_decision = "field",
      v_cr_lgt = 0.25, v_dn_cr_lgt = 0.30, is_night = 1, is_dew_belt = 1, z_v_par = -0.5,
      d_pr2_bat6 = 0.8, d_pr2_bwl5 = 1.2, d_pr2_star1_bat = 1.5, d_pr2_star1_bwl = 2.0,
      d_ph_bat = 0.04, d_ph_bwl = 0.03, d_spin_x_venue = 0.02,
      xi_age_diff = -2.0, b2b_diff = -1.0,
      odds_team1 = 1.75, odds_team2 = 2.20, commission = 0.02
    )
    b <- score_cricket_t15m_reprice(
      p_team1_pre = 0.40, format = fmt,
      toss_winner = "team2", toss_decision = "field",
      v_cr_lgt = 0.25, v_dn_cr_lgt = 0.30, is_night = 1, is_dew_belt = 1, z_v_par = -0.5,
      d_pr2_bat6 = -0.8, d_pr2_bwl5 = -1.2, d_pr2_star1_bat = -1.5, d_pr2_star1_bwl = -2.0,
      d_ph_bat = -0.04, d_ph_bwl = -0.03, d_spin_x_venue = -0.02,
      xi_age_diff = 2.0, b2b_diff = 1.0,
      odds_team1 = 2.20, odds_team2 = 1.75, commission = 0.02
    )
    expect_equal(a$p_team1 + b$p_team1, 1.0, tolerance = 1e-12)
    expect_equal(a$toss_logit_shift, -b$toss_logit_shift, tolerance = 1e-12)
    expect_equal(a$xi_logit_shift, -b$xi_logit_shift, tolerance = 1e-12)
    expect_equal(a$context_logit_shift, -b$context_logit_shift, tolerance = 1e-12)
    expect_equal(a$total_logit_shift, -b$total_logit_shift, tolerance = 1e-12)
    expect_gt(a$xi_logit_shift, 0.0)
    expect_false(is.null(a$market))
    expect_equal(a$market$edge_team1_pp, -b$market$edge_team1_pp, tolerance = 1e-6)
  }

  # ODI gates xi_age_diff off cleanly
  odi_age <- score_cricket_t15m_reprice(0.50, format = "odi", xi_age_diff = -4.0)
  expect_equal(odi_age$context_logit_shift, 0.0, tolerance = 1e-12)
})


test_that("load_t20_pr2_snapshots merges pre-2023 backfill, enforces cutoff, and aligns mixed ESPN/hex8 IDs", {
  skip_if_not_installed("duckdb")
  skip_if_not_installed("arrow")

  con <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  # Seed synthetic main.player_rating_v2_snapshots with hex8 Cricsheet IDs (2023+)
  DBI::dbExecute(con, "
    CREATE TABLE main.player_rating_v2_snapshots (
      format VARCHAR, gender VARCHAR, role VARCHAR,
      as_at DATE, player_id VARCHAR, rating DOUBLE
    )
  ")
  DBI::dbExecute(con, "
    INSERT INTO main.player_rating_v2_snapshots VALUES
      ('t20', 'male', 'batter', DATE '2023-01-01', 'ba607b88', 5.5),
      ('t20', 'male', 'bowler', DATE '2023-01-01', 'c1111111', 3.2),
      ('odi', 'male', 'batter', DATE '2023-01-01', 'ba607b88', 6.1)
  ")

  # Seed crosswalk in cricsheet_archive.people_register
  DBI::dbExecute(con, "CREATE SCHEMA cricsheet_archive")
  DBI::dbExecute(con, "
    CREATE TABLE cricsheet_archive.people_register (
      identifier VARCHAR, key_cricinfo VARCHAR, name VARCHAR, unique_name VARCHAR
    )
  ")
  DBI::dbExecute(con, "
    INSERT INTO cricsheet_archive.people_register VALUES
      ('ba607b88', '253802', 'V Kohli', 'V Kohli'),
      ('c1111111', '625383', 'JJ Bumrah', 'JJ Bumrah')
  ")

  # Write temporary pre-2023 backfill parquet using numeric ESPN IDs (including one >= cutoff row that must be dropped)
  tmp_bf <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_bf), add = TRUE)
  bf_dt <- data.table::data.table(
    player_id = c("253802", "625383", "253802"),
    gender    = c("male", "male", "male"),
    role      = c("batter", "bowler", "batter"),
    snap_date = as.Date(c("2022-10-01", "2022-10-01", "2023-01-01")),
    rating    = c(4.8, 2.9, 99.9)
  )
  arrow::write_parquet(bf_dt, tmp_bf)

  res <- load_t20_pr2_snapshots(conn = con, backfill_path = tmp_bf, cutoff_date = as.Date("2023-01-01"))
  expect_true(data.table::is.data.table(res))
  expect_equal(nrow(res), 4L)
  # All IDs must be aligned to one consistent numeric ESPN scheme (never mixed hex8 + numeric)
  expect_equal(detect_player_id_scheme(res$player_id), "espn")
  expect_true(all(res$player_id %in% c("253802", "625383")))
  # Cutoff precedence: 2023-01-01 must come from DB (5.5), NOT backfill (99.9)
  expect_equal(res[player_id == "253802" & snap_date == as.Date("2023-01-01")]$rating, 5.5, tolerance = 1e-12)
  expect_equal(res[player_id == "253802" & snap_date == as.Date("2022-10-01")]$rating, 4.8, tolerance = 1e-12)

  # load_format_pr2_snapshots("t20") delegates cleanly and degrades to parquet fallback when DB table is absent
  res_live <- load_format_pr2_snapshots("t20", conn = con, backfill_path = tmp_bf)
  expect_equal(nrow(res_live), 4L)
  con_empty <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  on.exit(DBI::dbDisconnect(con_empty, shutdown = TRUE), add = TRUE)
  res_fb <- load_format_pr2_snapshots("t20", conn = con_empty, backfill_path = tmp_bf)
  expect_equal(nrow(res_fb), 3L)
})

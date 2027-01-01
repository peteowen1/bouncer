test_that("is_franchise_t20_match admits Franchise T20 leagues and fences off Associates, Intl T20Is, and non-T20s", {
  # Major Men's & Women's Franchise T20 leagues MUST be admitted
  fran_events <- c(
    "Indian Premier League",
    "Women's Premier League",
    "Big Bash League",
    "Women's Big Bash League",
    "SA20",
    "Caribbean Premier League",
    "Women's Caribbean Premier League",
    "Pakistan Super League",
    "Major League Cricket",
    "Bangladesh Premier League",
    "International League T20",
    "Lanka Premier League",
    "Vitality Blast",
    "Vitality Blast Women",
    "The Hundred Men's Competition",
    "The Hundred Women's Competition",
    "Super Smash",
    "Women's Super Smash",
    "CSA T20 Challenge",
    "Nepal Premier League",
    "Global T20 Canada"
  )
  expect_true(all(is_franchise_t20_match(event_name = fran_events)))

  # Team-name fallback (including Women's franchise sides with trailing 'Women')
  expect_true(is_franchise_t20_match(team1 = "Mumbai Indians", team2 = "Chennai Super Kings"))
  expect_true(is_franchise_t20_match(team1 = "Sydney Sixers Women", team2 = "Sydney Thunder Women", gender = "female"))
  expect_true(is_franchise_t20_match(team1 = "Oval Invincibles", team2 = "Southern Brave"))

  # Strictly fence off Associate T20Is
  expect_false(is_franchise_t20_match(event_name = "ICC Men's T20 World Cup Sub Regional Africa Qualifier",
                                      team1 = "Uganda", team2 = "Kenya"))
  expect_false(is_franchise_t20_match(team1 = "Nepal", team2 = "UAE"))
  expect_false(is_franchise_t20_match(team1 = "USA", team2 = "Canada"))
  expect_false(is_franchise_t20_match(event_name = "Gulf T20I Championship", team1 = "Oman", team2 = "Kuwait"))

  # Strictly fence off Women's International T20Is
  expect_false(is_franchise_t20_match(event_name = "ICC Women's T20 World Cup",
                                      team1 = "Australia Women", team2 = "India Women", gender = "female"))
  expect_false(is_franchise_t20_match(event_name = "Kwibuka Women's Twenty20 Tournament",
                                      team1 = "Rwanda Women", team2 = "Kenya Women", gender = "female"))
  expect_false(is_franchise_t20_match(event_name = "Women's Asia Cup",
                                      team1 = "Thailand Women", team2 = "Sri Lanka Women", gender = "female"))
  expect_false(is_franchise_t20_match(team1 = "Australia Women", team2 = "England Women", gender = "female"))

  # Strictly fence off Men's International T20Is (IT20 / international team_type / bilateral)
  expect_false(is_franchise_t20_match(event_name = "Sri Lanka tour of New Zealand",
                                      team1 = "New Zealand", team2 = "Sri Lanka"))
  expect_false(is_franchise_t20_match(event_name = "Indian Premier League", match_type = "IT20"))
  expect_false(is_franchise_t20_match(team1 = "Australia", team2 = "India", team_type = "international"))

  # Strictly fence off non-T20 formats and youth/dev fixtures
  expect_false(is_franchise_t20_match(event_name = "Big Bash League", match_type = "ODI"))
  expect_false(is_franchise_t20_match(event_name = "Sheffield Shield", team_type = "club"))
  expect_false(is_franchise_t20_match(event_name = "Ranji Trophy", team1 = "Mumbai", team2 = "Tamil Nadu", team_type = "club"))
  expect_false(is_franchise_t20_match(event_name = "ICC Under-19 World Cup", team1 = "India Under-19s", team2 = "Australia Under-19s"))

  # Missing/ambiguous inputs default safely to FALSE
  expect_false(is_franchise_t20_match(event_name = NA_character_, team1 = NA_character_, team2 = NA_character_))
  expect_identical(is_franchise_t20_match(), logical(0L))
})


test_that("compute_t20_confirmed_xi_features uses q25 debut imputation, ball-share weights, and exact symmetry", {
  pr2 <- data.frame(
    player_id = paste0("p", 1:25),
    gender    = rep("male", 25L),
    bat_r     = seq(-2.0, 4.0, length.out = 25L),
    bwl_r     = seq(3.5, -1.5, length.out = 25L),
    stringsAsFactors = FALSE
  )
  # Include an unrated debutant ("rookie_1") in Team 1's confirmed XI
  xi1  <- c(paste0("p", 15:24), "rookie_1")
  xi2  <- paste0("p", 1:11)
  exp1 <- paste0("p", 14:24)
  exp2 <- paste0("p", 1:11)

  f_ab <- compute_t20_confirmed_xi_features(xi1, xi2, pr2, gender = "male",
                                            expected_xi_team1 = exp1, expected_xi_team2 = exp2)
  f_ba <- compute_t20_confirmed_xi_features(xi2, xi1, pr2, gender = "male",
                                            expected_xi_team1 = exp2, expected_xi_team2 = exp1)

  expect_true(f_ab$xi_confirmed)
  expect_true(f_ab$has_any_pr2)
  expect_gt(f_ab$pr2_wbat8_diff, 0.0)   # Team 1 has much higher batting ratings
  expect_lt(f_ab$pr2_wbwl6_diff, 0.0)   # Team 2 has higher bowling ratings
  expect_lt(f_ab$pr2_cov_diff, 0.0)     # Team 1 has 10/11 rated vs Team 2 11/11
  expect_gt(f_ab$xi_turnover_diff, 0.0) # Team 1 changed 1 player vs Team 2 0 changes

  anti_fields <- c(
    "pr2_wbat8_diff", "pr2_wbwl6_diff", "pr2_bat11_diff", "pr2_bwl11_diff",
    "xi_stars_diff", "xi_front_bwl_diff", "pr2_cov_diff", "xi_turnover_diff"
  )
  for (nm in anti_fields) {
    expect_equal(f_ab[[nm]] + f_ba[[nm]], 0.0, tolerance = 1e-12, info = nm)
  }
})


test_that("predict_t20_post_toss_xi_match_odds matches 14_locked_2025_2026_oneshot.R on locked 2025 fixtures", {
  # Exact locked 2025-2026 fixture rows from 14_locked_2025_2026_oneshot.R / locked_2025_2026_preds.parquet
  fixtures <- data.frame(
    match_id           = c("1443074", "1443075", "1443079", "1452561", "1443545"),
    event_name         = c("Big Bash League", "Big Bash League", "Big Bash League",
                           "Women's Super Smash", "Sri Lanka tour of New Zealand"),
    is_club            = c(1, 1, 1, 1, 0),
    is_female          = c(0, 0, 0, 1, 0),
    t1_fm              = c(FALSE, FALSE, FALSE, FALSE, TRUE),
    t2_fm              = c(FALSE, FALSE, FALSE, FALSE, TRUE),
    has_toss           = c(TRUE, TRUE, TRUE, TRUE, TRUE),
    chasing_side       = c(-1, -1, -1, -1, -1),
    chase_x_venue_eb   = c(0.0863494692391, 0.116137818352, -0.230244875994, 0.0950824671934, 0.356579343322),
    chase_x_ev45_chase = c(-0.363553700647, -0.363553700647, -0.429975739592, -0.114647867531, 0.276082389005),
    is_night_clean     = c(0, 1, 1, 0, 0),
    humidity_mean      = c(NA_real_, NA_real_, 41.0, NA_real_, NA_real_),
    p_team1_pre        = c(0.439789559385, 0.627638598710, 0.486323073538, 0.602212246190, 0.403255135395),
    stringsAsFactors   = FALSE
  )
  expected_p_a3 <- c(0.397140700099, 0.612768272020, 0.626858107220, 0.566572996662, 0.393403345194)

  # 1. Exact parity in post_toss_head mode (including humid night match 1443079!)
  pr <- predict_t20_post_toss_xi_match_odds(fixtures, mode = "post_toss_head")
  expect_equal(pr$pred_win, expected_p_a3, tolerance = 1e-10)
  expect_equal(pr$is_franchise_t20, c(TRUE, TRUE, TRUE, TRUE, FALSE))
  expect_equal(pr$t20_model_engine, rep("a3_hybrid_clean_xi_post_toss", 5L))

  # 2. Exact Team 1 <-> Team 2 orientation symmetry (max_err < 1e-12)
  fx_mir <- fixtures
  fx_mir$chasing_side       <- -fixtures$chasing_side
  fx_mir$chase_x_venue_eb   <- -fixtures$chase_x_venue_eb
  fx_mir$chase_x_ev45_chase <- -fixtures$chase_x_ev45_chase
  fx_mir$p_team1_pre        <- 1.0 - fixtures$p_team1_pre

  pr_mir <- predict_t20_post_toss_xi_match_odds(fx_mir, mode = "post_toss_head")
  expect_lt(max(abs(pr$pred_win + pr_mir$pred_win - 1.0)), 1e-12)
  expect_lt(max(abs(pr$pt_logit_shift + pr_mir$pt_logit_shift)), 1e-12)

  # 3. Exact zero post-toss shift when toss is unknown
  fx_no_toss <- fixtures
  fx_no_toss$has_toss <- FALSE
  fx_no_toss$chasing_side <- 0.0
  pr_nt <- predict_t20_post_toss_xi_match_odds(fx_no_toss, mode = "post_toss_head")
  expect_equal(pr_nt$pt_logit_shift, rep(0.0, 5L), tolerance = 1e-12)
  expect_equal(pr_nt$pred_win, fixtures$p_team1_pre, tolerance = 1e-12)

  # 4. Exact parity in linear_plus_pt mode on full 16-feature Franchise row (1443074)
  row_lin <- data.frame(
    match_id              = "1443074",
    event_name            = "Big Bash League",
    is_club               = 1,
    is_female             = 0,
    pr2_wbat8_diff        = 0.996870007487,
    pr2_wbwl6_diff        = -0.564327355734,
    pr2_bat11_diff        = 8.12135287744,
    pr2_bwl11_diff        = -2.9898001306,
    xi_stars_diff         = 1,
    xi_front_bwl_diff     = 1,
    pr2_cov_diff          = 0,
    xi_turnover_diff      = 0.0909090909091,
    b2b_diff              = 0,
    dr_t                  = -0.0839128137819,
    dw_t                  = -0.169721180073,
    kal_fast_eta          = -0.51881812589,
    form21_diff           = -0.164582506829,
    series14_h2h_diff     = 0,
    bat_scoring_top5_diff = -0.0440949212799,
    team1_is_home         = 1,
    has_toss              = TRUE,
    chasing_side          = -1,
    chase_x_venue_eb      = 0.0863494692391,
    chase_x_ev45_chase    = -0.363553700647,
    is_night_clean        = 0,
    humidity_mean         = NA_real_,
    stringsAsFactors      = FALSE
  )
  pr_lin <- predict_t20_post_toss_xi_match_odds(row_lin, mode = "linear_plus_pt")
  params <- get_t20_a3_hybrid_params()
  exp_eta_pre <- sum(vapply(params$cols_club_pars, function(cc) row_lin[[cc]] * params$fl_club$b_raw[[cc]], numeric(1L)))
  exp_pt      <- -1 * params$f_pt_a2$b_raw[["chasing_side"]] +
    0.0863494692391 * params$f_pt_a2$b_raw[["chase_x_venue_eb"]] +
    (-0.363553700647) * params$f_pt_a2$b_raw[["chase_x_ev45_chase"]]
  expect_equal(pr_lin$eta_pre_toss, exp_eta_pre, tolerance = 1e-12)
  expect_equal(pr_lin$pt_logit_shift, exp_pt, tolerance = 1e-12)
  expect_equal(pr_lin$pred_win, stats::plogis(exp_eta_pre + exp_pt), tolerance = 1e-12)

  # Mirror linear_plus_pt row -> exact orientation symmetry (< 1e-12)
  row_lin_m <- row_lin
  for (cc in c(params$cols_club_pars, "chasing_side", "chase_x_venue_eb", "chase_x_ev45_chase")) {
    row_lin_m[[cc]] <- -row_lin[[cc]]
  }
  pr_lin_m <- predict_t20_post_toss_xi_match_odds(row_lin_m, mode = "linear_plus_pt")
  expect_lt(abs(pr_lin$pred_win + pr_lin_m$pred_win - 1.0), 1e-12)
})


test_that("reprice_cricket_post_toss routes Franchise T20 into A3_Hybrid and fences off Associates/Women Intl", {
  # 1. Franchise T20 with confirmed XI + toss -> activates A3_Hybrid, matches locked 2025 fixture 1443079!
  rp_fran <- reprice_cricket_post_toss(
    p_team1_pre    = 0.486323073538,
    toss_winner    = "team1",
    toss_decision  = "bat",
    format         = "t20",
    event_name     = "Big Bash League",
    team1          = "Melbourne Stars",
    team2          = "Brisbane Heat",
    xi_confirmed   = TRUE,
    venue_chase_eb = 0.230244875994,
    ev45_chase_eb  = 0.429975739592,
    is_night       = 1.0,
    humidity_mean  = 41.0
  )
  expect_true(rp_fran$is_franchise_t20)
  expect_equal(rp_fran$t20_model_engine, "a3_hybrid_clean_xi_post_toss")
  expect_equal(rp_fran$p_team1, 0.626858107220, tolerance = 1e-10)

  # Exact Team 1 <-> Team 2 orientation symmetry through reprice_cricket_post_toss (max_err < 1e-12)
  rp_fran_swap <- reprice_cricket_post_toss(
    p_team1_pre    = 1.0 - 0.486323073538,
    toss_winner    = "team2",
    toss_decision  = "bat",
    format         = "t20",
    event_name     = "Big Bash League",
    team1          = "Brisbane Heat",
    team2          = "Melbourne Stars",
    xi_confirmed   = TRUE,
    venue_chase_eb = 0.230244875994,
    ev45_chase_eb  = 0.429975739592,
    is_night       = 1.0,
    humidity_mean  = 41.0
  )
  expect_lt(abs(rp_fran$p_team1 + rp_fran_swap$p_team1 - 1.0), 1e-12)
  expect_lt(abs(rp_fran$toss_logit_shift + rp_fran_swap$toss_logit_shift), 1e-12)

  # 2. Franchise T20 pending toss/XI -> flagged is_franchise_t20=TRUE, zero shift
  rp_pend <- reprice_cricket_post_toss(
    p_team1_pre = 0.55,
    format      = "t20",
    event_name  = "Indian Premier League",
    team1       = "Mumbai Indians",
    team2       = "Royal Challengers Bengaluru"
  )
  expect_true(rp_pend$is_franchise_t20)
  expect_equal(rp_pend$t20_model_engine, "a3_hybrid_pending_toss_xi")
  expect_equal(rp_pend$p_team1, 0.55, tolerance = 1e-12)

  # 3. Associate T20I & Women's Intl T20I -> fenced off cleanly (is_franchise_t20 = FALSE)
  rp_assoc <- reprice_cricket_post_toss(
    p_team1_pre   = 0.60,
    toss_winner   = "team1",
    toss_decision = "field",
    format        = "t20",
    event_name    = "ICC Men's T20 World Cup Sub Regional Africa Qualifier",
    team1         = "Uganda",
    team2         = "Kenya",
    xi_confirmed  = TRUE
  )
  expect_false(rp_assoc$is_franchise_t20)
  expect_equal(rp_assoc$t20_model_engine, "legacy_post_toss")

  rp_w_intl <- reprice_cricket_post_toss(
    p_team1_pre   = 0.65,
    toss_winner   = "team2",
    toss_decision = "field",
    format        = "t20",
    event_name    = "ICC Women's T20 World Cup",
    team1         = "Australia Women",
    team2         = "India Women",
    gender        = "female",
    xi_confirmed  = TRUE
  )
  expect_false(rp_w_intl$is_franchise_t20)
  expect_equal(rp_w_intl$t20_model_engine, "legacy_post_toss")

  # 4. WBBL (Women's Franchise T20) IS admitted into A3_Hybrid
  rp_wbbl <- reprice_cricket_post_toss(
    p_team1_pre   = 0.52,
    toss_winner   = "team1",
    toss_decision = "field",
    format        = "t20",
    event_name    = "Women's Big Bash League",
    team1         = "Sydney Sixers Women",
    team2         = "Perth Scorchers Women",
    gender        = "female",
    xi_confirmed  = TRUE
  )
  expect_true(rp_wbbl$is_franchise_t20)
  expect_equal(rp_wbbl$t20_model_engine, "a3_hybrid_clean_xi_post_toss")
})


test_that("fit_t20_franchise_post_toss_model fits 3 regimes, roundtrips RDS, and preserves exact symmetry", {
  set.seed(202612)
  n <- 240L
  params <- get_t20_a3_hybrid_params()
  all_anti <- unique(c(params$cols_club_pars, params$cols_fm_pars, params$cols_assoc_pars))

  df <- data.frame(
    match_id        = sprintf("syn_%04d", seq_len(n)),
    match_year      = rep(c(2021L, 2022L, 2023L, 2024L), each = n / 4L),
    is_club         = rep(c(1, 1, 0, 0), length.out = n),
    is_female       = rep(c(0, 1, 0, 0), length.out = n),
    t1_fm           = rep(c(FALSE, FALSE, TRUE, FALSE), length.out = n),
    t2_fm           = rep(c(FALSE, FALSE, TRUE, FALSE), length.out = n),
    match_quality   = stats::rnorm(n, 200, 50),
    venue_run_skill = stats::rnorm(n, 0, 0.05),
    has_toss        = TRUE,
    chasing_side    = sample(c(-1.0, 1.0), n, replace = TRUE),
    venue_chase_eb  = stats::rnorm(n, 0, 0.2),
    ev45_chase_eb   = stats::rnorm(n, 0, 0.2),
    is_night_clean  = sample(c(0.0, 1.0), n, replace = TRUE),
    humidity_mean   = stats::runif(n, 40, 90),
    stringsAsFactors = FALSE
  )
  for (cc in all_anti) {
    df[[cc]] <- stats::rnorm(n, 0, 0.5)
  }
  eta_true <- 0.8 * df$pr2_wbat8_diff + 0.6 * df$pr2_wbwl6_diff + 0.2 * df$chasing_side
  df$team1_wins <- as.numeric(stats::runif(n) < stats::plogis(eta_true))

  has_xgb <- requireNamespace("xgboost", quietly = TRUE)
  fit <- fit_t20_franchise_post_toss_model(
    df, seeds = 42L, nthread = 1L, min_oof_year = 2023L, max_train_year = 2024L, fit_xgb = has_xgb
  )
  expect_s3_class(fit, "t20_a3_hybrid")

  te <- df[1:20, setdiff(names(df), "team1_wins")]
  te_mir <- te
  for (cc in c(all_anti, "chasing_side")) {
    te_mir[[cc]] <- -te[[cc]]
  }

  p1 <- predict_t20_post_toss_xi_match_odds(te, model = fit)
  p2 <- predict_t20_post_toss_xi_match_odds(te_mir, model = fit)
  expect_lt(max(abs(p1$pred_win + p2$pred_win - 1.0)), 1e-12)
  expect_lt(max(abs(p1$pred_win_pre_toss + p2$pred_win_pre_toss - 1.0)), 1e-12)
  expect_lt(max(abs(p1$pt_logit_shift + p2$pt_logit_shift)), 1e-12)

  # Persistence roundtrip via save_t20_a3_hybrid() / load_t20_a3_hybrid()
  tmp_rds <- tempfile(fileext = ".rds")
  on.exit(unlink(tmp_rds), add = TRUE)
  save_t20_a3_hybrid(fit, tmp_rds)
  fit2 <- load_t20_a3_hybrid(tmp_rds)
  p1_reloaded <- predict_t20_post_toss_xi_match_odds(te, model = fit2)
  expect_equal(p1_reloaded$pred_win, p1$pred_win, tolerance = 1e-12)

  # Wiring through reprice_cricket_post_toss(a3_model = fit2) matches direct prediction
  rp_mod <- reprice_cricket_post_toss(
    p_team1_pre = 0.50,
    toss_winner = if (te$chasing_side[1] > 0) "team1" else "team2",
    toss_decision = "field",
    format = "t20",
    event_name = "Indian Premier League",
    xi_confirmed = TRUE,
    a3_features = te[1, , drop = FALSE],
    a3_model = fit2
  )
  expect_true(rp_mod$is_franchise_t20)
  expect_equal(rp_mod$t20_model_engine, "a3_hybrid_clean_xi_post_toss")
  expect_equal(rp_mod$p_team1, p1$pred_win[1], tolerance = 1e-12)
})


test_that("update_predictions_post_toss emits is_franchise_t20 and t20_model_engine columns cleanly", {
  live_fran <- list(
    source = "espn_api",
    match_id = "bbl_1",
    league_name = "Big Bash League",
    team1_name = "Melbourne Stars",
    team2_name = "Brisbane Heat",
    venue_name = "MCG",
    toss_winner = "team1",
    toss_decision = "bat",
    xi_team1 = paste0("ms", 1:11),
    xi_team2 = paste0("bh", 1:11),
    xi_team1_dob = rep("1996-01-01", 11L),
    xi_team2_dob = rep("1996-01-01", 11L),
    xi_confirmed = TRUE
  )
  live_intl <- list(
    source = "espn_api",
    match_id = "intl_1",
    league_name = "ICC Women's T20 World Cup",
    team1_name = "Australia Women",
    team2_name = "India Women",
    venue_name = "SCG",
    toss_winner = "team1",
    toss_decision = "field",
    xi_team1 = paste0("aw", 1:11),
    xi_team2 = paste0("iw", 1:11),
    xi_team1_dob = rep("1997-01-01", 11L),
    xi_team2_dob = rep("1997-01-01", 11L),
    xi_confirmed = TRUE
  )

  pre_df <- data.frame(
    match_id        = c("bbl_1", "intl_1"),
    event_name      = c("Big Bash League", "ICC Women's T20 World Cup"),
    team1           = c("Melbourne Stars", "Australia Women"),
    team2           = c("Brisbane Heat", "India Women"),
    gender          = c("male", "female"),
    prob_team1      = c(0.486323073538, 0.62),
    format          = c("t20", "t20"),
    venue           = c("MCG", "SCG"),
    match_date      = as.Date(c("2025-01-04", "2025-01-04")),
    team1_rest_days = c(4, 4),
    team2_rest_days = c(4, 4),
    venue_chase_eb  = c(0.230244875994, 0.0),
    ev45_chase_eb   = c(0.429975739592, 0.0),
    is_night        = c(1.0, 0.0),
    humidity_mean   = c(41.0, NA_real_),
    stringsAsFactors = FALSE
  )

  res <- update_predictions_post_toss(pre_preds = pre_df, live_info = list(live_fran, live_intl))
  expect_equal(res$is_franchise_t20, c(TRUE, FALSE))
  expect_equal(res$t20_model_engine, c("a3_hybrid_clean_xi_post_toss", "legacy_post_toss"))
  expect_equal(res$prob_team1_post_toss[1], 0.626858107220, tolerance = 1e-10)
})

# ==============================================================================
# candidate.R (EDITABLE during Cricket T20 Props / Derivatives autoresearch)
#
# M2: Split Segment (M_club / M_intl / Female) Specialist XGBoost + Cross-Target
#     Level-2 Regularized Meta-Coupling (Sixes <-> PP1 <-> Inn1) on M1 Champion
# ==============================================================================

.props_clean_features <- function(df, stats_ref = NULL) {
  dt <- data.table::copy(data.table::as.data.table(df))
  num_fill <- c(
    "is_female", "is_club", "is_night_clean", "is_dew_belt",
    "elevation_km", "air_density_idx", "dew_index", "temp_mean",
    "diurnal_range", "precip_total",
    "humidity_mean", "wind_max_kmh", "cloud_cover",
    "v_n_matches", "v_sixes_pg", "v_pp1_runs_pg", "v_inn1_runs_pg",
    "v_six_rate", "v_four_rate", "v_rpo", "v_wkt_rate",
    "venue_run_rate_skill", "venue_wicket_rate_skill",
    "venue_boundary_rate", "venue_dot_rate",
    "bat1_tm_six_rate", "bat1_tm_rpo", "bat1_tm_pp_avg", "bat1_tm_inn_avg",
    "bwl1_tm_six_conc", "bwl1_tm_rpo_conc", "bwl1_tm_pp_conc", "bwl1_tm_inn_conc",
    "bat2_tm_six_rate", "bat2_tm_rpo", "bat2_tm_pp_avg", "bat2_tm_inn_avg",
    "bwl2_tm_six_conc", "bwl2_tm_rpo_conc", "bwl2_tm_pp_conc", "bwl2_tm_inn_conc",
    "bat1_xi_six_r", "bat1_xi_bnd_r", "bat1_xi_sr", "bat1_xi_pp_sr",
    "bwl1_xi_six_c", "bwl1_xi_rpb_c", "bwl1_xi_wkt_r", "bwl1_xi_pp_rpb",
    "bat2_xi_six_r", "bat2_xi_sr", "bwl2_xi_six_c", "bwl2_xi_rpb_c",
    "both_tm_six_sum", "both_xi_six_sum",
    "bat1_elo", "bwl1_elo", "elo_bat1_diff", "elo_abs_gap", "elo_match_qual"
  )
  defaults <- list()
  for (cc in num_fill) {
    v <- if (cc %in% names(dt)) as.numeric(dt[[cc]]) else rep(NA_real_, nrow(dt))
    if (is.null(stats_ref)) {
      ok <- is.finite(v)
      med <- if (any(ok)) stats::median(v[ok]) else 0.0
      defaults[[cc]] <- med
    } else {
      med <- stats_ref[[cc]] %||% 0.0
    }
    v[!is.finite(v)] <- med
    dt[, (cc) := v]
  }
  # Captain pitch-read signal: 1.0 = bat1 chose to bat, 0.0 = sent in, 0.5 = pre-toss neutral
  bat1_chose <- rep(0.5, nrow(dt))
  if (all(c("toss_winner", "toss_decision", "inn1_bat_team", "inn1_bowl_team") %in% names(dt))) {
    tw <- tolower(trimws(as.character(dt$toss_winner)))
    td <- tolower(trimws(as.character(dt$toss_decision)))
    b1 <- tolower(trimws(as.character(dt$inn1_bat_team)))
    w1 <- tolower(trimws(as.character(dt$inn1_bowl_team)))
    known <- !is.na(tw) & nzchar(tw) & !is.na(td) & nzchar(td)
    bat1_chose[known & tw == b1 & grepl("bat", td, fixed = TRUE)] <- 1.0
    bat1_chose[known & tw == w1 & grepl("field|bowl", td)] <- 0.0
  }
  dt[, `:=`(
    bat1_chose_bat    = bat1_chose,
    chose_c           = bat1_chose - 0.5,
    chose_x_night     = (bat1_chose - 0.5) * is_night_clean,
    chose_x_dew       = (bat1_chose - 0.5) * is_dew_belt,
    chose_x_club      = (bat1_chose - 0.5) * is_club,
    night_diurnal     = is_night_clean * diurnal_range,
    log_v_six         = log(pmax(1.0, v_sixes_pg)),
    log_v_six_r       = log(pmax(0.005, v_six_rate)),
    log_v_n           = log1p(pmax(0.0, v_n_matches)),
    night_dew         = is_night_clean * is_dew_belt,
    alt_x_male        = elevation_km * (1.0 - is_female),
    qual_x_gap        = elo_match_qual * elo_abs_gap / 10000.0,
    elo_bat1_neg      = pmax(0.0, -elo_bat1_diff) / 100.0,
    elo_bat1_pos      = pmax(0.0, elo_bat1_diff) / 100.0,
    elo_gap_sq        = (elo_abs_gap / 100.0)^2,
    qual_x_neg        = (elo_match_qual / 100.0) * pmax(0.0, -elo_bat1_diff) / 100.0,
    inn1_xi_sr_edge   = bat1_xi_sr + bwl1_xi_rpb_c,
    pp1_xi_edge       = bat1_xi_pp_sr + bwl1_xi_pp_rpb,
    inn1_tm_rpo_sum   = bat1_tm_rpo + bwl1_tm_rpo_conc,
    inn2_tm_rpo_sum   = bat2_tm_rpo + bwl2_tm_rpo_conc,
    both_tm_rpo_sum   = bat1_tm_rpo + bat2_tm_rpo + bwl1_tm_rpo_conc + bwl2_tm_rpo_conc,
    exp_six_inn1      = bat1_xi_six_r + bwl1_xi_six_c,
    exp_six_inn2      = bat2_xi_six_r + bwl2_xi_six_c,
    exp_six_asymm     = (bat1_xi_six_r + bwl1_xi_six_c) - (bat2_xi_six_r + bwl2_xi_six_c),
    exp_six_tm_inn1   = bat1_tm_six_rate + bwl1_tm_six_conc,
    exp_six_tm_inn2   = bat2_tm_six_rate + bwl2_tm_six_conc,
    exp_pp1_tm        = 0.5 * (bat1_tm_pp_avg + bwl1_tm_pp_conc),
    exp_inn1_tm       = 0.5 * (bat1_tm_inn_avg + bwl1_tm_inn_conc),
    exp_inn2_tm       = 0.5 * (bat2_tm_inn_avg + bwl2_tm_inn_conc),
    six_per_run_venue = v_six_rate / pmax(0.5, v_rpo / 6.0),
    four_to_six_ratio = v_four_rate / pmax(0.005, v_six_rate),
    six_phys_idx      = both_xi_six_sum * (1.0 + 0.15 * elevation_km)
  )]
  list(dt = dt, defaults = defaults)
}

.props_xgb_cols <- function(dt) {
  intersect(c(
    "is_female", "is_club", "is_night_clean", "is_dew_belt", "night_dew", "night_diurnal",
    "bat1_chose_bat", "chose_x_night", "chose_x_dew", "chose_x_club",
    "elevation_km", "air_density_idx", "alt_x_male", "dew_index",
    "temp_mean", "diurnal_range", "precip_total", "humidity_mean", "wind_max_kmh", "cloud_cover",
    "v_n_matches", "log_v_n", "v_sixes_pg", "v_pp1_runs_pg", "v_inn1_runs_pg",
    "v_six_rate", "v_four_rate", "v_rpo", "v_wkt_rate",
    "six_per_run_venue", "four_to_six_ratio",
    "venue_run_rate_skill", "venue_wicket_rate_skill", "venue_boundary_rate", "venue_dot_rate",
    "bat1_tm_six_rate", "bat1_tm_rpo", "bat1_tm_pp_avg", "bat1_tm_inn_avg",
    "bwl1_tm_six_conc", "bwl1_tm_rpo_conc", "bwl1_tm_pp_conc", "bwl1_tm_inn_conc",
    "bat2_tm_six_rate", "bat2_tm_rpo", "bat2_tm_pp_avg", "bat2_tm_inn_avg",
    "bwl2_tm_six_conc", "bwl2_tm_rpo_conc", "bwl2_tm_pp_conc", "bwl2_tm_inn_conc",
    "bat1_xi_six_r", "bat1_xi_bnd_r", "bat1_xi_sr", "bat1_xi_pp_sr",
    "bwl1_xi_six_c", "bwl1_xi_rpb_c", "bwl1_xi_wkt_r", "bwl1_xi_pp_rpb",
    "bat2_xi_six_r", "bat2_xi_sr", "bwl2_xi_six_c", "bwl2_xi_rpb_c",
    "both_tm_six_sum", "both_xi_six_sum", "inn1_xi_sr_edge", "pp1_xi_edge",
    "inn1_tm_rpo_sum", "inn2_tm_rpo_sum", "both_tm_rpo_sum",
    "exp_six_inn1", "exp_six_inn2", "exp_six_asymm",
    "exp_six_tm_inn1", "exp_six_tm_inn2",
    "exp_pp1_tm", "exp_inn1_tm", "exp_inn2_tm", "six_phys_idx",
    "bat1_elo", "bwl1_elo", "elo_bat1_diff", "elo_abs_gap", "elo_match_qual",
    "qual_x_gap", "elo_bat1_neg", "elo_bat1_pos", "elo_gap_sq", "qual_x_neg"
  ), names(dt))
}

fit_candidate <- function(train_df) {
  prep <- .props_clean_features(train_df, stats_ref = NULL)
  dt <- prep$dt
  max_yr <- max(dt$match_year, na.rm = TRUE)
  w_tr <- 0.5^(pmax(0, max_yr - dt$match_year) / 3.5)
  xcols <- .props_xgb_cols(dt)

  f_six_form <- total_sixes ~ is_female * is_club + log_v_six + log_v_six_r +
    v_rpo + v_wkt_rate + v_four_rate + six_per_run_venue +
    venue_run_rate_skill + venue_boundary_rate + venue_dot_rate +
    elevation_km + air_density_idx + alt_x_male +
    dew_index + night_dew + night_diurnal + diurnal_range + precip_total +
    temp_mean + humidity_mean + wind_max_kmh +
    chose_c + chose_x_night + chose_x_dew + chose_x_club +
    both_tm_six_sum + both_xi_six_sum + both_tm_rpo_sum +
    exp_six_inn1 + exp_six_inn2 + exp_six_tm_inn1 + exp_six_tm_inn2 +
    bat1_xi_six_r + bat2_xi_six_r + bwl1_xi_six_c + bwl2_xi_six_c +
    elo_match_qual + elo_abs_gap + elo_gap_sq + elo_bat1_neg + elo_bat1_pos +
    qual_x_gap + qual_x_neg + is_female:elo_match_qual + is_club:elo_match_qual

  f_pp_form <- pp1_runs ~ is_female * is_club + v_pp1_runs_pg + v_inn1_runs_pg +
    v_rpo + v_wkt_rate + v_four_rate + v_six_rate +
    venue_run_rate_skill + venue_wicket_rate_skill + venue_boundary_rate + venue_dot_rate +
    elevation_km + air_density_idx + dew_index + night_dew + diurnal_range + precip_total +
    temp_mean + humidity_mean +
    chose_c + chose_x_night + chose_x_dew + chose_x_club +
    bat1_tm_pp_avg + bwl1_tm_pp_conc + bat1_tm_rpo + bwl1_tm_rpo_conc +
    bat1_xi_pp_sr + bwl1_xi_pp_rpb + bat1_xi_bnd_r + bwl1_xi_wkt_r +
    elo_bat1_neg + elo_bat1_pos + elo_match_qual + elo_gap_sq + qual_x_neg +
    is_female:elo_bat1_neg + is_club:elo_match_qual

  f_inn_form <- inn1_runs ~ is_female * is_club + v_inn1_runs_pg + v_pp1_runs_pg +
    v_rpo + v_wkt_rate + v_four_rate + v_six_rate +
    venue_run_rate_skill + venue_wicket_rate_skill + venue_boundary_rate + venue_dot_rate +
    elevation_km + air_density_idx + dew_index + night_dew + diurnal_range + precip_total +
    temp_mean + humidity_mean +
    chose_c + chose_x_night + chose_x_dew + chose_x_club +
    bat1_tm_inn_avg + bwl1_tm_inn_conc + inn1_tm_rpo_sum +
    bat1_xi_sr + bwl1_xi_rpb_c + bat1_xi_six_r + bwl1_xi_wkt_r +
    elo_bat1_neg + elo_bat1_pos + elo_match_qual + elo_gap_sq + qual_x_neg +
    is_female:elo_bat1_neg + is_club:elo_match_qual

  fit_xgb_one <- function(sub_dt, y_vec, w_vec, obj, nrounds = 180L, depth = 3L,
                          mcw = 25, lam = 15.0, eta = 0.03, colsub = 0.65,
                          extra_params = list(), seed = 42L) {
    dm <- xgboost::xgb.DMatrix(as.matrix(sub_dt[, ..xcols]), label = y_vec, weight = w_vec)
    params <- c(list(
      objective = obj, tree_method = "hist", max_depth = depth, eta = eta,
      subsample = 0.8, colsample_bytree = colsub, min_child_weight = mcw,
      lambda = lam, alpha = 1.0, nthread = 6L, seed = seed
    ), extra_params)
    xgboost::xgb.train(params = params, data = dm, nrounds = nrounds, verbose = 0L)
  }

  # Stage 1: Expanding-year OOF (2022-2024) to select per-target recency half-life
  oof_yrs <- sort(unique(dt$match_year[dt$match_year >= (max_yr - 2L) & dt$match_year <= max_yr]))
  hl_grid <- c(1.5, 2.2, 3.5, 5.5)

  eval_hl_oof <- function(hl) {
    s_g <- rep(NA_real_, nrow(dt)); s_x <- rep(NA_real_, nrow(dt))
    p_g <- rep(NA_real_, nrow(dt)); p_x <- rep(NA_real_, nrow(dt))
    i_g <- rep(NA_real_, nrow(dt)); i_x <- rep(NA_real_, nrow(dt))
    for (yr in oof_yrs) {
      tr_i <- which(dt$match_year < yr)
      va_i <- which(dt$match_year == yr)
      if (length(tr_i) < 400L || length(va_i) < 30L) next
      w_k <- 0.5^(pmax(0, (yr - 1L) - dt$match_year[tr_i]) / hl)
      sub_tr <- dt[tr_i]
      sub_tr[, .w_fit := w_k]
      gs <- suppressWarnings(stats::glm(f_six_form, family = stats::poisson(link = "log"), weights = .w_fit, data = sub_tr))
      gp <- suppressWarnings(stats::lm(f_pp_form, weights = .w_fit, data = sub_tr))
      gi <- suppressWarnings(stats::lm(f_inn_form, weights = .w_fit, data = sub_tr))

      xs <- fit_xgb_one(dt[tr_i], dt$total_sixes[tr_i], w_k, "count:poisson", nrounds = 180L, depth = 3L, mcw = 25, lam = 15.0)
      xp <- fit_xgb_one(dt[tr_i], dt$pp1_runs[tr_i],    w_k, "reg:squarederror", nrounds = 160L, depth = 3L, mcw = 30, lam = 20.0)
      xi <- fit_xgb_one(dt[tr_i], dt$inn1_runs[tr_i],   w_k, "reg:squarederror", nrounds = 180L, depth = 3L, mcw = 30, lam = 20.0)

      dva <- xgboost::xgb.DMatrix(as.matrix(dt[va_i, ..xcols]))
      s_g[va_i] <- pmax(0.5, as.numeric(suppressWarnings(stats::predict(gs, newdata = dt[va_i], type = "response"))))
      s_x[va_i] <- pmax(0.5, as.numeric(stats::predict(xs, dva)))
      p_g[va_i] <- as.numeric(suppressWarnings(stats::predict(gp, newdata = dt[va_i])))
      p_x[va_i] <- as.numeric(stats::predict(xp, dva))
      i_g[va_i] <- as.numeric(suppressWarnings(stats::predict(gi, newdata = dt[va_i])))
      i_x[va_i] <- as.numeric(stats::predict(xi, dva))
    }
    ok <- is.finite(s_g) & is.finite(s_x)
    mu_s <- exp(0.5 * log(s_g) + 0.5 * log(s_x))
    mu_p <- 0.5 * p_g + 0.5 * p_x
    mu_i <- 0.5 * i_g + 0.5 * i_x
    list(
      hl = hl, ok = ok,
      s_g = s_g, s_x = s_x, p_g = p_g, p_x = p_x, i_g = i_g, i_x = i_x,
      loss_s = -mean(stats::dnbinom(as.integer(round(dt$total_sixes[ok])), mu = pmax(0.5, mu_s[ok]), size = 10.0, log = TRUE)),
      loss_p = mean((dt$pp1_runs[ok] - mu_p[ok])^2),
      loss_i = mean((dt$inn1_runs[ok] - mu_i[ok])^2)
    )
  }

  hl_res <- lapply(hl_grid, eval_hl_oof)
  best_s <- hl_res[[which.min(vapply(hl_res, `[[`, numeric(1L), "loss_s"))]]
  best_p <- hl_res[[which.min(vapply(hl_res, `[[`, numeric(1L), "loss_p"))]]
  best_i <- hl_res[[which.min(vapply(hl_res, `[[`, numeric(1L), "loss_i"))]]

  hl_six <- best_s$hl; hl_pp <- best_p$hl; hl_inn <- best_i$hl

  # Stage 2: Fit 3rd diverse learner (Depth-2 Tweedie(1.35) for Sixes;
  # Depth-2 Heavy-Regularized MSE for PP1 & Inn1) + Split Segment Specialist XGB
  # (M_club / M_intl / Female) strictly out-of-fold
  s_x2 <- rep(NA_real_, nrow(dt)); s_sp <- rep(NA_real_, nrow(dt))
  p_x2 <- rep(NA_real_, nrow(dt)); p_sp <- rep(NA_real_, nrow(dt))
  i_x2 <- rep(NA_real_, nrow(dt)); i_sp <- rep(NA_real_, nrow(dt))
  seg3_fn <- function(d_in) ifelse(d_in$is_female >= 0.5, "F", ifelse(d_in$is_club >= 0.5, "M_club", "M_intl"))
  seg3_all <- seg3_fn(dt)

  for (yr in oof_yrs) {
    tr_i <- which(dt$match_year < yr)
    va_i <- which(dt$match_year == yr)
    if (length(tr_i) < 400L || length(va_i) < 30L) next
    w_ks <- 0.5^(pmax(0, (yr - 1L) - dt$match_year[tr_i]) / hl_six)
    w_kp <- 0.5^(pmax(0, (yr - 1L) - dt$match_year[tr_i]) / hl_pp)
    w_ki <- 0.5^(pmax(0, (yr - 1L) - dt$match_year[tr_i]) / hl_inn)

    xs2 <- fit_xgb_one(dt[tr_i], dt$total_sixes[tr_i], w_ks, "reg:tweedie",
                       nrounds = 260L, depth = 2L, mcw = 35, lam = 25.0, eta = 0.025, colsub = 0.55,
                       extra_params = list(tweedie_variance_power = 1.35), seed = 77L)
    xp2 <- fit_xgb_one(dt[tr_i], dt$pp1_runs[tr_i], w_kp, "reg:squarederror",
                       nrounds = 280L, depth = 2L, mcw = 45, lam = 40.0, eta = 0.025, colsub = 0.50, seed = 77L)
    xi2 <- fit_xgb_one(dt[tr_i], dt$inn1_runs[tr_i], w_ki, "reg:squarederror",
                       nrounds = 300L, depth = 2L, mcw = 45, lam = 40.0, eta = 0.025, colsub = 0.50, seed = 77L)

    dva <- xgboost::xgb.DMatrix(as.matrix(dt[va_i, ..xcols]))
    s_x2[va_i] <- pmax(0.5, as.numeric(stats::predict(xs2, dva)))
    p_x2[va_i] <- as.numeric(stats::predict(xp2, dva))
    i_x2[va_i] <- as.numeric(stats::predict(xi2, dva))

    # Split segment specialist XGBoost (M_club, M_intl, Female)
    for (sg3 in c("M_club", "M_intl", "F")) {
      tr_g <- tr_i[seg3_all[tr_i] == sg3]
      va_g <- va_i[seg3_all[va_i] == sg3]
      if (length(va_g) == 0L) next
      if (length(tr_g) < 200L) {
        s_sp[va_g] <- s_x2[va_g]; p_sp[va_g] <- p_x2[va_g]; i_sp[va_g] <- i_x2[va_g]
        next
      }
      w_gs <- 0.5^(pmax(0, (yr - 1L) - dt$match_year[tr_g]) / hl_six)
      w_gp <- 0.5^(pmax(0, (yr - 1L) - dt$match_year[tr_g]) / hl_pp)
      w_gi <- 0.5^(pmax(0, (yr - 1L) - dt$match_year[tr_g]) / hl_inn)
      ms_g <- fit_xgb_one(dt[tr_g], dt$total_sixes[tr_g], w_gs, "reg:tweedie",
                          nrounds = 180L, depth = 2L, mcw = 25, lam = 25.0, eta = 0.025, colsub = 0.60,
                          extra_params = list(tweedie_variance_power = 1.35), seed = 91L)
      mp_g <- fit_xgb_one(dt[tr_g], dt$pp1_runs[tr_g], w_gp, "reg:squarederror",
                          nrounds = 160L, depth = 2L, mcw = 30, lam = 30.0, eta = 0.025, colsub = 0.60, seed = 91L)
      mi_g <- fit_xgb_one(dt[tr_g], dt$inn1_runs[tr_g], w_gi, "reg:squarederror",
                          nrounds = 180L, depth = 2L, mcw = 30, lam = 30.0, eta = 0.025, colsub = 0.60, seed = 91L)
      dva_g <- xgboost::xgb.DMatrix(as.matrix(dt[va_g, ..xcols]))
      s_sp[va_g] <- pmax(0.5, as.numeric(stats::predict(ms_g, dva_g)))
      p_sp[va_g] <- as.numeric(stats::predict(mp_g, dva_g))
      i_sp[va_g] <- as.numeric(stats::predict(mi_g, dva_g))
    }
  }

  ok <- best_s$ok & best_p$ok & best_i$ok & is.finite(s_x2) & is.finite(p_x2) & is.finite(i_x2) &
        is.finite(s_sp) & is.finite(p_sp) & is.finite(i_sp)

  softmax4 <- function(z) {
    u <- c(0.0, z[1], z[2], z[3])
    u <- u - max(u)
    e <- exp(u)
    e / sum(e)
  }
  crps_vec_local <- function(y, mu, s) {
    s_c <- pmax(1.0, s)
    z <- (y - mu) / s_c
    s_c * (z * (2.0 * stats::pnorm(z) - 1.0) + 2.0 * stats::dnorm(z) - 1.0 / sqrt(pi))
  }

  ls_mat <- cbind(log(pmax(0.5, best_s$s_g[ok])), log(pmax(0.5, best_s$s_x[ok])),
                  log(pmax(0.5, s_x2[ok])), log(pmax(0.5, s_sp[ok])))
  y_six_ok <- as.integer(round(dt$total_sixes[ok]))
  opt_ws <- stats::optim(c(0.0, 0.0, 0.0, log(10.0)), function(par) {
    w <- softmax4(par[1:3])
    mu <- exp(as.numeric(ls_mat %*% w))
    sz <- exp(pmin(log(200.0), pmax(log(0.5), par[4])))
    -mean(stats::dnbinom(y_six_ok, mu = mu, size = sz, log = TRUE))
  }, method = "BFGS")
  w_six4 <- softmax4(opt_ws$par[1:3])

  pp_mat <- cbind(best_p$p_g[ok], best_p$p_x[ok], p_x2[ok], p_sp[ok])
  y_pp_ok <- dt$pp1_runs[ok]
  opt_wp <- stats::optim(c(0.0, 0.0, 0.0, log(13.0)), function(par) {
    w <- softmax4(par[1:3])
    mu <- as.numeric(pp_mat %*% w)
    s <- exp(pmin(log(40.0), pmax(log(4.0), par[4])))
    mean(crps_vec_local(y_pp_ok, mu, s))
  }, method = "BFGS")
  w_pp4 <- softmax4(opt_wp$par[1:3])

  in_mat <- cbind(best_i$i_g[ok], best_i$i_x[ok], i_x2[ok], i_sp[ok])
  y_in_ok <- dt$inn1_runs[ok]
  opt_wi <- stats::optim(c(0.0, 0.0, 0.0, log(34.0)), function(par) {
    w <- softmax4(par[1:3])
    mu <- as.numeric(in_mat %*% w)
    s <- exp(pmin(log(90.0), pmax(log(12.0), par[4])))
    mean(crps_vec_local(y_in_ok, mu, s))
  }, method = "BFGS")
  w_inn4 <- softmax4(opt_wi$par[1:3])

  mu_s_s1 <- exp(w_six4[1] * log(pmax(0.5, best_s$s_g)) + w_six4[2] * log(pmax(0.5, best_s$s_x)) +
                 w_six4[3] * log(pmax(0.5, s_x2)) + w_six4[4] * log(pmax(0.5, s_sp)))
  mu_p_s1 <- w_pp4[1]  * best_p$p_g + w_pp4[2]  * best_p$p_x + w_pp4[3]  * p_x2 + w_pp4[4]  * p_sp
  mu_i_s1 <- w_inn4[1] * best_i$i_g + w_inn4[2] * best_i$i_x + w_inn4[3] * i_x2 + w_inn4[4] * i_sp

  # Cross-Target Level-2 Regularized Coupling strictly on <= 2024 OOF:
  # Each target can borrow cross-target scoring/boundary context with L2 shrinkage toward 0
  ct_ref <- list(
    lsix_m = mean(log(pmax(0.5, mu_s_s1[ok]))),
    pp_m   = mean(mu_p_s1[ok]),
    inn_m  = mean(mu_i_s1[ok])
  )
  ls_c <- log(pmax(0.5, mu_s_s1[ok])) - ct_ref$lsix_m
  pp_c <- (mu_p_s1[ok] - ct_ref$pp_m) / 10.0
  in_c <- (mu_i_s1[ok] - ct_ref$inn_m) / 25.0

  # Cross-target adjustment to log(mu_six) from (pp_c, in_c)
  opt_cs <- stats::optim(c(0.0, 0.0, 0.0, log(10.0)), function(par) {
    mu <- exp(log(pmax(0.5, mu_s_s1[ok])) + par[1] + par[2] * pp_c + par[3] * in_c)
    sz <- exp(pmin(log(200.0), pmax(log(0.5), par[4])))
    -mean(stats::dnbinom(y_six_ok, mu = mu, size = sz, log = TRUE)) + 0.01 * sum(par[1:3]^2)
  }, method = "BFGS")
  ct_six <- opt_cs$par[1:3]

  # Cross-target adjustment to mu_pp from (ls_c, in_c)
  opt_cp <- stats::optim(c(0.0, 0.0, 0.0, log(13.0)), function(par) {
    mu <- mu_p_s1[ok] + par[1] + par[2] * ls_c + par[3] * in_c
    s <- exp(pmin(log(40.0), pmax(log(4.0), par[4])))
    mean(crps_vec_local(y_pp_ok, mu, s)) + 0.05 * sum(par[1:3]^2)
  }, method = "BFGS")
  ct_pp <- opt_cp$par[1:3]

  # Cross-target adjustment to mu_inn from (ls_c, pp_c)
  opt_ci <- stats::optim(c(0.0, 0.0, 0.0, log(34.0)), function(par) {
    mu <- mu_i_s1[ok] + par[1] + par[2] * ls_c + par[3] * pp_c
    s <- exp(pmin(log(90.0), pmax(log(12.0), par[4])))
    mean(crps_vec_local(y_in_ok, mu, s)) + 0.05 * sum(par[1:3]^2)
  }, method = "BFGS")
  ct_inn <- opt_ci$par[1:3]

  mu_s_raw <- mu_s_s1 * exp(ct_six[1] + ct_six[2] * ((mu_p_s1 - ct_ref$pp_m) / 10.0) + ct_six[3] * ((mu_i_s1 - ct_ref$inn_m) / 25.0))
  mu_p_raw <- mu_p_s1 + ct_pp[1] + ct_pp[2] * (log(pmax(0.5, mu_s_s1)) - ct_ref$lsix_m) + ct_pp[3] * ((mu_i_s1 - ct_ref$inn_m) / 25.0)
  mu_i_raw <- mu_i_s1 + ct_inn[1] + ct_inn[2] * (log(pmax(0.5, mu_s_s1)) - ct_ref$lsix_m) + ct_inn[3] * ((mu_p_s1 - ct_ref$pp_m) / 10.0)

  seg4 <- paste0(ifelse(dt$is_female >= 0.5, "F", "M"), "_", ifelse(dt$is_club >= 0.5, "club", "intl"))
  cal_six <- list(); cal_pp <- list(); cal_inn <- list()
  rec_ok <- ok & dt$match_year >= (max_yr - 1L)
  for (sg in c("M_intl", "F_intl", "M_club", "F_club")) {
    idx <- which(seg4 == sg & rec_ok)
    if (length(idx) >= 40L) {
      sh <- length(idx) / (length(idx) + 150.0)
      cal_six[[sg]] <- sh * log(pmax(0.5, mean(dt$total_sixes[idx])) / pmax(0.5, mean(mu_s_raw[idx])))
      cal_pp[[sg]]  <- sh * mean(dt$pp1_runs[idx] - mu_p_raw[idx])
      cal_inn[[sg]] <- sh * mean(dt$inn1_runs[idx] - mu_i_raw[idx])
    } else {
      cal_six[[sg]] <- 0.0; cal_pp[[sg]] <- 0.0; cal_inn[[sg]] <- 0.0
    }
  }

  oof_six_mu <- mu_s_raw * exp(vapply(seg4, function(sg) cal_six[[sg]] %||% 0.0, numeric(1L)))
  oof_pp_mu  <- mu_p_raw + vapply(seg4, function(sg) cal_pp[[sg]]  %||% 0.0, numeric(1L))
  oof_inn_mu <- mu_i_raw + vapply(seg4, function(sg) cal_inn[[sg]] %||% 0.0, numeric(1L))
  oof_pp_r   <- dt$pp1_runs - oof_pp_mu
  oof_inn_r  <- dt$inn1_runs - oof_inn_mu

  seg_levels <- c("M_intl", "F_intl", "M_club", "F_club")
  build_scale_X <- function(sub_dt, mu_vec, mu_ref, include_wkt = FALSE, include_night = FALSE) {
    seg_v <- paste0(ifelse(sub_dt$is_female >= 0.5, "F", "M"), "_", ifelse(sub_dt$is_club >= 0.5, "club", "intl"))
    M_seg <- sapply(seg_levels, function(sg) as.numeric(seg_v == sg))
    if (!is.matrix(M_seg)) M_seg <- matrix(M_seg, nrow = nrow(sub_dt))
    cols_extra <- list(
      lmu = log(pmax(0.5, mu_vec) / mu_ref),
      gap = pmin(4.0, sub_dt$elo_abs_gap / 100.0),
      neg = pmin(4.0, sub_dt$elo_bat1_neg)
    )
    if (include_wkt) cols_extra$wkt <- (sub_dt$v_wkt_rate - 0.05) * 20.0
    if (include_night) cols_extra$ngt <- sub_dt$is_night_clean - 0.5
    cbind(M_seg, do.call(cbind, cols_extra))
  }

  X_sz_tr <- build_scale_X(dt[ok], oof_six_mu[ok], mu_ref = 10.0, include_night = TRUE)
  y_sz_tr <- as.integer(round(dt$total_sixes[ok]))
  mu_sz_tr <- pmax(0.5, oof_six_mu[ok])
  p_sz_init <- c(rep(log(8.0), 4L), rep(0.0, ncol(X_sz_tr) - 4L))
  opt_sz <- stats::optim(
    par = p_sz_init,
    fn = function(par) {
      eta <- pmin(log(200.0), pmax(log(0.5), as.numeric(X_sz_tr %*% par)))
      nll <- -mean(stats::dnbinom(y_sz_tr, mu = mu_sz_tr, size = exp(eta), log = TRUE))
      pen <- 0.002 * sum(par[-(1:4)]^2)
      nll + pen
    },
    method = "BFGS"
  )
  beta_sz <- opt_sz$par

  X_pp_tr <- build_scale_X(dt[ok], oof_pp_mu[ok], mu_ref = 45.0)
  y_pp_tr <- dt$pp1_runs[ok]
  mu_pp_tr <- oof_pp_mu[ok]
  p_pp_init <- c(rep(log(max(5.0, stats::sd(oof_pp_r[ok]))), 4L), rep(0.0, ncol(X_pp_tr) - 4L))
  opt_pp <- stats::optim(
    par = p_pp_init,
    fn = function(par) {
      s <- exp(pmin(log(40.0), pmax(log(4.0), as.numeric(X_pp_tr %*% par))))
      mean(crps_vec_local(y_pp_tr, mu_pp_tr, s)) + 0.02 * sum(par[-(1:4)]^2)
    },
    method = "BFGS"
  )
  beta_sd_pp <- opt_pp$par

  X_inn_tr <- build_scale_X(dt[ok], oof_inn_mu[ok], mu_ref = 150.0, include_wkt = TRUE)
  y_inn_tr <- dt$inn1_runs[ok]
  mu_inn_tr <- oof_inn_mu[ok]
  p_inn_init <- c(rep(log(max(15.0, stats::sd(oof_inn_r[ok]))), 4L), rep(0.0, ncol(X_inn_tr) - 4L))
  opt_inn <- stats::optim(
    par = p_inn_init,
    fn = function(par) {
      s <- exp(pmin(log(90.0), pmax(log(12.0), as.numeric(X_inn_tr %*% par))))
      mean(crps_vec_local(y_inn_tr, mu_inn_tr, s)) + 0.05 * sum(par[-(1:4)]^2)
    },
    method = "BFGS"
  )
  beta_sd_inn <- opt_inn$par

  # Fit full <= 2024 GLM + multi-seed Depth-3, Depth-2, & Split Segment XGBoost ensembles
  w_tr_six <- 0.5^(pmax(0, max_yr - dt$match_year) / hl_six)
  w_tr_pp  <- 0.5^(pmax(0, max_yr - dt$match_year) / hl_pp)
  w_tr_inn <- 0.5^(pmax(0, max_yr - dt$match_year) / hl_inn)

  dt_s <- data.table::copy(dt); dt_s[, .w_fit := w_tr_six]
  dt_p <- data.table::copy(dt); dt_p[, .w_fit := w_tr_pp]
  dt_i <- data.table::copy(dt); dt_i[, .w_fit := w_tr_inn]
  f_six <- suppressWarnings(stats::glm(f_six_form, family = stats::poisson(link = "log"), weights = .w_fit, data = dt_s))
  f_pp  <- suppressWarnings(stats::lm(f_pp_form,   weights = .w_fit, data = dt_p))
  f_inn <- suppressWarnings(stats::lm(f_inn_form,  weights = .w_fit, data = dt_i))

  seeds <- c(42L, 101L)
  xgb_six  <- lapply(seeds, function(s) fit_xgb_one(dt, dt$total_sixes, w_tr_six, "count:poisson", 180L, 3L, 25, 15.0, 0.03, 0.65, list(), s))
  xgb_pp   <- lapply(seeds, function(s) fit_xgb_one(dt, dt$pp1_runs,    w_tr_pp,  "reg:squarederror", 160L, 3L, 30, 20.0, 0.03, 0.65, list(), s))
  xgb_inn  <- lapply(seeds, function(s) fit_xgb_one(dt, dt$inn1_runs,   w_tr_inn, "reg:squarederror", 180L, 3L, 30, 20.0, 0.03, 0.65, list(), s))

  xgb_six2 <- lapply(seeds, function(s) fit_xgb_one(dt, dt$total_sixes, w_tr_six, "reg:tweedie", 260L, 2L, 35, 25.0, 0.025, 0.55, list(tweedie_variance_power = 1.35), s + 35L))
  xgb_pp2  <- lapply(seeds, function(s) fit_xgb_one(dt, dt$pp1_runs,    w_tr_pp,  "reg:squarederror", 280L, 2L, 45, 40.0, 0.025, 0.50, list(), s + 35L))
  xgb_inn2 <- lapply(seeds, function(s) fit_xgb_one(dt, dt$inn1_runs,   w_tr_inn, "reg:squarederror", 300L, 2L, 45, 40.0, 0.025, 0.50, list(), s + 35L))

  xgb_sp_six <- list(); xgb_sp_pp <- list(); xgb_sp_inn <- list()
  for (sg3 in c("M_club", "M_intl", "F")) {
    idx_g <- which(seg3_all == sg3)
    xgb_sp_six[[sg3]] <- lapply(seeds, function(s) fit_xgb_one(dt[idx_g], dt$total_sixes[idx_g], w_tr_six[idx_g], "reg:tweedie", 180L, 2L, 25, 25.0, 0.025, 0.60, list(tweedie_variance_power = 1.35), s + 49L))
    xgb_sp_pp[[sg3]]  <- lapply(seeds, function(s) fit_xgb_one(dt[idx_g], dt$pp1_runs[idx_g],    w_tr_pp[idx_g],  "reg:squarederror", 160L, 2L, 30, 30.0, 0.025, 0.60, list(), s + 49L))
    xgb_sp_inn[[sg3]] <- lapply(seeds, function(s) fit_xgb_one(dt[idx_g], dt$inn1_runs[idx_g],   w_tr_inn[idx_g], "reg:squarederror", 180L, 2L, 30, 30.0, 0.025, 0.60, list(), s + 49L))
  }

  list(
    name        = "m2_split_seg_cross_target",
    defaults    = prep$defaults,
    xcols       = xcols,
    f_six       = f_six,
    f_pp        = f_pp,
    f_inn       = f_inn,
    xgb_six     = xgb_six,
    xgb_pp      = xgb_pp,
    xgb_inn     = xgb_inn,
    xgb_six2    = xgb_six2,
    xgb_pp2     = xgb_pp2,
    xgb_inn2    = xgb_inn2,
    xgb_sp_six  = xgb_sp_six,
    xgb_sp_pp   = xgb_sp_pp,
    xgb_sp_inn  = xgb_sp_inn,
    w_six4      = w_six4,
    w_pp4       = w_pp4,
    w_inn4      = w_inn4,
    ct_ref      = ct_ref,
    ct_six      = ct_six,
    ct_pp       = ct_pp,
    ct_inn      = ct_inn,
    cal_six     = cal_six,
    cal_pp      = cal_pp,
    cal_inn     = cal_inn,
    beta_sz     = beta_sz,
    beta_sd_pp  = beta_sd_pp,
    beta_sd_inn = beta_sd_inn
  )
}

predict_candidate <- function(model, test_x) {
  prep <- .props_clean_features(test_x, stats_ref = model$defaults)
  te <- prep$dt
  xcols <- model$xcols
  dte <- xgboost::xgb.DMatrix(as.matrix(te[, ..xcols]))

  avg_xgb <- function(mods, dmat) {
    out <- numeric(nrow(dmat))
    for (m in mods) out <- out + as.numeric(stats::predict(m, dmat)) / length(mods)
    out
  }

  seg4 <- paste0(ifelse(te$is_female >= 0.5, "F", "M"), "_", ifelse(te$is_club >= 0.5, "club", "intl"))
  seg3 <- ifelse(te$is_female >= 0.5, "F", ifelse(te$is_club >= 0.5, "M_club", "M_intl"))
  c_six <- vapply(seg4, function(sg) model$cal_six[[sg]] %||% 0.0, numeric(1L))
  c_pp  <- vapply(seg4, function(sg) model$cal_pp[[sg]]  %||% 0.0, numeric(1L))
  c_inn <- vapply(seg4, function(sg) model$cal_inn[[sg]] %||% 0.0, numeric(1L))

  mu_six_sp <- numeric(nrow(te)); mu_pp_sp <- numeric(nrow(te)); mu_inn_sp <- numeric(nrow(te))
  for (sg3 in c("M_club", "M_intl", "F")) {
    idx <- which(seg3 == sg3)
    if (length(idx) == 0L) next
    dg <- xgboost::xgb.DMatrix(as.matrix(te[idx, ..xcols]))
    mu_six_sp[idx] <- pmax(0.5, avg_xgb(model$xgb_sp_six[[sg3]], dg))
    mu_pp_sp[idx]  <- avg_xgb(model$xgb_sp_pp[[sg3]], dg)
    mu_inn_sp[idx] <- avg_xgb(model$xgb_sp_inn[[sg3]], dg)
  }

  mu_six_g  <- pmax(0.5, as.numeric(suppressWarnings(stats::predict(model$f_six, newdata = te, type = "response"))))
  mu_six_x1 <- pmax(0.5, avg_xgb(model$xgb_six, dte))
  mu_six_x2 <- pmax(0.5, avg_xgb(model$xgb_six2, dte))
  mu_s_s1   <- exp(model$w_six4[1] * log(mu_six_g) + model$w_six4[2] * log(mu_six_x1) +
                   model$w_six4[3] * log(mu_six_x2) + model$w_six4[4] * log(mu_six_sp))

  mu_pp_g  <- as.numeric(suppressWarnings(stats::predict(model$f_pp, newdata = te)))
  mu_pp_x1 <- avg_xgb(model$xgb_pp, dte)
  mu_pp_x2 <- avg_xgb(model$xgb_pp2, dte)
  mu_p_s1  <- model$w_pp4[1] * mu_pp_g + model$w_pp4[2] * mu_pp_x1 + model$w_pp4[3] * mu_pp_x2 + model$w_pp4[4] * mu_pp_sp

  mu_inn_g  <- as.numeric(suppressWarnings(stats::predict(model$f_inn, newdata = te)))
  mu_inn_x1 <- avg_xgb(model$xgb_inn, dte)
  mu_inn_x2 <- avg_xgb(model$xgb_inn2, dte)
  mu_i_s1   <- model$w_inn4[1] * mu_inn_g + model$w_inn4[2] * mu_inn_x1 + model$w_inn4[3] * mu_inn_x2 + model$w_inn4[4] * mu_inn_sp

  mu_six <- pmin(45.0, pmax(0.5, mu_s_s1 * exp(
    model$ct_six[1] + model$ct_six[2] * ((mu_p_s1 - model$ct_ref$pp_m) / 10.0) +
    model$ct_six[3] * ((mu_i_s1 - model$ct_ref$inn_m) / 25.0) + c_six
  )))
  mu_pp <- pmin(95.0, pmax(10.0, mu_p_s1 +
    model$ct_pp[1] + model$ct_pp[2] * (log(pmax(0.5, mu_s_s1)) - model$ct_ref$lsix_m) +
    model$ct_pp[3] * ((mu_i_s1 - model$ct_ref$inn_m) / 25.0) + c_pp
  ))
  mu_inn <- pmin(280.0, pmax(40.0, mu_i_s1 +
    model$ct_inn[1] + model$ct_inn[2] * (log(pmax(0.5, mu_s_s1)) - model$ct_ref$lsix_m) +
    model$ct_inn[3] * ((mu_p_s1 - model$ct_ref$pp_m) / 10.0) + c_inn
  ))

  seg_levels <- c("M_intl", "F_intl", "M_club", "F_club")
  build_scale_X <- function(sub_dt, mu_vec, mu_ref, include_wkt = FALSE, include_night = FALSE) {
    seg_v <- paste0(ifelse(sub_dt$is_female >= 0.5, "F", "M"), "_", ifelse(sub_dt$is_club >= 0.5, "club", "intl"))
    M_seg <- sapply(seg_levels, function(sg) as.numeric(seg_v == sg))
    if (!is.matrix(M_seg)) M_seg <- matrix(M_seg, nrow = nrow(sub_dt))
    cols_extra <- list(
      lmu = log(pmax(0.5, mu_vec) / mu_ref),
      gap = pmin(4.0, sub_dt$elo_abs_gap / 100.0),
      neg = pmin(4.0, sub_dt$elo_bat1_neg)
    )
    if (include_wkt) cols_extra$wkt <- (sub_dt$v_wkt_rate - 0.05) * 20.0
    if (include_night) cols_extra$ngt <- sub_dt$is_night_clean - 0.5
    cbind(M_seg, do.call(cbind, cols_extra))
  }

  X_sz  <- build_scale_X(te, mu_six, mu_ref = 10.0, include_night = TRUE)
  X_pp  <- build_scale_X(te, mu_pp,  mu_ref = 45.0)
  X_inn <- build_scale_X(te, mu_inn, mu_ref = 150.0, include_wkt = TRUE)

  sz_six <- exp(pmin(log(200.0), pmax(log(0.5), as.numeric(X_sz  %*% model$beta_sz))))
  sd_pp  <- exp(pmin(log(40.0),  pmax(log(4.0), as.numeric(X_pp  %*% model$beta_sd_pp))))
  sd_inn <- exp(pmin(log(90.0),  pmax(log(12.0), as.numeric(X_inn %*% model$beta_sd_inn))))

  data.table::data.table(
    match_id        = as.character(te$match_id),
    pred_sixes_mu   = mu_six,
    pred_sixes_size = sz_six,
    pred_pp1_mu     = mu_pp,
    pred_pp1_sd     = sd_pp,
    pred_inn1_mu    = mu_inn,
    pred_inn1_sd    = sd_inn
  )
}

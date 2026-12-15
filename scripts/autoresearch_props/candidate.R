# ==============================================================================
# candidate.R (EDITABLE during Cricket T20 Props / Derivatives autoresearch)
#
# H2: Strictly-Causal Rolling-XI Six-Rate/SR/Economy + Team Scoring/Conceding
#     Profiles + Venue Altitude/Boundary/Dew Physics inside Stacked GLM +
#     Recency-Weighted XGBoost (count:poisson for Sixes, reg:squarederror for
#     PP1 & Inn1) with <= 2024 Expanding-Year OOF Blend & MLE Dispersion/SDs
# ==============================================================================

.props_clean_features <- function(df, stats_ref = NULL) {
  dt <- data.table::copy(data.table::as.data.table(df))
  num_fill <- c(
    "is_female", "is_club", "is_night_clean", "is_dew_belt",
    "elevation_km", "air_density_idx", "dew_index", "temp_mean",
    "humidity_mean", "wind_max_kmh", "cloud_cover",
    "v_n_matches", "v_sixes_pg", "v_pp1_runs_pg", "v_inn1_runs_pg",
    "v_six_rate", "v_four_rate", "v_rpo", "v_wkt_rate",
    "venue_run_rate_skill", "venue_wicket_rate_skill",
    "venue_boundary_rate", "venue_dot_rate",
    "bat1_tm_six_rate", "bat1_tm_rpo", "bat1_tm_pp_avg", "bat1_tm_inn_avg",
    "bwl1_tm_six_conc", "bwl1_tm_rpo_conc", "bwl1_tm_pp_conc", "bwl1_tm_inn_conc",
    "bat2_tm_six_rate", "bat2_tm_rpo", "bwl2_tm_six_conc", "bwl2_tm_rpo_conc",
    "bat1_xi_six_r", "bat1_xi_bnd_r", "bat1_xi_sr", "bat1_xi_pp_sr",
    "bwl1_xi_six_c", "bwl1_xi_rpb_c", "bwl1_xi_wkt_r", "bwl1_xi_pp_rpb",
    "bat2_xi_six_r", "bat2_xi_sr", "bwl2_xi_six_c", "bwl2_xi_rpb_c",
    "both_tm_six_sum", "both_xi_six_sum",
    "elo_bat1_diff", "elo_abs_gap", "elo_match_qual"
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
  dt[, `:=`(
    log_v_six       = log(pmax(1.0, v_sixes_pg)),
    log_v_six_r     = log(pmax(0.005, v_six_rate)),
    night_dew       = is_night_clean * is_dew_belt,
    alt_x_male      = elevation_km * (1.0 - is_female),
    qual_x_gap      = elo_match_qual * elo_abs_gap / 10000.0,
    inn1_xi_sr_edge = bat1_xi_sr + bwl1_xi_rpb_c,
    pp1_xi_edge     = bat1_xi_pp_sr + bwl1_xi_pp_rpb,
    inn1_tm_rpo_sum = bat1_tm_rpo + bwl1_tm_rpo_conc,
    both_tm_rpo_sum = bat1_tm_rpo + bat2_tm_rpo + bwl1_tm_rpo_conc + bwl2_tm_rpo_conc,
    six_phys_idx    = both_xi_six_sum * (1.0 + 0.15 * elevation_km)
  )]
  list(dt = dt, defaults = defaults)
}

.props_xgb_cols <- function(dt) {
  intersect(c(
    "is_female", "is_club", "is_night_clean", "is_dew_belt", "night_dew",
    "elevation_km", "air_density_idx", "alt_x_male", "dew_index",
    "temp_mean", "humidity_mean", "wind_max_kmh", "cloud_cover",
    "v_n_matches", "v_sixes_pg", "v_pp1_runs_pg", "v_inn1_runs_pg",
    "v_six_rate", "v_four_rate", "v_rpo", "v_wkt_rate",
    "venue_run_rate_skill", "venue_wicket_rate_skill", "venue_boundary_rate", "venue_dot_rate",
    "bat1_tm_six_rate", "bat1_tm_rpo", "bat1_tm_pp_avg", "bat1_tm_inn_avg",
    "bwl1_tm_six_conc", "bwl1_tm_rpo_conc", "bwl1_tm_pp_conc", "bwl1_tm_inn_conc",
    "bat2_tm_six_rate", "bat2_tm_rpo", "bwl2_tm_six_conc", "bwl2_tm_rpo_conc",
    "bat1_xi_six_r", "bat1_xi_bnd_r", "bat1_xi_sr", "bat1_xi_pp_sr",
    "bwl1_xi_six_c", "bwl1_xi_rpb_c", "bwl1_xi_wkt_r", "bwl1_xi_pp_rpb",
    "bat2_xi_six_r", "bat2_xi_sr", "bwl2_xi_six_c", "bwl2_xi_rpb_c",
    "both_tm_six_sum", "both_xi_six_sum", "inn1_xi_sr_edge", "pp1_xi_edge",
    "inn1_tm_rpo_sum", "both_tm_rpo_sum", "six_phys_idx",
    "elo_bat1_diff", "elo_abs_gap", "elo_match_qual", "qual_x_gap"
  ), names(dt))
}

fit_candidate <- function(train_df) {
  prep <- .props_clean_features(train_df, stats_ref = NULL)
  dt <- prep$dt
  max_yr <- max(dt$match_year, na.rm = TRUE)
  w_tr <- 0.5^(pmax(0, max_yr - dt$match_year) / 3.5)
  xcols <- .props_xgb_cols(dt)

  f_six_form <- total_sixes ~ is_female * is_club + log_v_six + log_v_six_r +
    v_rpo + v_wkt_rate + v_four_rate +
    venue_run_rate_skill + venue_boundary_rate + venue_dot_rate +
    elevation_km + air_density_idx + alt_x_male +
    dew_index + night_dew + temp_mean + humidity_mean + wind_max_kmh +
    both_tm_six_sum + both_xi_six_sum + both_tm_rpo_sum +
    bat1_xi_six_r + bat2_xi_six_r + bwl1_xi_six_c + bwl2_xi_six_c +
    elo_match_qual + elo_abs_gap + qual_x_gap

  f_pp_form <- pp1_runs ~ is_female * is_club + v_pp1_runs_pg + v_inn1_runs_pg +
    v_rpo + v_wkt_rate + v_four_rate + v_six_rate +
    venue_run_rate_skill + venue_wicket_rate_skill + venue_boundary_rate + venue_dot_rate +
    elevation_km + air_density_idx + dew_index + night_dew + temp_mean + humidity_mean +
    bat1_tm_pp_avg + bwl1_tm_pp_conc + bat1_tm_rpo + bwl1_tm_rpo_conc +
    bat1_xi_pp_sr + bwl1_xi_pp_rpb + bat1_xi_bnd_r + bwl1_xi_wkt_r +
    elo_bat1_diff + elo_match_qual + elo_abs_gap

  f_inn_form <- inn1_runs ~ is_female * is_club + v_inn1_runs_pg + v_pp1_runs_pg +
    v_rpo + v_wkt_rate + v_four_rate + v_six_rate +
    venue_run_rate_skill + venue_wicket_rate_skill + venue_boundary_rate + venue_dot_rate +
    elevation_km + air_density_idx + dew_index + night_dew + temp_mean + humidity_mean +
    bat1_tm_inn_avg + bwl1_tm_inn_conc + inn1_tm_rpo_sum +
    bat1_xi_sr + bwl1_xi_rpb_c + bat1_xi_six_r + bwl1_xi_wkt_r +
    elo_bat1_diff + elo_match_qual + elo_abs_gap

  fit_xgb_one <- function(sub_dt, y_vec, w_vec, obj, nrounds = 180L, depth = 3L, mcw = 25, lam = 15.0, seed = 42L) {
    dm <- xgboost::xgb.DMatrix(as.matrix(sub_dt[, ..xcols]), label = y_vec, weight = w_vec)
    xgboost::xgb.train(
      params = list(
        objective = obj, tree_method = "hist", max_depth = depth, eta = 0.03,
        subsample = 0.8, colsample_bytree = 0.65, min_child_weight = mcw,
        lambda = lam, alpha = 1.0, nthread = 6L, seed = seed
      ),
      data = dm, nrounds = nrounds, verbose = 0L
    )
  }

  # Expanding-year OOF (2022-2024) to tune GLM/XGB blend weights + MLE NB dispersion & seg4 SDs
  oof_yrs <- sort(unique(dt$match_year[dt$match_year >= (max_yr - 2L) & dt$match_year <= max_yr]))
  oof_s_g <- rep(NA_real_, nrow(dt)); oof_s_x <- rep(NA_real_, nrow(dt))
  oof_p_g <- rep(NA_real_, nrow(dt)); oof_p_x <- rep(NA_real_, nrow(dt))
  oof_i_g <- rep(NA_real_, nrow(dt)); oof_i_x <- rep(NA_real_, nrow(dt))

  for (yr in oof_yrs) {
    tr_i <- which(dt$match_year < yr)
    va_i <- which(dt$match_year == yr)
    if (length(tr_i) < 400L || length(va_i) < 30L) next
    w_k <- 0.5^(pmax(0, (yr - 1L) - dt$match_year[tr_i]) / 3.5)
    gs <- stats::glm(f_six_form, family = stats::poisson(link = "log"), weights = w_k, data = dt[tr_i])
    gp <- stats::lm(f_pp_form, weights = w_k, data = dt[tr_i])
    gi <- stats::lm(f_inn_form, weights = w_k, data = dt[tr_i])

    xs <- fit_xgb_one(dt[tr_i], dt$total_sixes[tr_i], w_k, "count:poisson", nrounds = 180L, depth = 3L, mcw = 25, lam = 15.0)
    xp <- fit_xgb_one(dt[tr_i], dt$pp1_runs[tr_i],    w_k, "reg:squarederror", nrounds = 160L, depth = 3L, mcw = 30, lam = 20.0)
    xi <- fit_xgb_one(dt[tr_i], dt$inn1_runs[tr_i],   w_k, "reg:squarederror", nrounds = 180L, depth = 3L, mcw = 30, lam = 20.0)

    dva <- xgboost::xgb.DMatrix(as.matrix(dt[va_i, ..xcols]))
    oof_s_g[va_i] <- pmax(0.5, as.numeric(stats::predict(gs, newdata = dt[va_i], type = "response")))
    oof_s_x[va_i] <- pmax(0.5, as.numeric(stats::predict(xs, dva)))
    oof_p_g[va_i] <- as.numeric(stats::predict(gp, newdata = dt[va_i]))
    oof_p_x[va_i] <- as.numeric(stats::predict(xp, dva))
    oof_i_g[va_i] <- as.numeric(stats::predict(gi, newdata = dt[va_i]))
    oof_i_x[va_i] <- as.numeric(stats::predict(xi, dva))
  }

  ok <- is.finite(oof_s_g) & is.finite(oof_s_x)
  # Tune blend weight w_xgb in [0, 1] strictly on OOF
  w_six <- stats::optimize(function(w) {
    mu <- exp((1 - w) * log(oof_s_g[ok]) + w * log(oof_s_x[ok]))
    -mean(stats::dpois(as.integer(round(dt$total_sixes[ok])), lambda = pmax(0.5, mu), log = TRUE))
  }, c(0.0, 1.0))$minimum
  w_pp <- stats::optimize(function(w) {
    mu <- (1 - w) * oof_p_g[ok] + w * oof_p_x[ok]
    mean((dt$pp1_runs[ok] - mu)^2)
  }, c(0.0, 1.0))$minimum
  w_inn <- stats::optimize(function(w) {
    mu <- (1 - w) * oof_i_g[ok] + w * oof_i_x[ok]
    mean((dt$inn1_runs[ok] - mu)^2)
  }, c(0.0, 1.0))$minimum

  oof_six_mu <- exp((1 - w_six) * log(oof_s_g) + w_six * log(oof_s_x))
  oof_pp_r   <- dt$pp1_runs - ((1 - w_pp) * oof_p_g + w_pp * oof_p_x)
  oof_inn_r  <- dt$inn1_runs - ((1 - w_inn) * oof_i_g + w_inn * oof_i_x)

  # Optimize MLE NB size and heteroscedastic residual SD per seg4 strictly on OOF
  seg4 <- paste0(ifelse(dt$is_female >= 0.5, "F", "M"), "_", ifelse(dt$is_club >= 0.5, "club", "intl"))
  fit_nb_size <- function(y, mu) {
    ok_n <- is.finite(y) & is.finite(mu) & mu > 0.1
    if (sum(ok_n) < 30L) return(6.0)
    opt <- stats::optimize(function(lsz) {
      -mean(stats::dnbinom(as.integer(round(y[ok_n])), mu = mu[ok_n], size = exp(lsz), log = TRUE))
    }, c(log(0.5), log(200.0)))
    exp(opt$minimum)
  }
  nb_sizes <- list(); sd_pp_map <- list(); sd_inn_map <- list()
  pool_sz     <- fit_nb_size(dt$total_sixes[ok], oof_six_mu[ok])
  pool_sd_pp  <- stats::sd(oof_pp_r[ok])
  pool_sd_inn <- stats::sd(oof_inn_r[ok])
  for (sg in c("M_intl", "F_intl", "M_club", "F_club")) {
    idx <- which(seg4 == sg & ok)
    nb_sizes[[sg]]   <- if (length(idx) >= 60L) fit_nb_size(dt$total_sixes[idx], oof_six_mu[idx]) else pool_sz
    sd_pp_map[[sg]]  <- if (length(idx) >= 60L) max(5.0, stats::sd(oof_pp_r[idx])) else max(5.0, pool_sd_pp)
    sd_inn_map[[sg]] <- if (length(idx) >= 60L) max(15.0, stats::sd(oof_inn_r[idx])) else max(15.0, pool_sd_inn)
  }

  # Fit full <= 2024 GLM + multi-seed XGBoost ensembles
  f_six <- stats::glm(f_six_form, family = stats::poisson(link = "log"), weights = w_tr, data = dt)
  f_pp  <- stats::lm(f_pp_form,   weights = w_tr, data = dt)
  f_inn <- stats::lm(f_inn_form,  weights = w_tr, data = dt)

  seeds <- c(42L, 101L)
  xgb_six <- lapply(seeds, function(s) fit_xgb_one(dt, dt$total_sixes, w_tr, "count:poisson", 180L, 3L, 25, 15.0, s))
  xgb_pp  <- lapply(seeds, function(s) fit_xgb_one(dt, dt$pp1_runs,    w_tr, "reg:squarederror", 160L, 3L, 30, 20.0, s))
  xgb_inn <- lapply(seeds, function(s) fit_xgb_one(dt, dt$inn1_runs,   w_tr, "reg:squarederror", 180L, 3L, 30, 20.0, s))

  list(
    name       = "h2_xi_six_rate_team_gbdt_stack",
    defaults   = prep$defaults,
    xcols      = xcols,
    f_six      = f_six,
    f_pp       = f_pp,
    f_inn      = f_inn,
    xgb_six    = xgb_six,
    xgb_pp     = xgb_pp,
    xgb_inn    = xgb_inn,
    w_six      = w_six,
    w_pp       = w_pp,
    w_inn      = w_inn,
    nb_sizes   = nb_sizes,
    sd_pp_map  = sd_pp_map,
    sd_inn_map = sd_inn_map
  )
}

predict_candidate <- function(model, test_x) {
  prep <- .props_clean_features(test_x, stats_ref = model$defaults)
  te <- prep$dt
  xcols <- model$xcols
  dte <- xgboost::xgb.DMatrix(as.matrix(te[, ..xcols]))

  avg_xgb <- function(mods) {
    out <- numeric(nrow(te))
    for (m in mods) out <- out + as.numeric(stats::predict(m, dte)) / length(mods)
    out
  }

  mu_six_g <- pmax(0.5, as.numeric(stats::predict(model$f_six, newdata = te, type = "response")))
  mu_six_x <- pmax(0.5, avg_xgb(model$xgb_six))
  mu_six   <- pmin(45.0, pmax(0.5, exp((1.0 - model$w_six) * log(mu_six_g) + model$w_six * log(mu_six_x))))

  mu_pp_g  <- as.numeric(stats::predict(model$f_pp, newdata = te))
  mu_pp_x  <- avg_xgb(model$xgb_pp)
  mu_pp    <- pmin(95.0, pmax(10.0, (1.0 - model$w_pp) * mu_pp_g + model$w_pp * mu_pp_x))

  mu_inn_g <- as.numeric(stats::predict(model$f_inn, newdata = te))
  mu_inn_x <- avg_xgb(model$xgb_inn)
  mu_inn   <- pmin(280.0, pmax(40.0, (1.0 - model$w_inn) * mu_inn_g + model$w_inn * mu_inn_x))

  seg4 <- paste0(ifelse(te$is_female >= 0.5, "F", "M"), "_", ifelse(te$is_club >= 0.5, "club", "intl"))
  sz_six <- vapply(seg4, function(sg) model$nb_sizes[[sg]] %||% 6.0, numeric(1L))
  sd_pp  <- vapply(seg4, function(sg) model$sd_pp_map[[sg]] %||% 13.0, numeric(1L))
  sd_inn <- vapply(seg4, function(sg) model$sd_inn_map[[sg]] %||% 36.0, numeric(1L))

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

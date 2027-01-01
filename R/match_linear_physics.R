#' Antisymmetric Regularised Linear-Physics Head & v9 Hybrid for Cricket
#'
#' Production implementation of the Bouncerverse v9 Linear-Physics Hybrid
#' discovered via Betfair Exchange Closing-Line Market-Residual Regression
#' (`eval_v7_cricket_vs_betfair.R`):
#' \itemize{
#'   \item Shallow gradient-boosted trees (`min_child_weight = 20`) clip extreme
#'     favourite tails in International mismatches (`elo_diff_result` market
#'     residual `t = +19.48`).
#'   \item Fitting an exact antisymmetric L2-regularised logistic head
#'     (`(y, X) + (1 - y, -X)`, zero intercept by construction) separately for
#'     International (`is_club == 0`) vs Franchise Club (`is_club == 1`) matches
#'     and blending in logit space with `v7` XGBoost cuts Full T20 OOS LogLoss
#'     (`2022-2026`, `n = 7,684`) by `-0.00775` (`0.60140 -> 0.59365`,
#'     `p < 0.00001`) and Betfair Closing LogLoss (`n = 1,869`) by `-0.01055`
#'     (`-0.03059` on International T20s) with strictly market-free inputs.
#' }
#'
#' @name match-linear-physics
NULL

#' Default differential feature columns for the v9 Linear-Physics head
#'
#' @return Character vector of antisymmetric differential feature names.
#' @export
default_cricket_linear_physics_cols <- function() {
  c(
    "elo_diff_result", "elo_diff_roster", "rt_eta", "rt_diff",
    "pr2_bat6_diff", "pr2_bwl5_diff",
    "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
    "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
    "spin_sh_diff", "spin_x_venue_diff", "team1_is_home",
    "bat_scoring_diff", "bowl_economy_diff",
    "runs_skill_diff", "wicket_skill_diff",
    "kal_eta", "kal_diff", "kal_fast_eta", "kal_burst_diff",
    "dr_t", "dw_t"
  )
}

#' Fit an antisymmetric L2-regularised Linear-Physics head for cricket
#'
#' Trains an exact orientation-symmetric logistic model (mirroring `(y, X)` with
#' `(1 - y, -X)` so the intercept is mathematically zero and `P(A, B) + P(B, A) == 1`)
#' with optional time-decay weights and separate slopes per segment (e.g.
#' International vs Franchise Club).
#'
#' @param data Data frame / `data.table` of historical matches strictly prior to
#'   evaluation.
#' @param feature_cols Character vector of differential feature column names.
#'   Defaults to those in [default_cricket_linear_physics_cols()] present in `data`.
#' @param target_col Binary outcome column (`1` = team1 wins, `0` = team2 wins).
#' @param segment_col Optional column partitioning segments with distinct slopes
#'   (default `"is_club"`, e.g. `0` = International, `1` = Club). Set `NULL` for
#'   a single pooled model.
#' @param date_col Optional match date column used for exponential recency decay.
#' @param as_of_date Reference date for recency weights (defaults to `max(date)`).
#' @param lambda L2 regularisation strength (scaled by `1 / n_segment`, default `15.0`).
#' @param halflife_years Exponential decay half-life in years (default `5.0`; set
#'   `Inf` for uniform weights).
#' @param min_segment_rows Minimum training rows required to fit a segment-specific
#'   model before falling back to the pooled fit (default `50L`).
#' @return An object of class `"cricket_linear_physics"`.
#' @export
fit_cricket_linear_physics <- function(data,
                                       feature_cols = NULL,
                                       target_col = "team1_wins",
                                       segment_col = "is_club",
                                       date_col = "match_date",
                                       as_of_date = NULL,
                                       lambda = 15.0,
                                       halflife_years = 5.0,
                                       min_segment_rows = 50L) {
  df <- as.data.frame(data)
  if (is.null(feature_cols)) {
    feature_cols <- intersect(default_cricket_linear_physics_cols(), names(df))
  } else {
    feature_cols <- intersect(feature_cols, names(df))
  }
  if (length(feature_cols) == 0L) {
    stop("No valid feature_cols found in `data`.", call. = FALSE)
  }
  if (!(target_col %in% names(df))) {
    stop(sprintf("Target column '%s' not found in `data`.", target_col), call. = FALSE)
  }

  y_all <- as.numeric(df[[target_col]])
  keep <- is.finite(y_all) & y_all %in% c(0, 1)
  df <- df[keep, , drop = FALSE]
  y_all <- y_all[keep]
  if (nrow(df) < 10L) {
    stop("Need at least 10 labelled matches to fit cricket_linear_physics.", call. = FALSE)
  }

  # Recency weights
  w_all <- rep(1.0, nrow(df))
  if (!is.null(date_col) && (date_col %in% names(df)) && is.finite(halflife_years) && halflife_years > 0) {
    dts <- as.Date(df[[date_col]])
    ref_d <- if (is.null(as_of_date)) max(dts, na.rm = TRUE) else as.Date(as_of_date)
    age_y <- pmax(0, as.numeric(ref_d - dts) / 365.25)
    age_y[!is.finite(age_y)] <- 0
    w_all <- 0.5^(age_y / halflife_years)
  }

  fit_one <- function(sub_df, y_sub, w_sub) {
    X <- as.matrix(sub_df[, feature_cols, drop = FALSE])
    storage.mode(X) <- "double"
    sdv <- apply(X, 2L, function(z) stats::sd(z, na.rm = TRUE))
    sdv[!is.finite(sdv) | sdv < 1e-6] <- 1.0
    for (j in seq_along(feature_cols)) {
      v <- X[, j]
      X[, j] <- ifelse(is.finite(v), v, 0.0) / sdv[j]
    }

    # Exact mirror symmetry: (y, X) + (1 - y, -X) => zero intercept by construction
    Xfit <- rbind(X, -X)
    yfit <- c(y_sub, 1.0 - y_sub)
    wfit <- rep(w_sub, 2L)
    wsum <- sum(wfit)
    n_obs <- nrow(X)

    obj <- function(b) {
      eta <- pmin(20.0, pmax(-20.0, as.numeric(Xfit %*% b)))
      p <- stats::plogis(eta)
      -sum(wfit * (yfit * log(pmax(1e-7, p)) + (1.0 - yfit) * log(pmax(1e-7, 1.0 - p)))) / wsum +
        0.5 * (lambda / n_obs) * sum(b^2)
    }
    gr <- function(b) {
      eta <- pmin(20.0, pmax(-20.0, as.numeric(Xfit %*% b)))
      p <- stats::plogis(eta)
      as.numeric(crossprod(Xfit, wfit * (p - yfit))) / wsum + (lambda / n_obs) * b
    }

    opt <- stats::optim(rep(0.0, ncol(Xfit)), obj, gr, method = "BFGS")
    beta <- opt$par
    names(beta) <- feature_cols
    names(sdv) <- feature_cols
    list(beta = beta, sd = sdv, n_train = n_obs, convergence = opt$convergence)
  }

  pooled <- fit_one(df, y_all, w_all)
  seg_fits <- list()
  use_seg <- !is.null(segment_col) && (segment_col %in% names(df))
  if (use_seg) {
    seg_vals <- sort(unique(as.character(df[[segment_col]][!is.na(df[[segment_col]])])))
    for (sv in seg_vals) {
      idx <- which(as.character(df[[segment_col]]) == sv)
      if (length(idx) >= min_segment_rows) {
        seg_fits[[sv]] <- fit_one(df[idx, , drop = FALSE], y_all[idx], w_all[idx])
      }
    }
  }

  structure(
    list(
      feature_cols = feature_cols,
      segment_col = if (use_seg) segment_col else NULL,
      pooled = pooled,
      segments = seg_fits,
      lambda = lambda,
      halflife_years = halflife_years
    ),
    class = "cricket_linear_physics"
  )
}

#' Predict win probabilities from a `cricket_linear_physics` model
#'
#' Guarantees exact antisymmetry: negating all differential features flips
#' `p` to `1 - p` to machine precision.
#'
#' @param object Fitted `"cricket_linear_physics"` object from
#'   [fit_cricket_linear_physics()].
#' @param newdata Data frame / `data.table` containing `object$feature_cols`
#'   (missing columns are treated as neutral `0`).
#' @param type Either `"response"` (probabilities in `(0, 1)`) or `"link"`
#'   (log-odds).
#' @param ... Unused.
#' @return Numeric vector of predicted team1 win probabilities or log-odds.
#' @export
predict_cricket_linear_physics <- function(object, newdata, type = c("response", "link"), ...) {
  type <- match.arg(type)
  df <- as.data.frame(newdata)
  n <- nrow(df)
  if (n == 0L) return(numeric(0L))

  cols <- object$feature_cols
  X <- matrix(0.0, nrow = n, ncol = length(cols))
  colnames(X) <- cols
  for (j in seq_along(cols)) {
    cc <- cols[j]
    if (cc %in% names(df)) {
      v <- as.numeric(df[[cc]])
      X[, j] <- ifelse(is.finite(v), v, 0.0)
    }
  }

  eta <- rep(NA_real_, n)
  seg_col <- object$segment_col
  if (!is.null(seg_col) && (seg_col %in% names(df)) && length(object$segments) > 0L) {
    s_chr <- as.character(df[[seg_col]])
    for (sv in names(object$segments)) {
      idx <- which(s_chr == sv)
      if (length(idx) > 0L) {
        sf <- object$segments[[sv]]
        Xs <- sweep(X[idx, , drop = FALSE], 2L, sf$sd, "/")
        eta[idx] <- as.numeric(Xs %*% sf$beta)
      }
    }
  }

  miss <- which(!is.finite(eta))
  if (length(miss) > 0L) {
    pf <- object$pooled
    Xp <- sweep(X[miss, , drop = FALSE], 2L, pf$sd, "/")
    eta[miss] <- as.numeric(Xp %*% pf$beta)
  }

  eta <- pmin(20.0, pmax(-20.0, eta))
  if (type == "link") eta else stats::plogis(eta)
}

#' Fit strictly-OOS segment logit-blend weights for the v9 Hybrid
#'
#' Optimises the linear-physics weight `w in [0, 1]` minimizing binary log-loss
#' of `plogis(w * qlogis(p_lin) + (1 - w) * qlogis(p_xgb))` separately for
#' International vs Club matches (falling back to defaults when `n < min_rows`).
#'
#' @param y Binary outcome vector (`0`/`1`).
#' @param p_lin Out-of-sample probabilities from [predict_cricket_linear_physics()].
#' @param p_xgb Out-of-sample probabilities from the v7 XGBoost model.
#' @param is_club Optional indicator (`1`/`TRUE` = club, `0`/`FALSE` = international).
#' @param min_rows Minimum rows per segment required to optimise `w` (default `200L`).
#' @param default_w Fallback weight when a segment has fewer than `min_rows` (default `0.55`).
#' @return Named list with `w_intl`, `w_club`, and `w_pooled`.
#' @export
fit_cricket_v9_weights <- function(y, p_lin, p_xgb, is_club = NULL,
                                   min_rows = 200L, default_w = 0.55) {
  clip_p <- function(p) pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p)))
  ll_fn <- function(yy, pp) -(yy * log(clip_p(pp)) + (1.0 - yy) * log(1.0 - clip_p(pp)))
  fit_w <- function(yy, pl, px) {
    ok <- is.finite(yy) & is.finite(pl) & is.finite(px)
    if (sum(ok) < min_rows) return(default_w)
    ll_l <- stats::qlogis(clip_p(pl[ok]))
    ll_x <- stats::qlogis(clip_p(px[ok]))
    stats::optimize(function(w) mean(ll_fn(yy[ok], stats::plogis(w * ll_l + (1.0 - w) * ll_x))),
                    c(0.0, 1.0))$minimum
  }

  w_pool <- fit_w(y, p_lin, p_xgb)
  if (is.null(is_club)) {
    return(list(w_intl = w_pool, w_club = w_pool, w_pooled = w_pool))
  }
  cl <- as.logical(as.numeric(is_club) > 0.5)
  list(
    w_intl = fit_w(y[!cl], p_lin[!cl], p_xgb[!cl]),
    w_club = fit_w(y[cl], p_lin[cl], p_xgb[cl]),
    w_pooled = w_pool
  )
}

#' Blend v9 Linear-Physics and v7 XGBoost probabilities in logit space
#'
#' Preserves exact orientation symmetry when both input models are symmetric.
#'
#' @param p_lin Probabilities from [predict_cricket_linear_physics()].
#' @param p_xgb Probabilities from the XGBoost match model.
#' @param is_club Optional indicator (`1`/`TRUE` = club, `0`/`FALSE` = international).
#' @param w_intl Logit weight on `p_lin` for International matches (default `0.70`).
#' @param w_club Logit weight on `p_lin` for Franchise Club matches (default `0.50`).
#' @return Numeric vector of blended win probabilities in `(0, 1)`.
#' @export
blend_cricket_v9_hybrid <- function(p_lin, p_xgb, is_club = NULL,
                                    w_intl = 0.70, w_club = 0.50) {
  clip_p <- function(p) pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p)))
  l_lin <- stats::qlogis(clip_p(p_lin))
  l_xgb <- stats::qlogis(clip_p(p_xgb))
  w <- if (is.null(is_club)) {
    rep(0.5 * (w_intl + w_club), length(l_lin))
  } else {
    ifelse(as.logical(as.numeric(is_club) > 0.5), w_club, w_intl)
  }
  stats::plogis(w * l_lin + (1.0 - w) * l_xgb)
}

#' Add Strictly-Causal Roster-First Franchise & 4-Segment Features (Cricket v10)
#'
#' Directly targets the IPL/BPL/MLC expansion-franchise and mega-auction churn
#' defect exposed by Betfair closing residuals (`pr2_bat6_diff t = +10.08`):
#' \itemize{
#'   \item Computes strictly prior team match counts (`t1_prior_g`, `t2_prior_g`,
#'     `min_tm_g`).
#'   \item Shrinks stale team Elo on young/expansion franchise clubs via
#'     `elo_diff_shrunk = elo_diff_result * (min_tm_g / (min_tm_g + shrink_games))`
#'     so Named-XI player ratings (`pr2_bat6_diff`, `pr2_bwl5_diff`) dominate
#'     when a franchise has thin history.
#'   \item Builds a composite roster strength differential (`pr2_comp_diff`) and
#'     4-way segment key `seg4` (`M_intl`, `F_intl`, `M_club`, `F_club`).
#' }
#' Proven on Full T20 OOS (`2022-2026`, `n = 7,684`): cuts LL to `0.59269`
#' (`-0.00871` vs Base) and cuts Betfair Cricket gap (`n = 1,869`) by 41 percent
#' (`0.62426 -> 0.61015`, `-0.00356` vs v9, `p = 0.0116`), winning all 4
#' `Gender x TeamType` segments and beating Betfair outright in `F_club`.
#'
#' @param data Data frame / `data.table` with `match_id`, `match_date`,
#'   `team1_id`, `team2_id`, `is_club`, `is_female`, `elo_diff_result`, and
#'   optional `pr2_bat6_diff`, `pr2_bwl5_diff`.
#' @param shrink_games Empirical-Bayes shrinkage games for franchise team Elo
#'   (default `15.0`).
#' @return A copy of `data` with `t1_prior_g`, `t2_prior_g`, `min_tm_g`,
#'   `elo_diff_shrunk`, `pr2_comp_diff`, and `seg4` attached.
#' @export
add_cricket_roster_first_features <- function(data, shrink_games = 15.0) {
  dt <- data.table::copy(data.table::as.data.table(data))
  if (nrow(dt) == 0L) return(dt)
  dt[, match_date := as.Date(match_date)]
  data.table::setorderv(dt, c("match_date", "match_id"))

  tm_apps <- data.table::rbindlist(list(
    dt[, .(match_id, match_date, tid = as.character(team1_id))],
    dt[, .(match_id, match_date, tid = as.character(team2_id))]
  ))
  data.table::setorderv(tm_apps, c("tid", "match_date", "match_id"))
  tm_apps[, prior_tm_games := seq_len(.N) - 1L, by = tid]

  m1 <- match(paste(dt$match_id, dt$team1_id, sep = "|"),
              paste(tm_apps$match_id, tm_apps$tid, sep = "|"))
  m2 <- match(paste(dt$match_id, dt$team2_id, sep = "|"),
              paste(tm_apps$match_id, tm_apps$tid, sep = "|"))
  dt[, `:=`(
    t1_prior_g = as.numeric(tm_apps$prior_tm_games[m1]),
    t2_prior_g = as.numeric(tm_apps$prior_tm_games[m2])
  )]
  dt[is.na(t1_prior_g), t1_prior_g := 0.0]
  dt[is.na(t2_prior_g), t2_prior_g := 0.0]
  dt[, min_tm_g := pmin(t1_prior_g, t2_prior_g)]

  ic <- as.numeric(dt$is_club) > 0.5
  eff_w <- ifelse(ic, dt$min_tm_g / (dt$min_tm_g + shrink_games), 1.0)
  dt[, elo_diff_shrunk := as.numeric(elo_diff_result) * eff_w]

  b6 <- if ("pr2_bat6_diff" %in% names(dt)) ifelse(is.finite(dt$pr2_bat6_diff), as.numeric(dt$pr2_bat6_diff), 0.0) else rep(0.0, nrow(dt))
  b5 <- if ("pr2_bwl5_diff" %in% names(dt)) ifelse(is.finite(dt$pr2_bwl5_diff), as.numeric(dt$pr2_bwl5_diff), 0.0) else rep(0.0, nrow(dt))
  dt[, pr2_comp_diff := 0.55 * b6 + 0.45 * b5]
  dt[, seg4 := paste0(ifelse(as.numeric(is_female) > 0.5, "F", "M"), "_",
                      ifelse(ic, "club", "intl"))]
  if (!data.table::is.data.table(data)) as.data.frame(dt) else dt[]
}

#' Fit Cricket v11 Split International vs Franchise-Club Linear-Physics Pair
#'
#' Resolves the opposite-sign Betfair residual discovery (`Club` team Elo
#' over-weighted `t = -11.43` vs `Intl` team Elo under-weighted `t = +6.45`)
#' by fitting two dedicated antisymmetric `cricket_linear_physics` heads:
#' \itemize{
#'   \item **International (`is_club == 0`):** unclipped full Elo + Named-XI `pr2`
#'     + Phase XI + Spin (`lambda_intl = 8.0`), segmented by gender.
#'   \item **Franchise Club (`is_club == 1`):** drops raw stale team Elo and relies
#'     on roster-first Named-XI `pr2_bat6`/`pr2_bwl5`/`pr2_comp_diff` + `elo_diff_shrunk`
#'     + Phase XI + Spin (`lambda_club = 25.0`), segmented by gender.
#' }
#'
#' @param data Historical match data with `is_club`, `is_female`, `team1_wins`,
#'   and roster-first features from [add_cricket_roster_first_features()].
#' @param lambda_intl L2 penalty for International head (default `8.0`).
#' @param lambda_club L2 penalty for Franchise Club head (default `25.0`).
#' @return An object of class `"cricket_v11_split"`.
#' @export
fit_cricket_v11_split <- function(data, lambda_intl = 8.0, lambda_club = 25.0) {
  dt <- data.table::as.data.table(data)
  if (!("elo_diff_shrunk" %in% names(dt)) && all(c("match_id", "match_date", "team1_id", "team2_id", "elo_diff_result") %in% names(dt))) {
    dt <- add_cricket_roster_first_features(dt)
  }
  c_intl <- intersect(c("elo_diff_result", "elo_diff_roster", "rt_eta", "rt_diff",
                        "kal_eta", "kal_diff", "kal_burst_diff",
                        "dr_t", "dw_t",
                        "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff",
                        "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
                        "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
                        "spin_sh_diff", "spin_x_venue_diff", "bat_matchup_diff", "team1_is_home",
                        "bat_scoring_diff", "bowl_economy_diff"), names(dt))
  c_club <- intersect(c("pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "elo_diff_shrunk",
                        "kal_eta", "kal_fast_eta", "kal_burst_diff",
                        "dr_t", "dw_t",
                        "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
                        "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
                        "spin_sh_diff", "spin_x_venue_diff", "bat_matchup_diff", "team1_is_home",
                        "bat_scoring_diff", "bowl_economy_diff"), names(dt))

  d_intl <- dt[as.numeric(is_club) <= 0.5]
  d_club <- dt[as.numeric(is_club) > 0.5]
  fit_i <- if (nrow(d_intl) >= 20L && length(c_intl) > 0L) {
    fit_cricket_linear_physics(d_intl, feature_cols = c_intl, segment_col = "is_female",
                               lambda = lambda_intl, halflife_years = 5.0)
  } else NULL
  fit_c <- if (nrow(d_club) >= 20L && length(c_club) > 0L) {
    fit_cricket_linear_physics(d_club, feature_cols = c_club, segment_col = "is_female",
                               lambda = lambda_club, halflife_years = 3.5)
  } else NULL
  structure(list(intl = fit_i, club = fit_c, lambda_intl = lambda_intl, lambda_club = lambda_club),
            class = "cricket_v11_split")
}

#' Predict win probabilities from a `cricket_v11_split` model
#'
#' @param object Fitted `"cricket_v11_split"` from [fit_cricket_v11_split()].
#' @param newdata Data frame / `data.table` containing `is_club`, `is_female`, and
#'   differential features.
#' @return Numeric vector of orientation-symmetric win probabilities in `(0, 1)`.
#' @export
predict_cricket_v11_split <- function(object, newdata) {
  dt <- data.table::as.data.table(newdata)
  n <- nrow(dt)
  if (n == 0L) return(numeric(0L))
  p <- rep(0.5, n)
  is_cl <- as.numeric(dt$is_club) > 0.5
  ii <- which(!is_cl); ci <- which(is_cl)
  if (length(ii) > 0L && !is.null(object$intl)) p[ii] <- predict_cricket_linear_physics(object$intl, dt[ii])
  if (length(ci) > 0L && !is.null(object$club)) p[ci] <- predict_cricket_linear_physics(object$club, dt[ci])
  p
}

#' Adjust Test Cricket 3-class probabilities using era calibration and 5-day rain (`sportweather`)
#'
#' Re-allocates win/draw/loss probability mass using a modern 5-day Test era
#' calibration shift (`format_era = "test_5d"`) and optional 5-day forecast rain
#' via `sportweather::sw_test_expected_overs_lost()` centered around
#' `baseline_draw_idx`, while preserving the exact conditional `team1` vs `team2`
#' win ratio.
#'
#' Meteorological lead-time damping (`lead_days`) attenuates ONLY the forecast
#' weather shift (weight `1.0` for `lead_days <= 2`, fading linearly to `0.0` at
#' `lead_days >= 5`, matching the Open-Meteo Previous Runs historical forecast
#' skill drop where 5-day rain MAE more than doubles past 3 days out in
#' `eval_test_draw_historical_forecast_oos.py`). The `format_era = "test_5d"`
#' shift stays active at all lead times and when `rain_5d_mm` is `NA`.
#'
#' @param p_t1,p_draw,p_t2 Base pre-weather 3-class probabilities (`p_t1 + p_draw + p_t2 == 1`).
#' @param rain_5d_mm Expected 5-day cumulative match rainfall (mm), or `NA_real_`
#'   when no forecast is available (applies zero weather shift while keeping
#'   any `format_era` shift active).
#' @param rain_days Optional expected number of wet match days (`>= 2 mm`).
#' @param rain_logit_slope Calibrated logit lift per unit `rain_draw_index` (default `1.65`).
#' @param baseline_draw_idx Climatological baseline `rain_draw_index` around which
#'   the logit shift is centered so dry forecasts decrease Draw probability instead
#'   of leaving it unchanged (default `0.18`; set `0.0` for legacy uncentered behavior).
#' @param format_era Optional format-era draw calibration mode: `"pooled"` (default,
#'   no era shift - backward compatible), `"test_5d"` (post-2019 WTC/Bazball 5-day
#'   Test draw calibration: pulls inflated pooled/pre-2019 draw priors toward the
#'   modern ~14% 5-day baseline; note this is an internal base-rate shift, NOT a
#'   Betfair Close delta - always compare paired `ll_mod - ll_bf` against close),
#'   or `"fc_4d"` (4-day County/Shield First-Class matches).
#' @param era_logit_shift Hand-set logit offset applied when `format_era = "test_5d"`
#'   (default `-0.85`, corresponding to shifting a ~0.28 pooled draw prior to ~0.14).
#' @param lead_days Days from forecast issue date to match start (default `0` for
#'   backward compatibility). Damps ONLY the weather shift: `lead_days <= 2` uses
#'   weight `1.0`, `2 < lead_days < 5` fades linearly as `(5 - lead_days) / 3`,
#'   and `lead_days >= 5` uses weight `0.0`. Does not damp `format_era`.
#' @return A `data.frame` with adjusted `p_t1`, `p_draw`, `p_t2`, and
#'   `expected_overs_lost` (`NA_real_` where `rain_5d_mm` is missing).
#' @export
adjust_test_draw_with_weather <- function(p_t1, p_draw, p_t2,
                                          rain_5d_mm = NA_real_,
                                          rain_days = NA_real_,
                                          rain_logit_slope = 1.65,
                                          baseline_draw_idx = 0.18,
                                          format_era = c("pooled", "test_5d", "fc_4d"),
                                          era_logit_shift = -0.85,
                                          lead_days = 0) {
  format_era <- match.arg(format_era)
  if (length(p_t1) == 0L || length(p_draw) == 0L || length(p_t2) == 0L) {
    return(data.frame(
      p_t1 = numeric(0L),
      p_draw = numeric(0L),
      p_t2 = numeric(0L),
      expected_overs_lost = numeric(0L)
    ))
  }
  n <- max(
    length(p_t1), length(p_draw), length(p_t2),
    length(rain_5d_mm), length(rain_days), length(lead_days)
  )

  pt1 <- rep_len(as.numeric(p_t1), n)
  pd_in <- rep_len(as.numeric(p_draw), n)
  pt2 <- rep_len(as.numeric(p_t2), n)
  r5_raw <- rep_len(as.numeric(rain_5d_mm), n)
  rd_raw <- rep_len(as.numeric(rain_days), n)
  ld <- rep_len(as.numeric(lead_days), n)
  ld[!is.finite(ld)] <- 0.0

  # Smooth meteorological lead-time attenuation (weather term ONLY; never damps format_era)
  wx_weight <- ifelse(ld <= 2.0, 1.0, ifelse(ld >= 5.0, 0.0, (5.0 - ld) / 3.0))
  has_rain <- is.finite(r5_raw)

  overs_lost <- rep(NA_real_, n)
  draw_idx <- rep(NA_real_, n)
  if (any(has_rain)) {
    r5_ok <- r5_raw[has_rain]
    rd_ok <- rd_raw[has_rain]
    if (requireNamespace("sportweather", quietly = TRUE)) {
      ov <- getExportedValue("sportweather", "sw_test_expected_overs_lost")(r5_ok, rain_days = rd_ok)
      overs_lost[has_rain] <- as.numeric(ov$expected_overs_lost)
      draw_idx[has_rain]   <- as.numeric(ov$rain_draw_index)
    } else {
      r5_pos <- pmax(0.0, r5_ok)
      ol_ok <- 280.0 * (1.0 - exp(-r5_pos / 55.0))
      overs_lost[has_rain] <- ol_ok
      draw_idx[has_rain]   <- pmin(1.0, ol_ok / 225.0)
    }
  }

  pd0 <- pmin(1.0 - 1e-6, pmax(1e-6, pd_in))
  era_adj <- if (identical(format_era, "test_5d")) as.numeric(era_logit_shift) else 0.0
  wx_shift <- ifelse(
    has_rain & (wx_weight > 0.0),
    wx_weight * as.numeric(rain_logit_slope) * (draw_idx - as.numeric(baseline_draw_idx)),
    0.0
  )
  pd1 <- stats::plogis(stats::qlogis(pd0) + era_adj + wx_shift)

  # Preserve exact conditional Team1 vs Team2 ratio among non-draw mass
  w_sum <- pmax(1e-9, pt1 + pt2)
  rem <- 1.0 - pd1
  data.frame(
    p_t1 = rem * (pt1 / w_sum),
    p_draw = pd1,
    p_t2 = rem * (pt2 / w_sum),
    expected_overs_lost = overs_lost
  )
}

#' Add Strictly-Causal Online Layoff-Adaptive Dual Kalman EKF Features (Cricket v14)
#'
#' Computes strictly chronological, zero-leakage Online Layoff-Adaptive Extended
#' Kalman Filter (EKF) team strength states across International and Franchise
#' Club cricket. Maintains both a smooth EKF state and a fast franchise-burst
#' EKF state with off-season mean reversion toward tier priors, capturing
#' intra-tournament club form bursts while discounting stale prior-season
#' franchise rosters.
#'
#' Verified strictly OOS (`2022-2026`, `eval_v14_cricket_kalman_dew_oos.R`):
#' cuts T20 Betfair Closing LL by `-0.00156` (`n = 1,956`, `p = 0.0160`;
#' Club Close `-0.00182`, `p = 0.0281`), cuts T20 Betfair Balanced Open LL by
#' `-0.00155` (`-0.00261` blended, `p = 0.0113`) while lifting Open `>=3pp` ROI
#' from `+11.57%` (`+100.6u`) to `+14.61%` (`+126.4u`, `p < 0.001`), and cuts
#' ODI Betfair Closing LL by `-0.00244` (`n = 508`).
#'
#' @param data Data frame / `data.table` with `match_id`, `match_date`,
#'   `team1_id`, `team2_id`, `team1_wins`, and optional `is_club`, `t1_m`/`team1`,
#'   `t2_m`/`team2`, `team1_is_home`.
#' @param q_day_intl Daily variance diffusion for International teams (default `0.00035`).
#' @param q_m_intl Per-match process variance for International teams (default `0.014`).
#' @param q_day_club Daily variance diffusion for Franchise Club teams (default `0.00180`).
#' @param q_m_club Per-match process variance for Franchise Club teams (default `0.042`).
#' @param offseason_tau_club Exponential mean-reversion time constant (days)
#'   applied to Club teams after layoffs `> 45` days (default `240.0`).
#' @param offseason_tau_intl Gentle continuous exponential mean-reversion time
#'   constant (days) applied to International teams toward their tier prior
#'   (default `1200.0`).
#' @param fm_prior Prior log-odds strength for International Full Members
#'   (default `1.40`).
#' @param assoc_prior Prior log-odds strength for International Associate
#'   members (default `-1.40`).
#' @param p0 Initial team prior variance (default `0.55`).
#' @param p_max Upper cap on team state variance (default `1.10`).
#' @param home_adv Fixed log-odds home-ground advantage inside the EKF observation
#'   model (default `0.14`).
#' @return A copy of `data` with strictly pre-match `kal_diff`, `kal_eta`,
#'   `kal_vsum`, `kal_p`, `kal_burst_diff`, and `kal_fast_eta` attached.
#' @export
add_cricket_adaptive_kalman_features <- function(data,
                                                 q_day_intl = 0.00035,
                                                 q_m_intl = 0.014,
                                                 q_day_club = 0.00180,
                                                 q_m_club = 0.042,
                                                 offseason_tau_club = 240.0,
                                                 offseason_tau_intl = 1200.0,
                                                 fm_prior = 1.40,
                                                 assoc_prior = -1.40,
                                                 p0 = 0.55,
                                                 p_max = 1.10,
                                                 home_adv = 0.14) {
  dt <- data.table::copy(data.table::as.data.table(data))
  if (nrow(dt) == 0L) return(if (!data.table::is.data.table(data)) as.data.frame(dt) else dt)

  dt[, match_date := as.Date(match_date)]
  data.table::setorderv(dt, c("match_date", "match_id"))
  n <- nrow(dt)

  full_members <- tolower(c(
    "Australia", "England", "India", "New Zealand", "Pakistan", "South Africa",
    "Sri Lanka", "West Indies", "Bangladesh", "Zimbabwe", "Ireland", "Afghanistan"
  ))

  t1_raw <- if ("t1_m" %in% names(dt)) as.character(dt$t1_m) else if ("team1" %in% names(dt)) as.character(dt$team1) else rep("", n)
  t2_raw <- if ("t2_m" %in% names(dt)) as.character(dt$t2_m) else if ("team2" %in% names(dt)) as.character(dt$team2) else rep("", n)
  is_cl_vec <- if ("is_club" %in% names(dt)) {
    v <- as.numeric(dt$is_club); is.finite(v) & v > 0.5
  } else if ("team_type" %in% names(dt)) {
    tolower(trimws(as.character(dt$team_type))) == "club"
  } else {
    rep(FALSE, n)
  }
  tt_vec <- ifelse(is_cl_vec, "club", "international")

  g_vec <- if ("gender" %in% names(dt)) {
    gv <- tolower(trimws(as.character(dt$gender)))
    gv[is.na(gv) | !nzchar(gv)] <- "male"
    gv
  } else if ("is_female" %in% names(dt)) {
    ifelse(is.finite(as.numeric(dt$is_female)) & as.numeric(dt$is_female) > 0.5, "female", "male")
  } else {
    ifelse(
      grepl("\\s+women('s)?$|\\(women\\)$", t1_raw, ignore.case = TRUE) |
        grepl("\\s+women('s)?$|\\(women\\)$", t2_raw, ignore.case = TRUE),
      "female", "male"
    )
  }

  canon_kal_name <- function(x, is_cl) {
    s <- as.character(normalize_cricket_team_alias(x))
    s[is.na(s)] <- ""
    if (any(is_cl)) {
      s[is_cl] <- canonicalize_cricket_franchise(s[is_cl])
    }
    s <- tolower(trimws(s))
    s <- gsub("\\s+women('s)?$", "", s)
    s <- gsub("\\s*\\(women\\)$", "", s)
    s <- gsub("\\s+men('s)?$", "", s)
    gsub("\\s+", " ", trimws(s))
  }

  t1_can <- canon_kal_name(t1_raw, is_cl_vec)
  t2_can <- canon_kal_name(t2_raw, is_cl_vec)
  t1_is_fm <- t1_can %in% full_members
  t2_is_fm <- t2_can %in% full_members

  home_vec <- if ("team1_is_home" %in% names(dt)) {
    hv <- as.numeric(dt$team1_is_home); ifelse(is.finite(hv), hv, 0.0)
  } else {
    rep(0.0, n)
  }
  tid1_fb <- if ("team1_id" %in% names(dt)) as.character(dt$team1_id) else rep("", n)
  tid2_fb <- if ("team2_id" %in% names(dt)) as.character(dt$team2_id) else rep("", n)
  tid1 <- ifelse(nzchar(t1_can), paste0(t1_can, "|", g_vec, "|", tt_vec), tid1_fb)
  tid2 <- ifelse(nzchar(t2_can), paste0(t2_can, "|", g_vec, "|", tt_vec), tid2_fb)

  d_num <- as.numeric(dt$match_date)
  y_vec <- if ("team1_wins" %in% names(dt)) as.numeric(dt$team1_wins) else rep(NA_real_, n)

  run_pass <- function(q_d_i, q_m_i, q_d_c, q_m_c, tau_c, tau_i, p_init) {
    mu <- new.env(hash = TRUE, parent = emptyenv())
    pv <- new.env(hash = TRUE, parent = emptyenv())
    dv <- new.env(hash = TRUE, parent = emptyenv())
    diff_v <- numeric(n); eta_v <- numeric(n); vsum_v <- numeric(n); p_v <- numeric(n)

    pos <- 1L
    while (pos <= n) {
      dc <- d_num[pos]
      end_pos <- pos
      if (is.finite(dc)) {
        while (end_pos < n && is.finite(d_num[end_pos + 1L]) && d_num[end_pos + 1L] == dc) {
          end_pos <- end_pos + 1L
        }
      }

      # 1. Strictly pre-match read for the entire date batch (< match_date)
      for (i in pos:end_pos) {
        k1 <- tid1[i]; k2 <- tid2[i]
        ic <- is_cl_vec[i]
        d  <- d_num[i]
        ha <- home_adv * home_vec[i]

        pr1 <- if (ic) 0.0 else if (t1_is_fm[i]) fm_prior else assoc_prior
        pr2 <- if (ic) 0.0 else if (t2_is_fm[i]) fm_prior else assoc_prior

        q_d <- if (ic) q_d_c else q_d_i
        q_m <- if (ic) q_m_c else q_m_i

        if (exists(k1, mu, inherits = FALSE)) {
          gap1 <- max(0.0, d - get(k1, dv, inherits = FALSE))
          m1_raw <- get(k1, mu, inherits = FALSE)
          m1 <- if (ic) {
            if (is.finite(tau_c) && gap1 > 45.0) pr1 + exp(-gap1 / tau_c) * (m1_raw - pr1) else m1_raw
          } else {
            if (is.finite(tau_i) && tau_i > 0.0 && gap1 > 0.0) pr1 + exp(-gap1 / tau_i) * (m1_raw - pr1) else m1_raw
          }
          P1 <- min(p_max, get(k1, pv, inherits = FALSE) + q_d * gap1) + q_m
        } else {
          m1 <- pr1; P1 <- p_init
        }

        if (exists(k2, mu, inherits = FALSE)) {
          gap2 <- max(0.0, d - get(k2, dv, inherits = FALSE))
          m2_raw <- get(k2, mu, inherits = FALSE)
          m2 <- if (ic) {
            if (is.finite(tau_c) && gap2 > 45.0) pr2 + exp(-gap2 / tau_c) * (m2_raw - pr2) else m2_raw
          } else {
            if (is.finite(tau_i) && tau_i > 0.0 && gap2 > 0.0) pr2 + exp(-gap2 / tau_i) * (m2_raw - pr2) else m2_raw
          }
          P2 <- min(p_max, get(k2, pv, inherits = FALSE) + q_d * gap2) + q_m
        } else {
          m2 <- pr2; P2 <- p_init
        }

        vt <- P1 + P2
        eta_raw <- (m1 - m2) + ha
        eta_t   <- eta_raw / sqrt(1.0 + (pi / 8.0) * vt)
        pk      <- stats::plogis(eta_t)

        diff_v[i] <- m1 - m2
        eta_v[i]  <- eta_t
        vsum_v[i] <- vt
        p_v[i]    <- pk
      }

      # 2. Commit EKF updates after the date batch finishes
      for (i in pos:end_pos) {
        yi <- y_vec[i]
        if (!is.finite(yi) || !(yi %in% c(0, 1))) next
        k1 <- tid1[i]; k2 <- tid2[i]
        ic <- is_cl_vec[i]
        d  <- d_num[i]
        ha <- home_adv * home_vec[i]

        pr1 <- if (ic) 0.0 else if (t1_is_fm[i]) fm_prior else assoc_prior
        pr2 <- if (ic) 0.0 else if (t2_is_fm[i]) fm_prior else assoc_prior
        q_d <- if (ic) q_d_c else q_d_i
        q_m <- if (ic) q_m_c else q_m_i

        if (exists(k1, mu, inherits = FALSE)) {
          gap1 <- max(0.0, d - get(k1, dv, inherits = FALSE))
          m1_raw <- get(k1, mu, inherits = FALSE)
          m1 <- if (ic) {
            if (is.finite(tau_c) && gap1 > 45.0) pr1 + exp(-gap1 / tau_c) * (m1_raw - pr1) else m1_raw
          } else {
            if (is.finite(tau_i) && tau_i > 0.0 && gap1 > 0.0) pr1 + exp(-gap1 / tau_i) * (m1_raw - pr1) else m1_raw
          }
          P1 <- min(p_max, get(k1, pv, inherits = FALSE) + q_d * gap1) + q_m
        } else {
          m1 <- pr1; P1 <- p_init
        }

        if (exists(k2, mu, inherits = FALSE)) {
          gap2 <- max(0.0, d - get(k2, dv, inherits = FALSE))
          m2_raw <- get(k2, mu, inherits = FALSE)
          m2 <- if (ic) {
            if (is.finite(tau_c) && gap2 > 45.0) pr2 + exp(-gap2 / tau_c) * (m2_raw - pr2) else m2_raw
          } else {
            if (is.finite(tau_i) && tau_i > 0.0 && gap2 > 0.0) pr2 + exp(-gap2 / tau_i) * (m2_raw - pr2) else m2_raw
          }
          P2 <- min(p_max, get(k2, pv, inherits = FALSE) + q_d * gap2) + q_m
        } else {
          m2 <- pr2; P2 <- p_init
        }

        vt <- P1 + P2
        eta_raw <- (m1 - m2) + ha
        p_lin <- stats::plogis(eta_raw)
        info <- max(0.04, p_lin * (1.0 - p_lin))
        den  <- 1.0 + vt * info
        err  <- yi - p_lin
        assign(k1, m1 + (P1 / den) * err, mu)
        assign(k2, m2 - (P2 / den) * err, mu)
        assign(k1, max(0.015, P1 * (1.0 - (P1 * info) / den)), pv)
        assign(k2, max(0.015, P2 * (1.0 - (P2 * info) / den)), pv)
        assign(k1, d, dv)
        assign(k2, d, dv)
      }

      pos <- end_pos + 1L
    }
    list(diff = diff_v, eta = eta_v, vsum = vsum_v, p = p_v)
  }

  s1 <- run_pass(q_day_intl, q_m_intl, q_day_club, q_m_club, offseason_tau_club, offseason_tau_intl, p0)
  s2 <- run_pass(q_day_intl * 2.5, q_m_intl * 2.5, q_day_club * 2.5, q_m_club * 2.2, 150.0, offseason_tau_intl, p0 * 1.1)

  dt[, `:=`(
    kal_diff       = s1$diff,
    kal_eta        = s1$eta,
    kal_vsum       = s1$vsum,
    kal_p          = s1$p,
    kal_burst_diff = s2$diff - s1$diff,
    kal_fast_eta   = s2$eta
  )]
  if (!data.table::is.data.table(data)) as.data.frame(dt) else dt[]
}


#' Mirror Cricket Pre-Match Feature Frame by Swapping Team 1 and Team 2
#'
#' Produces the exact orientation-swapped twin of a pre-match feature frame so
#' gradient-boosted trees and linear heads can train and predict with exact
#' `P(A, B) + P(B, A) == 1` symmetry:
#' \itemize{
#'   \item Swaps all paired `team1_* <-> team2_*` and `t1_* <-> t2_*` columns
#'     (plus `team1 <-> team2` when both are present).
#'   \item Negates every numeric antisymmetric column matching
#'     `(_diff($|_)|_eta$|_shrunk$|_side$|_chase$|_x_|_advantage$|^bat_advantage_|^(predicted|expected|actual)_margin$)`,
#'     specifically including `elo_diff_result`, `elo_diff_roster`,
#'     `total_advantage`, `h2h_advantage`, `overall_bat_advantage`,
#'     `overall_bowl_advantage`, and `bat_advantage_high_scoring`, as well as
#'     `team1_is_home`.
#'   \item Complements probability columns (`team1_h2h_win_pct`, `kal_p`) via
#'     `1 - x`, and optionally flips `team1_wins` when `flip_target = TRUE`.
#' }
#' Applying this function twice is an exact involution.
#'
#' @param data Data frame or `data.table` of pre-match cricket features.
#' @param flip_target Logical. When `TRUE`, flips `team1_wins` to
#'   `1 - team1_wins` (default `FALSE`).
#' @return A mirrored copy of `data` preserving input class (`data.table` or
#'   `data.frame`).
#' @export
mirror_cricket_match_features <- function(data, flip_target = FALSE) {
  is_dt <- data.table::is.data.table(data)
  out <- data.table::copy(data.table::as.data.table(data))
  nm <- names(out)
  if (nrow(out) == 0L || length(nm) == 0L) {
    return(if (is_dt) out else as.data.frame(out))
  }

  # 1. Swap team1 <-> team2 and all paired team1_* <-> team2_* / t1_* <-> t2_* columns
  if (all(c("team1", "team2") %in% nm)) {
    tmp <- out[["team1"]]
    out[["team1"]] <- out[["team2"]]
    out[["team2"]] <- tmp
  }
  for (c1 in grep("^(team1_|t1_)", nm, value = TRUE)) {
    c2 <- sub("^team1_", "team2_", sub("^t1_", "t2_", c1))
    if (c2 %in% nm) {
      tmp <- out[[c1]]
      out[[c1]] <- out[[c2]]
      out[[c2]] <- tmp
    }
  }

  # 2. Negate all numeric antisymmetric differentials, advantages, sides, and interactions
  anti_pat <- "(_diff($|_)|_eta$|_shrunk$|_side$|_chase$|_x_|_advantage$|^bat_advantage_|^(predicted|expected|actual)_margin$)"
  for (dc in grep(anti_pat, nm, value = TRUE)) {
    if (is.numeric(out[[dc]])) {
      out[[dc]] <- -out[[dc]]
    }
  }
  if ("team1_is_home" %in% nm && is.numeric(out[["team1_is_home"]])) {
    out[["team1_is_home"]] <- -out[["team1_is_home"]]
  }
  for (pr in list(c("elo1_clean", "elo2_clean"), c("elo_mov1_clean", "elo_mov2_clean"), c("n1_prior", "n2_prior"))) {
    if (all(pr %in% nm)) {
      tmp <- out[[pr[1L]]]
      out[[pr[1L]]] <- out[[pr[2L]]]
      out[[pr[2L]]] <- tmp
    }
  }
  for (jc in c("dr_t", "dw_t", "dr_t_gs", "dw_t_gs", "pp_dr_t_gs", "delta_runs", "delta_wkts", "elo_mov_att", "dr_gs_att")) {
    if (jc %in% nm && is.numeric(out[[jc]])) {
      out[[jc]] <- -out[[jc]]
    }
  }

  # 3. Complement single-side probabilities
  for (pc in c("team1_h2h_win_pct", "kal_p")) {
    if (pc %in% nm && is.numeric(out[[pc]])) {
      out[[pc]] <- 1.0 - out[[pc]]
    }
  }

  if (isTRUE(flip_target) && "team1_wins" %in% nm && is.numeric(out[["team1_wins"]])) {
    out[["team1_wins"]] <- 1.0 - out[["team1_wins"]]
  }

  if (is_dt) out[] else as.data.frame(out)
}


#' Add Antisymmetric Death/Powerplay x Venue Run-Rate Nonlinear Features (H4)
#'
#' Constructs six strictly orientation-antisymmetric T20 phase nonlinearities
#' capturing high-scoring venue amplification and death-overs batting/bowling
#' synergy:
#' \itemize{
#'   \item `pp_bat_vrr_diff`, `dth_bwl_vrr_diff`, `dth_bat_vrr_diff`:
#'     phase RAA differentials multiplied by centered `venue_run_rate_skill`.
#'   \item `dth_syn_diff`: `(t1_ph_bat_dth * t1_ph_bwl_dth) - (t2_ph_bat_dth * t2_ph_bwl_dth)`.
#'   \item `dth_bwl_sq_diff`, `pp_bat_sq_diff`: signed-quadratic convex
#'     differentials `sign(x) * x^2`.
#' }
#' Missing or non-finite inputs degrade safely to `0.0`.
#'
#' @param data Data frame or `data.table` containing optional phase RAA and
#'   `venue_run_rate_skill` columns.
#' @param vrr_mu Optional numeric centering mean for `venue_run_rate_skill`
#'   computed strictly on training data. When `NULL`, estimated from finite
#'   `venue_run_rate_skill` values in `data` (defaulting to `0.0` if fewer
#'   than 11 finite values exist).
#' @return A copy of `data` with the six phase asymmetry columns attached and
#'   `attr(out, "vrr_mu")` set to the centering mean used.
#' @export
add_cricket_phase_asymmetry_features <- function(data, vrr_mu = NULL) {
  is_dt <- data.table::is.data.table(data)
  out <- data.table::copy(data.table::as.data.table(data))
  n <- nrow(out)

  if (is.null(vrr_mu) || !is.finite(vrr_mu)) {
    vrr_raw <- if ("venue_run_rate_skill" %in% names(out)) as.numeric(out$venue_run_rate_skill) else numeric(0L)
    vrr_ok <- vrr_raw[is.finite(vrr_raw)]
    vrr_mu <- if (length(vrr_ok) > 10L) mean(vrr_ok) else 0.0
  } else {
    vrr_mu <- as.numeric(vrr_mu)[1L]
  }

  get_z0 <- function(col) {
    if (col %in% names(out)) {
      v <- as.numeric(out[[col]])
      ifelse(is.finite(v), v, 0.0)
    } else {
      rep(0.0, n)
    }
  }

  ppb <- get_z0("pp_bat_diff")
  dtb <- get_z0("dth_bat_diff")
  dtw <- get_z0("dth_bwl_diff")
  vrr <- if ("venue_run_rate_skill" %in% names(out)) {
    v <- as.numeric(out$venue_run_rate_skill)
    ifelse(is.finite(v), v - vrr_mu, 0.0)
  } else {
    rep(0.0, n)
  }
  t1_db <- get_z0("t1_ph_bat_dth")
  t2_db <- get_z0("t2_ph_bat_dth")
  t1_dw <- get_z0("t1_ph_bwl_dth")
  t2_dw <- get_z0("t2_ph_bwl_dth")

  out[, `:=`(
    pp_bat_vrr_diff  = ppb * vrr,
    dth_bwl_vrr_diff = dtw * vrr,
    dth_bat_vrr_diff = dtb * vrr,
    dth_syn_diff     = (t1_db * t1_dw) - (t2_db * t2_dw),
    dth_bwl_sq_diff  = sign(dtw) * (dtw^2),
    pp_bat_sq_diff   = sign(ppb) * (ppb^2)
  )]

  res <- if (is_dt) out[] else as.data.frame(out)
  attr(res, "vrr_mu") <- vrr_mu
  res
}


#' Canonicalize Renamed Franchise Cricket Team Names
#'
#' Maps known franchise rebrands and spelling transitions to a single canonical
#' entity name so causal Men's Club Elo ratings preserve franchise continuity
#' instead of resetting renamed clubs to 1500.
#'
#' @param x Character vector of cricket franchise team names.
#' @return Character vector with known franchise aliases mapped to canonical
#'   names (`NA` and unknown names pass through unchanged).
#' @export
canonicalize_cricket_franchise <- function(x) {
  out <- trimws(as.character(x))
  if (length(out) == 0L) return(out)
  key <- tolower(out)
  alias_map <- c(
    "royal challengers bangalore" = "Royal Challengers Bengaluru",
    "kings xi punjab"               = "Punjab Kings",
    "delhi daredevils"              = "Delhi Capitals",
    "rising pune supergiants"       = "Rising Pune Supergiant",
    "dambulla viiking"              = "Dambulla Franchise",
    "dambulla giants"               = "Dambulla Franchise",
    "dambulla aura"                 = "Dambulla Franchise",
    "dambulla sixers"               = "Dambulla Franchise",
    "kandy tuskers"                 = "Kandy Franchise",
    "kandy falcons"                 = "Kandy Franchise",
    "kandy warriors"                = "Kandy Franchise",
    "b-love kandy"                  = "Kandy Franchise",
    "b love kandy"                  = "Kandy Franchise"
  )
  hit <- !is.na(key) & (key %in% names(alias_map))
  if (any(hit)) {
    out[hit] <- unname(alias_map[key[hit]])
  }
  out
}


#' Compute Strictly-Causal Zero-Sum Men's Club T20 Elo Ratings
#'
#' Computes date-batched (`< match_date`) zero-sum Elo ratings strictly across
#' Men's Franchise Club matches (`is_club > 0.5 & is_female < 0.5`) after
#' applying [canonicalize_cricket_franchise()], eliminating cross-league drift
#' and 1500-rating resets on renamed IPL/LPL franchises. Leaves International
#' and Women's Club ratings untouched.
#'
#' @param data Data frame or `data.table` containing `match_date`, team name
#'   columns (`t1_m`/`t2_m` or `team1`/`team2`), optional `match_id`, `is_club`,
#'   `is_female`, and optional binary target `team1_wins`.
#' @param K Elo K-factor (default `20.0`).
#' @param season_regress Fraction regressed toward `1500.0` when a club's gap
#'   since its previous match exceeds `gap_days` (default `0.35`).
#' @param gap_days Inactivity threshold (days) triggering off-season regression
#'   (default `90.0`).
#' @return A list with:
#'   \itemize{
#'     \item `is_mclub`: logical vector flagging Men's Club rows in input order.
#'     \item `e1`, `e2`, `ed`, `g1`, `g2`: pre-match ratings, difference, and
#'       prior match counts aligned to input row order (`NA` for non-Men's Club).
#'     \item `state`: compact `data.table(team_key, rating, last_date, games)`
#'       snapshot after processing all labelled Men's Club matches.
#'     \item `max_date`: latest `Date` seen in labelled Men's Club matches.
#'   }
#' @export
compute_mens_club_elo_zero_sum <- function(data,
                                           K = 20.0,
                                           season_regress = 0.35,
                                           gap_days = 90.0) {
  dt <- data.table::as.data.table(data)
  n <- nrow(dt)
  empty_state <- data.table::data.table(
    team_key = character(0L),
    rating = numeric(0L),
    last_date = as.Date(character(0L)),
    games = integer(0L)
  )
  if (n == 0L || !("match_date" %in% names(dt))) {
    return(list(
      is_mclub = rep(FALSE, n),
      e1 = rep(NA_real_, n), e2 = rep(NA_real_, n), ed = rep(NA_real_, n),
      g1 = rep(NA_real_, n), g2 = rep(NA_real_, n),
      state = empty_state,
      max_date = as.Date(NA_character_)
    ))
  }

  t1_col <- if (all(c("t1_m", "t2_m") %in% names(dt))) "t1_m" else if (all(c("team1", "team2") %in% names(dt))) "team1" else NULL
  t2_col <- if (identical(t1_col, "t1_m")) "t2_m" else if (identical(t1_col, "team1")) "team2" else NULL
  if (is.null(t1_col)) {
    return(list(
      is_mclub = rep(FALSE, n),
      e1 = rep(NA_real_, n), e2 = rep(NA_real_, n), ed = rep(NA_real_, n),
      g1 = rep(NA_real_, n), g2 = rep(NA_real_, n),
      state = empty_state,
      max_date = as.Date(NA_character_)
    ))
  }

  ic <- if ("is_club" %in% names(dt)) {
    v <- as.numeric(dt$is_club); is.finite(v) & v > 0.5
  } else if ("team_type" %in% names(dt)) {
    tolower(as.character(dt$team_type)) == "club"
  } else {
    rep(FALSE, n)
  }
  isf <- if ("is_female" %in% names(dt)) {
    v <- as.numeric(dt$is_female); is.finite(v) & v > 0.5
  } else if ("gender" %in% names(dt)) {
    tolower(as.character(dt$gender)) == "female"
  } else {
    rep(FALSE, n)
  }
  is_mclub <- ic & !isf

  e1_out <- rep(NA_real_, n)
  e2_out <- rep(NA_real_, n)
  ed_out <- rep(NA_real_, n)
  g1_out <- rep(NA_real_, n)
  g2_out <- rep(NA_real_, n)

  idx_mc <- which(is_mclub)
  if (length(idx_mc) == 0L) {
    return(list(
      is_mclub = is_mclub,
      e1 = e1_out, e2 = e2_out, ed = ed_out, g1 = g1_out, g2 = g2_out,
      state = empty_state,
      max_date = as.Date(NA_character_)
    ))
  }

  dts <- as.Date(dt$match_date[idx_mc])
  mids <- if ("match_id" %in% names(dt)) as.character(dt$match_id[idx_mc]) else as.character(idx_mc)
  k1_all <- tolower(canonicalize_cricket_franchise(dt[[t1_col]][idx_mc]))
  k2_all <- tolower(canonicalize_cricket_franchise(dt[[t2_col]][idx_mc]))
  y_all <- if ("team1_wins" %in% names(dt)) as.numeric(dt$team1_wins[idx_mc]) else rep(NA_real_, length(idx_mc))

  ord <- order(dts, mids)
  r_env <- new.env(hash = TRUE, parent = emptyenv())
  d_env <- new.env(hash = TRUE, parent = emptyenv())
  g_env <- new.env(hash = TRUE, parent = emptyenv())

  get_regressed <- function(tk, dc) {
    if (is.na(tk) || !nzchar(tk) || !exists(tk, r_env, inherits = FALSE)) {
      return(list(r = 1500.0, g = 0L))
    }
    r <- get(tk, r_env, inherits = FALSE)
    ld <- get(tk, d_env, inherits = FALSE)
    g <- get(tk, g_env, inherits = FALSE)
    if (is.finite(dc) && is.finite(ld) && (dc - ld) > gap_days) {
      r <- 1500.0 + (1.0 - season_regress) * (r - 1500.0)
    }
    list(r = r, g = g)
  }

  ds_ord <- as.numeric(dts[ord])
  k1_ord <- k1_all[ord]
  k2_ord <- k2_all[ord]
  y_ord  <- y_all[ord]
  orig_ord <- idx_mc[ord]
  n_mc <- length(ord)
  max_d_num <- NA_real_

  pos <- 1L
  while (pos <= n_mc) {
    dc <- ds_ord[pos]
    end_pos <- pos
    if (is.finite(dc)) {
      while (end_pos < n_mc && is.finite(ds_ord[end_pos + 1L]) && ds_ord[end_pos + 1L] == dc) {
        end_pos <- end_pos + 1L
      }
    }

    # Pre-match snapshot for the entire date batch (< match_date strictly)
    r1_b <- numeric(end_pos - pos + 1L)
    r2_b <- numeric(end_pos - pos + 1L)
    for (m in pos:end_pos) {
      bi <- m - pos + 1L
      s1 <- get_regressed(k1_ord[m], dc)
      s2 <- get_regressed(k2_ord[m], dc)
      r1_b[bi] <- s1$r
      r2_b[bi] <- s2$r
      oi <- orig_ord[m]
      e1_out[oi] <- s1$r
      e2_out[oi] <- s2$r
      ed_out[oi] <- s1$r - s2$r
      g1_out[oi] <- as.numeric(s1$g)
      g2_out[oi] <- as.numeric(s2$g)
    }

    # Commit exact zero-sum updates after the date batch finishes
    # Start from pre-day regressed ratings so same-day doubleheaders accumulate deltas symmetrically
    delta_env <- new.env(hash = TRUE, parent = emptyenv())
    base_env  <- new.env(hash = TRUE, parent = emptyenv())
    cnt_env   <- new.env(hash = TRUE, parent = emptyenv())
    touched <- character(0L)
    for (m in pos:end_pos) {
      yi <- y_ord[m]
      tk1 <- k1_ord[m]; tk2 <- k2_ord[m]
      if (!is.finite(yi) || !(yi %in% c(0, 1)) || is.na(tk1) || is.na(tk2) || !nzchar(tk1) || !nzchar(tk2)) {
        next
      }
      bi <- m - pos + 1L
      p_exp <- 1.0 / (1.0 + 10.0^(-(r1_b[bi] - r2_b[bi]) / 400.0))
      dlt <- K * (yi - p_exp)
      if (!exists(tk1, base_env, inherits = FALSE)) {
        assign(tk1, r1_b[bi], base_env); assign(tk1, 0.0, delta_env); assign(tk1, 0L, cnt_env)
        touched <- c(touched, tk1)
      }
      if (!exists(tk2, base_env, inherits = FALSE)) {
        assign(tk2, r2_b[bi], base_env); assign(tk2, 0.0, delta_env); assign(tk2, 0L, cnt_env)
        touched <- c(touched, tk2)
      }
      assign(tk1, get(tk1, delta_env, inherits = FALSE) + dlt, delta_env)
      assign(tk2, get(tk2, delta_env, inherits = FALSE) - dlt, delta_env)
      assign(tk1, get(tk1, cnt_env, inherits = FALSE) + 1L, cnt_env)
      assign(tk2, get(tk2, cnt_env, inherits = FALSE) + 1L, cnt_env)
      if (is.finite(dc) && (!is.finite(max_d_num) || dc > max_d_num)) max_d_num <- dc
    }
    if (length(touched) > 0L) {
      for (tk in touched) {
        g_prev <- if (exists(tk, g_env, inherits = FALSE)) get(tk, g_env, inherits = FALSE) else 0L
        assign(tk, get(tk, base_env, inherits = FALSE) + get(tk, delta_env, inherits = FALSE), r_env)
        assign(tk, g_prev + get(tk, cnt_env, inherits = FALSE), g_env)
        assign(tk, dc, d_env)
      }
    }

    pos <- end_pos + 1L
  }

  keys <- ls(r_env, all.names = TRUE)
  state_dt <- if (length(keys) > 0L) {
    data.table::data.table(
      team_key  = keys,
      rating    = vapply(keys, function(k) get(k, r_env, inherits = FALSE), numeric(1L)),
      last_date = as.Date(vapply(keys, function(k) get(k, d_env, inherits = FALSE), numeric(1L)),
                          origin = "1970-01-01"),
      games     = vapply(keys, function(k) get(k, g_env, inherits = FALSE), integer(1L))
    )
  } else {
    empty_state
  }

  list(
    is_mclub = is_mclub,
    e1 = e1_out, e2 = e2_out, ed = ed_out, g1 = g1_out, g2 = g2_out,
    state = state_dt,
    max_date = if (is.finite(max_d_num)) as.Date(max_d_num, origin = "1970-01-01") else as.Date(NA_character_)
  )
}


#' Apply Zero-Sum Men's Club Elo Ratings Strictly to Men's Club Rows
#'
#' Overwrites Elo, shrunk Elo, prior-games, scaled-Elo, and `total_advantage`
#' columns **only** on Men's Franchise Club rows (`is_club > 0.5 & is_female < 0.5`),
#' preserving International and Women's Club ratings bit-for-bit. When
#' `elo_state` is supplied (serving time), ratings are looked up independently
#' per row (row-independent, exact antisymmetry under team swap) with off-season
#' regression when `(match_date - last_date) > gap_days`.
#'
#' @param data Data frame or `data.table` of cricket match features.
#' @param elo_res Optional precomputed output from [compute_mens_club_elo_zero_sum()]
#'   (used during training to avoid recomputing).
#' @param elo_state Optional `state` `data.table` from [compute_mens_club_elo_zero_sum()]
#'   (used during prediction / live serving).
#' @param K Elo K-factor (default `20.0`, used only when both `elo_res` and `elo_state`
#'   are `NULL`).
#' @param season_regress Fraction regressed toward `1500.0` after layoffs exceeding
#'   `gap_days` (default `0.35`).
#' @param gap_days Inactivity threshold in days (default `90.0`).
#' @param shrink_games Empirical-Bayes shrinkage games for `elo_diff_shrunk`
#'   (default `15.0`).
#' @return A copy of `data` preserving input class (`data.table` or `data.frame`).
#' @export
apply_mens_club_elo_zero_sum <- function(data,
                                         elo_res = NULL,
                                         elo_state = NULL,
                                         K = 20.0,
                                         season_regress = 0.35,
                                         gap_days = 90.0,
                                         shrink_games = 15.0) {
  is_dt <- data.table::is.data.table(data)
  dt <- data.table::copy(data.table::as.data.table(data))
  n <- nrow(dt)
  if (n == 0L) return(if (is_dt) dt else as.data.frame(dt))

  if (!is.null(elo_res)) {
    is_mclub <- elo_res$is_mclub
    e1 <- elo_res$e1; e2 <- elo_res$e2; ed <- elo_res$ed
    g1 <- elo_res$g1; g2 <- elo_res$g2
  } else if (!is.null(elo_state)) {
    t1_col <- if (all(c("t1_m", "t2_m") %in% names(dt))) "t1_m" else if (all(c("team1", "team2") %in% names(dt))) "team1" else NULL
    t2_col <- if (identical(t1_col, "t1_m")) "t2_m" else if (identical(t1_col, "team1")) "team2" else NULL
    if (is.null(t1_col)) {
      return(if (is_dt) dt[] else as.data.frame(dt))
    }
    ic <- if ("is_club" %in% names(dt)) {
      v <- as.numeric(dt$is_club); is.finite(v) & v > 0.5
    } else if ("team_type" %in% names(dt)) {
      tolower(as.character(dt$team_type)) == "club"
    } else {
      rep(FALSE, n)
    }
    isf <- if ("is_female" %in% names(dt)) {
      v <- as.numeric(dt$is_female); is.finite(v) & v > 0.5
    } else if ("gender" %in% names(dt)) {
      tolower(as.character(dt$gender)) == "female"
    } else {
      rep(FALSE, n)
    }
    is_mclub <- ic & !isf
    idx_mc <- which(is_mclub)
    if (length(idx_mc) == 0L) {
      return(if (is_dt) dt[] else as.data.frame(dt))
    }

    e1 <- rep(NA_real_, n); e2 <- rep(NA_real_, n)
    ed <- rep(NA_real_, n); g1 <- rep(NA_real_, n); g2 <- rep(NA_real_, n)
    k1 <- tolower(canonicalize_cricket_franchise(dt[[t1_col]][idx_mc]))
    k2 <- tolower(canonicalize_cricket_franchise(dt[[t2_col]][idx_mc]))
    st <- data.table::as.data.table(elo_state)
    i1 <- match(k1, st$team_key)
    i2 <- match(k2, st$team_key)

    r1 <- ifelse(!is.na(i1), as.numeric(st$rating[i1]), 1500.0)
    r2 <- ifelse(!is.na(i2), as.numeric(st$rating[i2]), 1500.0)
    gg1 <- ifelse(!is.na(i1), as.numeric(st$games[i1]), 0.0)
    gg2 <- ifelse(!is.na(i2), as.numeric(st$games[i2]), 0.0)

    if ("match_date" %in% names(dt)) {
      md <- as.numeric(as.Date(dt$match_date[idx_mc]))
      ld1 <- ifelse(!is.na(i1), as.numeric(as.Date(st$last_date[i1])), NA_real_)
      ld2 <- ifelse(!is.na(i2), as.numeric(as.Date(st$last_date[i2])), NA_real_)
      reg1 <- !is.na(i1) & is.finite(md) & is.finite(ld1) & (md - ld1) > gap_days
      reg2 <- !is.na(i2) & is.finite(md) & is.finite(ld2) & (md - ld2) > gap_days
      r1[reg1] <- 1500.0 + (1.0 - season_regress) * (r1[reg1] - 1500.0)
      r2[reg2] <- 1500.0 + (1.0 - season_regress) * (r2[reg2] - 1500.0)
    }

    e1[idx_mc] <- r1; e2[idx_mc] <- r2; ed[idx_mc] <- r1 - r2
    g1[idx_mc] <- gg1; g2[idx_mc] <- gg2
  } else {
    comp <- compute_mens_club_elo_zero_sum(dt, K = K, season_regress = season_regress, gap_days = gap_days)
    is_mclub <- comp$is_mclub
    e1 <- comp$e1; e2 <- comp$e2; ed <- comp$ed
    g1 <- comp$g1; g2 <- comp$g2
  }

  idx_mc <- which(is_mclub & is.finite(e1) & is.finite(e2))
  if (length(idx_mc) == 0L) {
    return(if (is_dt) dt[] else as.data.frame(dt))
  }

  e1_mc <- e1[idx_mc]; e2_mc <- e2[idx_mc]; ed_mc <- ed[idx_mc]
  g1_mc <- g1[idx_mc]; g2_mc <- g2[idx_mc]
  mg_mc <- pmin(g1_mc, g2_mc)
  nm <- names(dt)

  dt[idx_mc, `:=`(
    team1_elo_result = e1_mc,
    team2_elo_result = e2_mc,
    elo_diff_result  = ed_mc
  )]
  if ("team1_elo_roster" %in% nm) dt[idx_mc, team1_elo_roster := e1_mc]
  if ("team2_elo_roster" %in% nm) dt[idx_mc, team2_elo_roster := e2_mc]
  if ("elo_diff_roster" %in% nm)  dt[idx_mc, elo_diff_roster  := ed_mc]
  if ("t1_prior_g" %in% nm)       dt[idx_mc, t1_prior_g       := g1_mc]
  if ("t2_prior_g" %in% nm)       dt[idx_mc, t2_prior_g       := g2_mc]
  if ("min_tm_g" %in% nm)         dt[idx_mc, min_tm_g         := mg_mc]
  if ("elo_diff_shrunk" %in% nm)  dt[idx_mc, elo_diff_shrunk  := ed_mc * (mg_mc / (mg_mc + shrink_games))]
  if ("team1_elo_scaled" %in% nm) dt[idx_mc, team1_elo_scaled := (e1_mc - 1500.0) / 100.0]
  if ("team2_elo_scaled" %in% nm) dt[idx_mc, team2_elo_scaled := (e2_mc - 1500.0) / 100.0]
  if ("team1_roster_scaled" %in% nm) dt[idx_mc, team1_roster_scaled := (e1_mc - 1500.0) / 100.0]
  if ("team2_roster_scaled" %in% nm) dt[idx_mc, team2_roster_scaled := (e2_mc - 1500.0) / 100.0]
  if (all(c("total_advantage", "bat_scoring_diff", "bowl_economy_diff") %in% nm)) {
    bsd <- as.numeric(dt$bat_scoring_diff[idx_mc]); bsd[!is.finite(bsd)] <- 0.0
    bed <- as.numeric(dt$bowl_economy_diff[idx_mc]); bed[!is.finite(bed)] <- 0.0
    dt[idx_mc, total_advantage := (ed_mc / 100.0 + bsd + bed) / 3.0]
  }

  if (is_dt) dt[] else as.data.frame(dt)
}


#' Canonicalize Renamed International Cricket Country Names
#'
#' Maps known country abbreviation variants and spelling transitions in
#' Cricsheet/ESPN ODI records to a single canonical country name so causal
#' Men's International ODI Elo ratings preserve team continuity instead of
#' splitting teams like `U.A.E.` / `United Arab Emirates`.
#'
#' @param x Character vector of international cricket team names.
#' @return Character vector with known aliases mapped to canonical country names
#'   (`NA` and unknown names pass through unchanged).
#' @export
canonicalize_cricket_country <- function(x) {
  out <- trimws(as.character(x))
  if (length(out) == 0L) return(out)
  key <- tolower(out)
  alias_map <- c(
    "u.a.e." = "United Arab Emirates",
    "uae"    = "United Arab Emirates",
    "u.s.a." = "United States of America",
    "usa"    = "United States of America",
    "p.n.g." = "Papua New Guinea",
    "png"    = "Papua New Guinea"
  )
  hit <- !is.na(key) & (key %in% names(alias_map))
  if (any(hit)) {
    out[hit] <- unname(alias_map[key[hit]])
  }
  out
}

# Internal: historical date-aware ICC Full Member status (strictly causal)
.is_icc_full_member_at_date <- function(tm_lower, dt_date) {
  fm10 <- c(
    "australia", "england", "india", "new zealand", "pakistan", "south africa",
    "sri lanka", "west indies", "bangladesh", "zimbabwe"
  )
  (tm_lower %in% fm10) |
    (tm_lower %in% c("ireland", "afghanistan") & dt_date >= as.Date("2017-06-22"))
}


#' Compute Strictly-Causal Zero-Sum Men's International ODI Elo Ratings
#'
#' Computes date-batched (`< match_date`) exact zero-sum Elo ratings strictly
#' across Men's International ODI rows (`is_club <= 0.5 & is_female <= 0.5`)
#' after applying [canonicalize_cricket_country()]. Fixes the legacy
#' `main.team_elo` drift (where asymmetric K-factors + global-mean normalization
#' across 63 teams incl. ~40 inactive micro-Associates inflated top-9 Full
#' Members to `2925-3135`, stranded Zimbabwe/Ireland at `~2150`, and produced
#' `1611`-Elo blowouts such as `SA vs Namibia` and `915`-Elo `BAN vs ZIM`).
#'
#' Leaves Women's International, Men's Club, and Women's Club ratings
#' bit-for-bit untouched. Uses strictly symmetric K (`dlt1 = -dlt2`),
#' historical ICC Full Member / Associate tier priors (`1750` / `1250`),
#' continuous annual inactivity reversion toward each team's tier prior,
#' log-dampened margin-of-victory scaling, and fixed `home_adv = 40.0` (zero
#' odds input).
#'
#' @param data Data frame or `data.table` containing `match_date`, team name
#'   columns (`t1_m`/`t2_m` or `team1`/`team2`), optional `match_id`, `is_club`,
#'   `is_female`, `home_side`/`team1_is_home`, `actual_margin`, and optional
#'   binary target `team1_wins`.
#' @param K Symmetric Elo K-factor (default `24.0`).
#' @param fm_start Prior/baseline rating for ICC Full Members (default `1750.0`).
#' @param assoc_start Prior/baseline rating for Associate members (default
#'   `1250.0`).
#' @param reg_rate Annual fractional reversion toward team tier prior during
#'   inactivity (`pr + (1 - reg_rate)^gap_years * (r - pr)`, default `0.10`).
#' @param home_adv Fixed home-ground advantage in Elo points used inside the
#'   expected win-probability update (default `40.0`).
#' @param use_mov Logical. Apply log-dampened margin-of-victory scaling
#'   (`min(1.8, max(0.6, log1p(|actual_margin| / 25) * 0.85))`) when
#'   `actual_margin` is finite (default `TRUE`).
#' @return A list with:
#'   \itemize{
#'     \item `is_mintl`: logical vector flagging Men's International rows.
#'     \item `e1`, `e2`, `ed`, `g1`, `g2`: pre-match ratings, difference, and
#'       prior match counts aligned to input row order (`NA` for non-`M_intl`).
#'     \item `state`: compact `data.table(team_key, rating, last_date, games)`
#'       snapshot after processing all labelled Men's International matches.
#'     \item `max_date`: latest `Date` seen in labelled Men's International rows.
#'   }
#' @export
compute_mens_odi_elo_zero_sum <- function(data,
                                          K = 24.0,
                                          fm_start = 1750.0,
                                          assoc_start = 1250.0,
                                          reg_rate = 0.10,
                                          home_adv = 40.0,
                                          use_mov = TRUE) {
  dt <- data.table::as.data.table(data)
  n <- nrow(dt)
  empty_state <- data.table::data.table(
    team_key = character(0L),
    rating = numeric(0L),
    last_date = as.Date(character(0L)),
    games = integer(0L)
  )
  if (n == 0L || !("match_date" %in% names(dt))) {
    return(list(
      is_mintl = rep(FALSE, n),
      e1 = rep(NA_real_, n), e2 = rep(NA_real_, n), ed = rep(NA_real_, n),
      g1 = rep(NA_real_, n), g2 = rep(NA_real_, n),
      state = empty_state,
      max_date = as.Date(NA_character_)
    ))
  }

  t1_col <- if (all(c("t1_m", "t2_m") %in% names(dt))) "t1_m" else if (all(c("team1", "team2") %in% names(dt))) "team1" else NULL
  t2_col <- if (identical(t1_col, "t1_m")) "t2_m" else if (identical(t1_col, "team1")) "team2" else NULL
  if (is.null(t1_col)) {
    return(list(
      is_mintl = rep(FALSE, n),
      e1 = rep(NA_real_, n), e2 = rep(NA_real_, n), ed = rep(NA_real_, n),
      g1 = rep(NA_real_, n), g2 = rep(NA_real_, n),
      state = empty_state,
      max_date = as.Date(NA_character_)
    ))
  }

  ic <- if ("is_club" %in% names(dt)) {
    v <- as.numeric(dt$is_club); is.finite(v) & v > 0.5
  } else if ("team_type" %in% names(dt)) {
    tolower(as.character(dt$team_type)) == "club"
  } else {
    rep(FALSE, n)
  }
  isf <- if ("is_female" %in% names(dt)) {
    v <- as.numeric(dt$is_female); is.finite(v) & v > 0.5
  } else if ("gender" %in% names(dt)) {
    tolower(as.character(dt$gender)) == "female"
  } else {
    rep(FALSE, n)
  }
  is_mintl <- (!ic) & (!isf)

  e1_out <- rep(NA_real_, n)
  e2_out <- rep(NA_real_, n)
  ed_out <- rep(NA_real_, n)
  g1_out <- rep(NA_real_, n)
  g2_out <- rep(NA_real_, n)

  idx_mi <- which(is_mintl)
  if (length(idx_mi) == 0L) {
    return(list(
      is_mintl = is_mintl,
      e1 = e1_out, e2 = e2_out, ed = ed_out, g1 = g1_out, g2 = g2_out,
      state = empty_state,
      max_date = as.Date(NA_character_)
    ))
  }

  dts <- as.Date(dt$match_date[idx_mi])
  mids <- if ("match_id" %in% names(dt)) as.character(dt$match_id[idx_mi]) else as.character(idx_mi)
  k1_all <- tolower(canonicalize_cricket_country(dt[[t1_col]][idx_mi]))
  k2_all <- tolower(canonicalize_cricket_country(dt[[t2_col]][idx_mi]))
  y_all <- if ("team1_wins" %in% names(dt)) as.numeric(dt$team1_wins[idx_mi]) else rep(NA_real_, length(idx_mi))
  hs_all <- if ("home_side" %in% names(dt)) {
    v <- as.numeric(dt$home_side[idx_mi]); ifelse(is.finite(v), v, 0.0)
  } else if ("team1_is_home" %in% names(dt)) {
    v <- as.numeric(dt$team1_is_home[idx_mi]); ifelse(is.finite(v), v, 0.0)
  } else {
    rep(0.0, length(idx_mi))
  }
  mg_all <- if ("actual_margin" %in% names(dt)) as.numeric(dt$actual_margin[idx_mi]) else rep(NA_real_, length(idx_mi))

  ord <- order(dts, mids)
  r_env <- new.env(hash = TRUE, parent = emptyenv())
  d_env <- new.env(hash = TRUE, parent = emptyenv())
  g_env <- new.env(hash = TRUE, parent = emptyenv())

  get_regressed <- function(tk, dc) {
    d_obj <- if (is.finite(dc)) as.Date(dc, origin = "1970-01-01") else as.Date("2010-01-01")
    pr <- if (!is.na(tk) && nzchar(tk) && .is_icc_full_member_at_date(tk, d_obj)) fm_start else assoc_start
    if (is.na(tk) || !nzchar(tk) || !exists(tk, r_env, inherits = FALSE)) {
      return(list(r = pr, g = 0L))
    }
    r <- get(tk, r_env, inherits = FALSE)
    ld <- get(tk, d_env, inherits = FALSE)
    g <- get(tk, g_env, inherits = FALSE)
    if (reg_rate > 0 && is.finite(dc) && is.finite(ld)) {
      gap_y <- max(0.0, (dc - ld) / 365.25)
      r <- pr + (1.0 - reg_rate)^gap_y * (r - pr)
    }
    list(r = r, g = g)
  }

  ds_ord <- as.numeric(dts[ord])
  k1_ord <- k1_all[ord]
  k2_ord <- k2_all[ord]
  y_ord  <- y_all[ord]
  hs_ord <- hs_all[ord]
  mg_ord <- mg_all[ord]
  orig_ord <- idx_mi[ord]
  n_mi <- length(ord)
  max_d_num <- NA_real_

  pos <- 1L
  while (pos <= n_mi) {
    dc <- ds_ord[pos]
    end_pos <- pos
    if (is.finite(dc)) {
      while (end_pos < n_mi && is.finite(ds_ord[end_pos + 1L]) && ds_ord[end_pos + 1L] == dc) {
        end_pos <- end_pos + 1L
      }
    }

    # Pre-match snapshot for the entire date batch (< match_date strictly)
    m_len <- end_pos - pos + 1L
    r1_b <- numeric(m_len)
    r2_b <- numeric(m_len)
    for (m in pos:end_pos) {
      bi <- m - pos + 1L
      s1 <- get_regressed(k1_ord[m], dc)
      s2 <- get_regressed(k2_ord[m], dc)
      r1_b[bi] <- s1$r
      r2_b[bi] <- s2$r
      oi <- orig_ord[m]
      e1_out[oi] <- s1$r
      e2_out[oi] <- s2$r
      ed_out[oi] <- s1$r - s2$r
      g1_out[oi] <- as.numeric(s1$g)
      g2_out[oi] <- as.numeric(s2$g)
    }

    # Commit exact zero-sum updates after the date batch finishes
    delta_env <- new.env(hash = TRUE, parent = emptyenv())
    base_env  <- new.env(hash = TRUE, parent = emptyenv())
    cnt_env   <- new.env(hash = TRUE, parent = emptyenv())
    touched <- character(0L)
    for (m in pos:end_pos) {
      yi <- y_ord[m]
      tk1 <- k1_ord[m]; tk2 <- k2_ord[m]
      if (!is.finite(yi) || !(yi %in% c(0, 1)) || is.na(tk1) || is.na(tk2) || !nzchar(tk1) || !nzchar(tk2)) {
        next
      }
      bi <- m - pos + 1L
      p_exp <- 1.0 / (1.0 + 10.0^(-(r1_b[bi] - r2_b[bi] + home_adv * hs_ord[m]) / 400.0))
      mov_m <- if (isTRUE(use_mov) && is.finite(mg_ord[m])) {
        min(1.8, max(0.6, log1p(abs(mg_ord[m]) / 25.0) * 0.85))
      } else {
        1.0
      }
      dlt <- K * mov_m * (yi - p_exp)
      if (!exists(tk1, base_env, inherits = FALSE)) {
        assign(tk1, r1_b[bi], base_env); assign(tk1, 0.0, delta_env); assign(tk1, 0L, cnt_env)
        touched <- c(touched, tk1)
      }
      if (!exists(tk2, base_env, inherits = FALSE)) {
        assign(tk2, r2_b[bi], base_env); assign(tk2, 0.0, delta_env); assign(tk2, 0L, cnt_env)
        touched <- c(touched, tk2)
      }
      assign(tk1, get(tk1, delta_env, inherits = FALSE) + dlt, delta_env)
      assign(tk2, get(tk2, delta_env, inherits = FALSE) - dlt, delta_env)
      assign(tk1, get(tk1, cnt_env, inherits = FALSE) + 1L, cnt_env)
      assign(tk2, get(tk2, cnt_env, inherits = FALSE) + 1L, cnt_env)
      if (is.finite(dc) && (!is.finite(max_d_num) || dc > max_d_num)) max_d_num <- dc
    }
    if (length(touched) > 0L) {
      for (tk in touched) {
        g_prev <- if (exists(tk, g_env, inherits = FALSE)) get(tk, g_env, inherits = FALSE) else 0L
        assign(tk, get(tk, base_env, inherits = FALSE) + get(tk, delta_env, inherits = FALSE), r_env)
        assign(tk, g_prev + get(tk, cnt_env, inherits = FALSE), g_env)
        assign(tk, dc, d_env)
      }
    }

    pos <- end_pos + 1L
  }

  keys <- ls(r_env, all.names = TRUE)
  state_dt <- if (length(keys) > 0L) {
    data.table::data.table(
      team_key  = keys,
      rating    = vapply(keys, function(k) get(k, r_env, inherits = FALSE), numeric(1L)),
      last_date = as.Date(vapply(keys, function(k) get(k, d_env, inherits = FALSE), numeric(1L)),
                          origin = "1970-01-01"),
      games     = vapply(keys, function(k) get(k, g_env, inherits = FALSE), integer(1L))
    )
  } else {
    empty_state
  }

  list(
    is_mintl = is_mintl,
    e1 = e1_out, e2 = e2_out, ed = ed_out, g1 = g1_out, g2 = g2_out,
    state = state_dt,
    max_date = if (is.finite(max_d_num)) as.Date(max_d_num, origin = "1970-01-01") else as.Date(NA_character_)
  )
}


#' Apply Zero-Sum Men's International ODI Elo Ratings Strictly to `M_intl` Rows
#'
#' Overwrites Elo, shrunk Elo, prior-games, scaled-Elo, and `total_advantage`
#' columns **only** on Men's International rows (`is_club <= 0.5 & is_female <= 0.5`),
#' preserving Women's International and Club ratings bit-for-bit. When
#' `elo_state` is supplied (serving time), ratings are looked up independently
#' per row (row-independent, exact antisymmetry under team swap) with
#' continuous annual inactivity reversion toward each team's tier prior.
#'
#' @param data Data frame or `data.table` of ODI match features.
#' @param elo_res Optional precomputed output from [compute_mens_odi_elo_zero_sum()].
#' @param elo_state Optional `state` `data.table` from [compute_mens_odi_elo_zero_sum()].
#' @param K Symmetric Elo K-factor (default `24.0`, used only when both
#'   `elo_res` and `elo_state` are `NULL`).
#' @param fm_start Prior/baseline rating for ICC Full Members (default `1750.0`).
#' @param assoc_start Prior/baseline rating for Associate members (default
#'   `1250.0`).
#' @param reg_rate Annual fractional reversion toward tier prior (default `0.10`).
#' @param home_adv Fixed home-ground advantage in Elo points (default `40.0`).
#' @param use_mov Logical. Apply log-dampened margin-of-victory scaling (default
#'   `TRUE`).
#' @param shrink_games Empirical-Bayes shrinkage games for `elo_diff_shrunk`
#'   (default `15.0`).
#' @return A copy of `data` preserving input class (`data.table` or `data.frame`).
#' @export
apply_mens_odi_elo_zero_sum <- function(data,
                                        elo_res = NULL,
                                        elo_state = NULL,
                                        K = 24.0,
                                        fm_start = 1750.0,
                                        assoc_start = 1250.0,
                                        reg_rate = 0.10,
                                        home_adv = 40.0,
                                        use_mov = TRUE,
                                        shrink_games = 15.0) {
  is_dt <- data.table::is.data.table(data)
  dt <- data.table::copy(data.table::as.data.table(data))
  n <- nrow(dt)
  if (n == 0L) return(if (is_dt) dt else as.data.frame(dt))

  if (!is.null(elo_res)) {
    is_mintl <- elo_res$is_mintl
    e1 <- elo_res$e1; e2 <- elo_res$e2; ed <- elo_res$ed
    g1 <- elo_res$g1; g2 <- elo_res$g2
  } else if (!is.null(elo_state)) {
    t1_col <- if (all(c("t1_m", "t2_m") %in% names(dt))) "t1_m" else if (all(c("team1", "team2") %in% names(dt))) "team1" else NULL
    t2_col <- if (identical(t1_col, "t1_m")) "t2_m" else if (identical(t1_col, "team1")) "team2" else NULL
    if (is.null(t1_col)) {
      return(if (is_dt) dt[] else as.data.frame(dt))
    }
    ic <- if ("is_club" %in% names(dt)) {
      v <- as.numeric(dt$is_club); is.finite(v) & v > 0.5
    } else if ("team_type" %in% names(dt)) {
      tolower(as.character(dt$team_type)) == "club"
    } else {
      rep(FALSE, n)
    }
    isf <- if ("is_female" %in% names(dt)) {
      v <- as.numeric(dt$is_female); is.finite(v) & v > 0.5
    } else if ("gender" %in% names(dt)) {
      tolower(as.character(dt$gender)) == "female"
    } else {
      rep(FALSE, n)
    }
    is_mintl <- (!ic) & (!isf)
    idx_mi <- which(is_mintl)
    if (length(idx_mi) == 0L) {
      return(if (is_dt) dt[] else as.data.frame(dt))
    }

    e1 <- rep(NA_real_, n); e2 <- rep(NA_real_, n)
    ed <- rep(NA_real_, n); g1 <- rep(NA_real_, n); g2 <- rep(NA_real_, n)
    k1 <- tolower(canonicalize_cricket_country(dt[[t1_col]][idx_mi]))
    k2 <- tolower(canonicalize_cricket_country(dt[[t2_col]][idx_mi]))
    st <- data.table::as.data.table(elo_state)
    i1 <- match(k1, st$team_key)
    i2 <- match(k2, st$team_key)

    md_obj <- if ("match_date" %in% names(dt)) as.Date(dt$match_date[idx_mi]) else rep(as.Date("2025-01-01"), length(idx_mi))
    md_obj[is.na(md_obj)] <- as.Date("2025-01-01")
    pr1 <- ifelse(!is.na(k1) & nzchar(k1) & .is_icc_full_member_at_date(k1, md_obj), fm_start, assoc_start)
    pr2 <- ifelse(!is.na(k2) & nzchar(k2) & .is_icc_full_member_at_date(k2, md_obj), fm_start, assoc_start)

    r1 <- ifelse(!is.na(i1), as.numeric(st$rating[i1]), pr1)
    r2 <- ifelse(!is.na(i2), as.numeric(st$rating[i2]), pr2)
    gg1 <- ifelse(!is.na(i1), as.numeric(st$games[i1]), 0.0)
    gg2 <- ifelse(!is.na(i2), as.numeric(st$games[i2]), 0.0)

    if (reg_rate > 0 && "match_date" %in% names(dt)) {
      md <- as.numeric(as.Date(dt$match_date[idx_mi]))
      ld1 <- ifelse(!is.na(i1), as.numeric(as.Date(st$last_date[i1])), NA_real_)
      ld2 <- ifelse(!is.na(i2), as.numeric(as.Date(st$last_date[i2])), NA_real_)
      ok1 <- !is.na(i1) & is.finite(md) & is.finite(ld1)
      ok2 <- !is.na(i2) & is.finite(md) & is.finite(ld2)
      r1[ok1] <- pr1[ok1] + (1.0 - reg_rate)^(pmax(0.0, (md[ok1] - ld1[ok1]) / 365.25)) * (r1[ok1] - pr1[ok1])
      r2[ok2] <- pr2[ok2] + (1.0 - reg_rate)^(pmax(0.0, (md[ok2] - ld2[ok2]) / 365.25)) * (r2[ok2] - pr2[ok2])
    }

    e1[idx_mi] <- r1; e2[idx_mi] <- r2; ed[idx_mi] <- r1 - r2
    g1[idx_mi] <- gg1; g2[idx_mi] <- gg2
  } else {
    comp <- compute_mens_odi_elo_zero_sum(
      dt, K = K, fm_start = fm_start, assoc_start = assoc_start,
      reg_rate = reg_rate, home_adv = home_adv, use_mov = use_mov
    )
    is_mintl <- comp$is_mintl
    e1 <- comp$e1; e2 <- comp$e2; ed <- comp$ed
    g1 <- comp$g1; g2 <- comp$g2
  }

  idx_mi <- which(is_mintl & is.finite(e1) & is.finite(e2))
  if (length(idx_mi) == 0L) {
    return(if (is_dt) dt[] else as.data.frame(dt))
  }

  e1_mi <- e1[idx_mi]; e2_mi <- e2[idx_mi]; ed_mi <- ed[idx_mi]
  g1_mi <- g1[idx_mi]; g2_mi <- g2[idx_mi]
  mg_mi <- pmin(g1_mi, g2_mi)
  nm <- names(dt)

  dt[idx_mi, `:=`(
    team1_elo_result = e1_mi,
    team2_elo_result = e2_mi,
    elo_diff_result  = ed_mi
  )]
  if ("team1_elo_roster" %in% nm) dt[idx_mi, team1_elo_roster := e1_mi]
  if ("team2_elo_roster" %in% nm) dt[idx_mi, team2_elo_roster := e2_mi]
  if ("elo_diff_roster" %in% nm)  dt[idx_mi, elo_diff_roster  := ed_mi]
  if ("t1_prior_g" %in% nm)       dt[idx_mi, t1_prior_g       := g1_mi]
  if ("t2_prior_g" %in% nm)       dt[idx_mi, t2_prior_g       := g2_mi]
  if ("min_tm_g" %in% nm)         dt[idx_mi, min_tm_g         := mg_mi]
  if ("elo_diff_shrunk" %in% nm)  dt[idx_mi, elo_diff_shrunk  := ed_mi * (mg_mi / (mg_mi + shrink_games))]
  if ("team1_elo_scaled" %in% nm) dt[idx_mi, team1_elo_scaled := (e1_mi - 1500.0) / 100.0]
  if ("team2_elo_scaled" %in% nm) dt[idx_mi, team2_elo_scaled := (e2_mi - 1500.0) / 100.0]
  if ("team1_roster_scaled" %in% nm) dt[idx_mi, team1_roster_scaled := (e1_mi - 1500.0) / 100.0]
  if ("team2_roster_scaled" %in% nm) dt[idx_mi, team2_roster_scaled := (e2_mi - 1500.0) / 100.0]
  if (all(c("total_advantage", "bat_scoring_diff", "bowl_economy_diff") %in% nm)) {
    bsd <- as.numeric(dt$bat_scoring_diff[idx_mi]); bsd[!is.finite(bsd)] <- 0.0
    bed <- as.numeric(dt$bowl_economy_diff[idx_mi]); bed[!is.finite(bed)] <- 0.0
    dt[idx_mi, total_advantage := (ed_mi / 100.0 + bsd + bed) / 3.0]
  }

  if (is_dt) dt[] else as.data.frame(dt)
}

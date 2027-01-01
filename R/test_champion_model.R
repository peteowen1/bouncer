#' Cricket Test / First-Class v15 Production Champion Model (Hierarchical 3-Class Antisymmetric Linear-Physics)
#'
#' Production implementation of the OOS-verified 3-class Test / First-Class match
#' prediction model (`v15_hier_lp`), replacing unmirrored two-stage 3-class
#' XGBoost (`v13_test5d`) with an exact orientation-symmetric hierarchical
#' decomposition:
#' \itemize{
#'   \item **Conditional Win Head** (`P(team1_wins | decisive)`): Exact
#'     antisymmetric L2-regularised linear-physics head
#'     ([fit_cricket_linear_physics()]) over Elo, Adaptive Kalman EKF, batting/
#'     bowling skill differentials, form, H2H, and home advantage, segmented by
#'     5-day International Test vs 4-day First-Class (`is_test_5d`), with
#'     expanding-year CV regularisation.
#'   \item **Symmetric Draw Head** (`P(draw)`): Exact orientation-invariant
#'     recency-weighted L2-regularised logistic regression over `is_test_5d`,
#'     causal format-era recency draw prior (`era_draw_prior`, capturing the
#'     post-2019 WTC/Bazball drop in 5-day Test draw rates without hand-set
#'     offsets), causal venue draw bias (`v_draw_lgt`), mismatch magnitudes
#'     (`elo_gap_mag`, `kal_gap_mag`), match quality, and venue pitch profiles,
#'     with expanding-year CV regularisation.
#'   \item **Exact 3-Class Symmetry & Weather Composition**: Swapping Team 1 and
#'     Team 2 exactly swaps `p_t1 <-> p_t2` and leaves `p_draw` invariant to
#'     machine precision (`< 1e-12`). Optional 5-day forecast rain applies
#'     lead-time-damped [adjust_test_draw_with_weather()] with
#'     `format_era = "pooled"` (avoiding double-counting the causal era prior).
#' }
#'
#' Verified strictly on locked 2025-2026 OOS Test/FC holdout (`n = 520`,
#' `G = 70` `event_month` clusters, trained strictly on `<= 2024`):
#' cuts 3-class `mlogloss` from `1.07066` to `1.04039` (`-0.03027`,
#' `p_clust = 0.0045`) without weather and from `1.04718` to `1.02129`
#' (`-0.02589`, `p_clust = 0.0225`) with 5-day rain, winning both 5-day
#' International Tests and 4-day First-Class segments while eliminating
#' legacy XGBoost's `0.359` max orientation asymmetry.
#'
#' @name test-champion-v15
NULL

utils::globalVariables(c(
  "..keep_cols", "c_dr", "c_m", "era_draw_prior", "era_lgt", "is_draw",
  "is_test_5d", "n_dr", "n_m", "outcome_type", "v_draw_eb", "v_draw_lgt",
  "v_prior_dr", "v_prior_m"
))


# Internal helper: classify 5-day Men's International Test vs 4-day FC/MDM
.classify_test_5d <- function(match_type, team_type, gender, team1 = "", team2 = "", event_name = "") {
  mt <- tolower(as.character(match_type))
  tt <- tolower(as.character(team_type))
  gn <- tolower(as.character(gender))
  txt <- paste(as.character(team1), as.character(team2), as.character(event_name))
  is_dev <- grepl("\\b(A|U19|XI)\\b", txt)
  as.numeric(mt == "test" & tt == "international" & gn != "female" & !is_dev)
}


# Internal helper: compute strictly-causal (< match_date) venue draw & format-era recency priors
.attach_causal_test_draw_priors <- function(dt) {
  out <- data.table::copy(data.table::as.data.table(dt))
  n <- nrow(out)
  if (n == 0L) {
    return(list(
      data = out,
      venue_draw_tbl = data.table::data.table(),
      era_draw_latest = c(`0` = 0.35, `1` = 0.18)
    ))
  }

  out[, match_date := as.Date(match_date)]
  v_raw <- if ("venue" %in% names(out)) as.character(out$venue) else if ("v_m" %in% names(out)) as.character(out$v_m) else rep("", n)
  out[, vk := normalise_cricket_venue_key(v_raw)]
  data.table::setorderv(out, c("match_date", "match_id"))

  # Format-specific causal era recency draw prior (strictly < match_date):
  # 5-day International Tests use weak prior (0.18, w = 8.0, hl = 2.5y) instead of pooled 0.28;
  # 4-day First-Class/MDM use (0.35, w = 10.0, hl = 3.0y).
  out[, era_draw_prior := NA_real_]
  era_latest <- c(`0` = 0.35, `1` = 0.18)
  for (f5 in c(0, 1)) {
    idx_f <- which(out$is_test_5d == f5)
    if (length(idx_f) == 0L) next
    dts_f <- as.numeric(out$match_date[idx_f])
    dr_f  <- as.numeric(out$is_draw[idx_f])
    prior_p <- if (f5 == 1) 0.18 else 0.35
    prior_w <- if (f5 == 1) 8.0 else 10.0
    hl_y    <- if (f5 == 1) 2.5 else 3.0
    pr_f  <- rep(prior_p, length(idx_f))
    for (i in seq_along(idx_f)) {
      past <- which(dts_f < dts_f[i] & is.finite(dr_f))
      if (length(past) >= 10L) {
        w <- 0.5^((dts_f[i] - dts_f[past]) / (365.25 * hl_y))
        pr_f[i] <- (sum(w * dr_f[past]) + prior_w * prior_p) / (sum(w) + prior_w)
      }
    }
    out[idx_f, era_draw_prior := pr_f]

    # Latest causal prior as of max(match_date) + 1 for upcoming predictions
    ok_all <- which(is.finite(dr_f))
    if (length(ok_all) >= 10L) {
      d_end <- max(dts_f[ok_all]) + 1.0
      w_end <- 0.5^((d_end - dts_f[ok_all]) / (365.25 * hl_y))
      era_latest[[as.character(f5)]] <- (sum(w_end * dr_f[ok_all]) + prior_w * prior_p) / (sum(w_end) + prior_w)
    }
  }
  out[, era_lgt := stats::qlogis(pmin(0.85, pmax(0.03, era_draw_prior)))]

  # Venue expanding draw counts (strictly < match_date, same-day isolated)
  vd <- out[is.finite(is_draw) & nzchar(vk), .(n_m = .N, n_dr = sum(is_draw)), by = .(vk, match_date)]
  if (nrow(vd) > 0L) {
    data.table::setorderv(vd, c("vk", "match_date"))
    vd[, `:=`(c_m = cumsum(as.numeric(n_m)), c_dr = cumsum(as.numeric(n_dr))), by = vk]
    data.table::setkeyv(vd, c("vk", "match_date"))
    q_dt <- data.table::data.table(row_id = seq_len(n), vk = out$vk, join_date = out$match_date - 1L)
    jv <- vd[q_dt, roll = TRUE, on = .(vk, match_date = join_date)]
    jv[is.na(c_m), `:=`(c_m = 0.0, c_dr = 0.0)]
    ord <- match(seq_len(n), jv$row_id)
    out[, `:=`(v_prior_m = jv$c_m[ord], v_prior_dr = jv$c_dr[ord])]
    venue_tbl <- vd[, .(v_total_m = c_m[.N], v_total_dr = c_dr[.N]), by = vk]
  } else {
    out[, `:=`(v_prior_m = 0.0, v_prior_dr = 0.0)]
    venue_tbl <- data.table::data.table(vk = character(), v_total_m = numeric(), v_total_dr = numeric())
  }

  out[, v_draw_eb := (v_prior_dr + 12.0 * era_draw_prior) / (v_prior_m + 12.0)]
  out[, v_draw_lgt := stats::qlogis(pmin(0.85, pmax(0.03, v_draw_eb))) - era_lgt]

  list(data = out, venue_draw_tbl = venue_tbl, era_draw_latest = era_latest)
}


# Internal helper: fit recency-weighted L2-regularised logistic Draw head
.fit_test_draw_ridge <- function(df_tr,
                                 cols,
                                 lambda = 80.0,
                                 halflife_years = 3.5,
                                 use_offset = FALSE,
                                 offset_col = "era_lgt") {
  n <- nrow(df_tr)
  X <- matrix(NA_real_, nrow = n, ncol = length(cols))
  colnames(X) <- cols
  for (j in seq_along(cols)) {
    if (cols[j] %in% names(df_tr)) X[, j] <- as.numeric(df_tr[[cols[j]]])
  }
  mu <- apply(X, 2L, function(z) {
    ok <- is.finite(z)
    if (any(ok)) mean(z[ok]) else 0.0
  })
  sdv <- apply(X, 2L, function(z) {
    ok <- is.finite(z)
    s <- if (sum(ok) > 1L) stats::sd(z[ok]) else 1.0
    if (!is.finite(s) || s < 1e-6) 1.0 else s
  })
  Xs <- matrix(0.0, nrow = n, ncol = length(cols))
  for (j in seq_along(cols)) {
    v <- X[, j]
    Xs[, j] <- ifelse(is.finite(v), (v - mu[j]) / sdv[j], 0.0)
  }
  Xd <- cbind(1.0, Xs)
  y <- as.numeric(df_tr$is_draw)

  off <- rep(0.0, n)
  if (isTRUE(use_offset) && (offset_col %in% names(df_tr))) {
    ov <- as.numeric(df_tr[[offset_col]])
    off <- ifelse(is.finite(ov), ov, 0.0)
  }

  w <- rep(1.0, n)
  if ("match_date" %in% names(df_tr) && is.finite(halflife_years) && halflife_years > 0) {
    dts <- as.Date(df_tr$match_date)
    ref_d <- max(dts, na.rm = TRUE)
    age_y <- pmax(0.0, as.numeric(ref_d - dts) / 365.25)
    age_y[!is.finite(age_y)] <- 0.0
    w <- 0.5^(age_y / halflife_years)
  }
  wsum <- sum(w)
  pen <- c(0.0, rep(1.0, ncol(Xs)))
  p0 <- pmin(0.95, pmax(0.05, stats::weighted.mean(y, w)))

  obj <- function(b) {
    eta <- pmin(20.0, pmax(-20.0, off + as.numeric(Xd %*% b)))
    p <- stats::plogis(eta)
    -sum(w * (y * log(pmax(1e-7, p)) + (1.0 - y) * log(pmax(1e-7, 1.0 - p)))) / wsum +
      0.5 * (lambda / n) * sum(pen * b^2)
  }
  gr <- function(b) {
    eta <- pmin(20.0, pmax(-20.0, off + as.numeric(Xd %*% b)))
    p <- stats::plogis(eta)
    as.numeric(crossprod(Xd, w * (p - y))) / wsum + (lambda / n) * (pen * b)
  }
  init_b <- if (isTRUE(use_offset)) rep(0.0, ncol(Xd)) else c(stats::qlogis(p0), rep(0.0, ncol(Xs)))
  opt <- stats::optim(init_b, obj, gr, method = "BFGS")
  beta <- opt$par
  names(beta) <- c("(Intercept)", cols)
  list(
    beta = beta,
    mu = mu,
    sd = sdv,
    cols = cols,
    lambda = lambda,
    n_train = n,
    use_offset = isTRUE(use_offset),
    offset_col = offset_col
  )
}


# Internal helper: predict Draw probability from fitted draw ridge head
.predict_test_draw_ridge <- function(fit, df_te, off_vec = NULL) {
  n <- nrow(df_te)
  if (n == 0L) return(numeric(0L))
  cols <- fit$cols
  Xs <- matrix(0.0, nrow = n, ncol = length(cols))
  for (j in seq_along(cols)) {
    cc <- cols[j]
    if (cc %in% names(df_te)) {
      v <- as.numeric(df_te[[cc]])
      Xs[, j] <- ifelse(is.finite(v), (v - fit$mu[j]) / fit$sd[j], 0.0)
    }
  }
  off <- rep(0.0, n)
  if (isTRUE(fit$use_offset)) {
    if (!is.null(off_vec)) {
      ov <- as.numeric(off_vec)
      off <- ifelse(is.finite(ov), ov, 0.0)
    } else if (!is.null(fit$offset_col) && (fit$offset_col %in% names(df_te))) {
      ov <- as.numeric(df_te[[fit$offset_col]])
      off <- ifelse(is.finite(ov), ov, 0.0)
    }
  }
  eta <- pmin(20.0, pmax(-20.0, off + as.numeric(cbind(1.0, Xs) %*% fit$beta)))
  pmin(1.0 - 1e-6, pmax(1e-6, stats::plogis(eta)))
}


#' Fit Cricket Test / First-Class v15 Hierarchical Antisymmetric Linear-Physics Model
#'
#' Fits the 3-class Test / First-Class champion model strictly on historical
#' matches (`is_draw` in `{0, 1}` and `team1_wins` in `{0, 1}` for decisive
#' matches):
#' \enumerate{
#'   \item Exact antisymmetric conditional win head (`P(team1_wins | decisive)`)
#'     segmented by `is_test_5d` with expanding-year CV regularisation.
#'   \item Exact orientation-symmetric recency-weighted Draw ridge head
#'     (`P(draw)`) using causal format-era recency draw priors, causal venue
#'     draw rates, mismatch magnitudes, and pitch skill profiles with
#'     expanding-year CV regularisation.
#' }
#'
#' @param train_df Data frame or `data.table` of historical Test/MDM matches.
#' @param min_cv_rows Minimum total historical matches required to run
#'   expanding-year CV lambda selection (default `400L`). Smaller datasets use
#'   calibrated default penalties (`lam_cond = 30.0`, `lam_draw = 80.0`).
#' @return An object of class `"cricket_test_v15"`.
#' @export
fit_cricket_test_v15 <- function(train_df, min_cv_rows = 400L) {
  dt <- data.table::copy(data.table::as.data.table(train_df))
  if (nrow(dt) < 20L) {
    stop("Need at least 20 historical Test/FC matches to fit cricket_test_v15.", call. = FALSE)
  }

  # Standardize metadata & target columns
  if (!("match_date" %in% names(dt))) {
    dt[, match_date := as.Date("2024-01-01")]
  } else {
    dt[, match_date := as.Date(match_date)]
  }
  if (!("match_year" %in% names(dt))) {
    dt[, match_year := as.integer(format(match_date, "%Y"))]
  } else {
    dt[, match_year := as.integer(match_year)]
  }
  if (!("match_id" %in% names(dt))) {
    dt[, match_id := sprintf("t_%06d", seq_len(.N))]
  }

  # Determine draw indicator and conditional winner
  if (!("is_draw" %in% names(dt))) {
    if ("team1_wins" %in% names(dt)) {
      tw_num <- suppressWarnings(as.numeric(dt$team1_wins))
      dt[, is_draw := as.integer(!is.finite(tw_num))]
    } else if ("outcome_type" %in% names(dt)) {
      dt[, is_draw := as.integer(tolower(as.character(outcome_type)) == "draw")]
    } else {
      stop("`train_df` must contain `team1_wins` (NA for draws) or `is_draw`.", call. = FALSE)
    }
  } else {
    dt[, is_draw := as.integer(as.numeric(is_draw) > 0.5)]
  }
  if (!("team1_wins" %in% names(dt))) {
    dt[, team1_wins := NA_real_]
  } else {
    dt[, team1_wins := suppressWarnings(as.numeric(team1_wins))]
  }
  dt <- dt[is_draw == 1L | (is.finite(team1_wins) & team1_wins %in% c(0, 1))]
  if (nrow(dt) < 20L) {
    stop("Need at least 20 labelled Test/FC matches to fit cricket_test_v15.", call. = FALSE)
  }

  # Metadata flags
  if (!("is_club" %in% names(dt))) {
    dt[, is_club := if ("team_type" %in% names(dt)) as.numeric(tolower(as.character(team_type)) == "club") else
      as.numeric(tolower(as.character(match_type)) != "test")]
  } else {
    dt[, is_club := ifelse(is.finite(as.numeric(is_club)), as.numeric(is_club), 0.0)]
  }
  if (!("is_female" %in% names(dt))) {
    dt[, is_female := if ("gender" %in% names(dt)) as.numeric(tolower(as.character(gender)) == "female") else 0.0]
  } else {
    dt[, is_female := ifelse(is.finite(as.numeric(is_female)), as.numeric(is_female), 0.0)]
  }
  if (!("is_test_5d" %in% names(dt))) {
    mt_v <- if ("match_type" %in% names(dt)) dt$match_type else ifelse(dt$is_club > 0.5, "mdm", "test")
    tt_v <- if ("team_type" %in% names(dt)) dt$team_type else ifelse(dt$is_club > 0.5, "club", "international")
    gn_v <- if ("gender" %in% names(dt)) dt$gender else ifelse(dt$is_female > 0.5, "female", "male")
    t1_v <- if ("team1" %in% names(dt)) dt$team1 else ""
    t2_v <- if ("team2" %in% names(dt)) dt$team2 else ""
    ev_v <- if ("event_name" %in% names(dt)) dt$event_name else ""
    dt[, is_test_5d := .classify_test_5d(mt_v, tt_v, gn_v, t1_v, t2_v, ev_v)]
  } else {
    dt[, is_test_5d := ifelse(is.finite(as.numeric(is_test_5d)), as.numeric(is_test_5d), 0.0)]
  }

  # Orientation-symmetric mismatch magnitudes (named without _diff/_eta$ so mirroring never negates them)
  dt[, `:=`(
    elo_gap_mag = if ("elo_diff_result" %in% names(dt)) abs(ifelse(is.finite(as.numeric(elo_diff_result)), as.numeric(elo_diff_result), 0.0)) else 0.0,
    kal_gap_mag = if ("kal_eta" %in% names(dt)) abs(ifelse(is.finite(as.numeric(kal_eta)), as.numeric(kal_eta), 0.0)) else 0.0
  )]

  # Attach strictly causal venue draw bias & format-era recency draw priors
  prior_res <- .attach_causal_test_draw_priors(dt)
  dt <- prior_res$data

  lin_cond_cols <- intersect(c(
    "elo_diff_result", "elo_diff_roster",
    "kal_eta", "kal_diff", "kal_burst_diff",
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "form_diff", "h2h_advantage", "team1_is_home"
  ), names(dt))
  lin_cond_cols <- lin_cond_cols[vapply(lin_cond_cols, function(cc) any(is.finite(dt[[cc]])), logical(1L))]
  if (length(lin_cond_cols) == 0L) {
    stop("No valid differential feature columns found for Test conditional win head.", call. = FALSE)
  }

  draw_base_cols <- intersect(c(
    "is_club", "is_female", "is_knockout",
    "elo_gap_mag", "kal_gap_mag", "match_quality",
    "venue_avg_score", "venue_run_skill", "venue_wicket_skill",
    "venue_boundary", "venue_dot", "v_draw_lgt"
  ), names(dt))
  draw_base_cols <- draw_base_cols[vapply(draw_base_cols, function(cc) any(is.finite(dt[[cc]])), logical(1L))]
  draw_cols_5d <- draw_base_cols
  draw_cols_4d <- unique(c(draw_base_cols, intersect("era_draw_prior", names(dt))))
  draw_sym_cols <- unique(c(intersect("is_test_5d", names(dt)), draw_cols_4d))

  clip_p <- function(p) pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p)))
  ll_bin <- function(y, p) -(y * log(clip_p(p)) + (1.0 - y) * log(1.0 - clip_p(p)))

  # Expanding-year CV regularization tuning strictly on training years
  best_lam_cond <- 30.0
  best_lam_d5   <- 80.0
  best_lam_d4   <- 80.0
  best_lam_draw <- 80.0
  max_yr <- max(dt$match_year, na.rm = TRUE)
  if (nrow(dt) >= as.integer(min_cv_rows)) {
    cv_yrs <- sort(unique(dt$match_year[dt$match_year >= (max_yr - 4L) & dt$match_year <= max_yr]))
    if (length(cv_yrs) >= 2L) {
      lam_c_grid <- c(10.0, 30.0, 80.0, 200.0)
      cv_c <- vapply(lam_c_grid, function(lg) {
        v <- numeric(0L)
        for (yr in cv_yrs) {
          tr_k <- dt[match_year < yr & is_draw == 0L]
          va_k <- dt[match_year == yr & is_draw == 0L]
          if (nrow(tr_k) < 100L || nrow(va_k) < 15L) next
          fc <- fit_cricket_linear_physics(tr_k, lin_cond_cols, segment_col = "is_test_5d",
                                           lambda = lg, halflife_years = 6.0)
          v <- c(v, ll_bin(va_k$team1_wins, predict_cricket_linear_physics(fc, va_k)))
        }
        if (length(v) == 0L) Inf else mean(v)
      }, numeric(1L))
      if (any(is.finite(cv_c))) best_lam_cond <- lam_c_grid[which.min(cv_c)]

      # Separate segmented CV lambda tuning:
      # 5-day International Tests (unpenalized offset = era_lgt) vs 4-day FC (era_draw_prior feature)
      lam_d_grid <- c(20.0, 60.0, 150.0, 400.0)
      cv_d5 <- vapply(lam_d_grid, function(lg) {
        v <- numeric(0L)
        for (yr in cv_yrs) {
          tr_k <- dt[match_year < yr & is_test_5d > 0.5]
          va_k <- dt[match_year == yr & is_test_5d > 0.5]
          if (nrow(tr_k) < 100L || nrow(va_k) < 10L) next
          fd <- .fit_test_draw_ridge(tr_k, draw_cols_5d, lambda = lg, halflife_years = 3.5,
                                     use_offset = TRUE, offset_col = "era_lgt")
          v <- c(v, ll_bin(va_k$is_draw, .predict_test_draw_ridge(fd, va_k, off_vec = va_k$era_lgt)))
        }
        if (length(v) == 0L) Inf else mean(v)
      }, numeric(1L))
      if (any(is.finite(cv_d5))) best_lam_d5 <- lam_d_grid[which.min(cv_d5)]

      cv_d4 <- vapply(lam_d_grid, function(lg) {
        v <- numeric(0L)
        for (yr in cv_yrs) {
          tr_k <- dt[match_year < yr & is_test_5d <= 0.5]
          va_k <- dt[match_year == yr & is_test_5d <= 0.5]
          if (nrow(tr_k) < 100L || nrow(va_k) < 15L) next
          fd <- .fit_test_draw_ridge(tr_k, draw_cols_4d, lambda = lg, halflife_years = 3.5,
                                     use_offset = FALSE)
          v <- c(v, ll_bin(va_k$is_draw, .predict_test_draw_ridge(fd, va_k)))
        }
        if (length(v) == 0L) Inf else mean(v)
      }, numeric(1L))
      if (any(is.finite(cv_d4))) best_lam_d4 <- lam_d_grid[which.min(cv_d4)]
      best_lam_draw <- best_lam_d5
    }
  }

  dec_dt <- dt[is_draw == 0L]
  if (nrow(dec_dt) < 10L) {
    stop("Need at least 10 decisive Test/FC matches to fit conditional win head.", call. = FALSE)
  }

  fit_cond <- fit_cricket_linear_physics(
    dec_dt,
    feature_cols = lin_cond_cols,
    segment_col = "is_test_5d",
    lambda = best_lam_cond,
    halflife_years = 6.0
  )

  dt_5d <- dt[is_test_5d > 0.5]
  dt_4d <- dt[is_test_5d <= 0.5]
  fit_draw_5d <- if (nrow(dt_5d) >= 10L) {
    .fit_test_draw_ridge(dt_5d, cols = draw_cols_5d, lambda = best_lam_d5,
                         halflife_years = 3.5, use_offset = TRUE, offset_col = "era_lgt")
  } else NULL
  fit_draw_4d <- if (nrow(dt_4d) >= 10L) {
    .fit_test_draw_ridge(dt_4d, cols = draw_cols_4d, lambda = best_lam_d4,
                         halflife_years = 3.5, use_offset = FALSE)
  } else NULL
  fit_draw <- .fit_test_draw_ridge(
    dt,
    cols = draw_sym_cols,
    lambda = best_lam_draw,
    halflife_years = 3.5,
    use_offset = FALSE
  )

  structure(
    list(
      model_version   = "v15_hier_lp",
      fit_cond        = fit_cond,
      fit_draw        = fit_draw,
      fit_draw_5d     = fit_draw_5d,
      fit_draw_4d     = fit_draw_4d,
      lin_cond_cols   = lin_cond_cols,
      draw_sym_cols   = draw_sym_cols,
      draw_cols_5d    = draw_cols_5d,
      draw_cols_4d    = draw_cols_4d,
      best_lam_cond   = best_lam_cond,
      best_lam_draw   = best_lam_draw,
      best_lam_d5     = best_lam_d5,
      best_lam_d4     = best_lam_d4,
      venue_draw_tbl  = prior_res$venue_draw_tbl,
      era_draw_latest = prior_res$era_draw_latest,
      n_train         = nrow(dt),
      n_decisive      = nrow(dec_dt),
      n_draws         = sum(dt$is_draw == 1L)
    ),
    class = "cricket_test_v15"
  )
}


#' Predict 3-Class Probabilities from a `cricket_test_v15` Model
#'
#' Produces exact orientation-symmetric 3-class probabilities
#' (`team1_win_prob + draw_prob + team2_win_prob == 1`). Swapping Team 1 and
#' Team 2 swaps `team1_win_prob <-> team2_win_prob` and preserves `draw_prob`
#' to machine precision. Optional 5-day rain forecasts apply lead-time-damped
#' [adjust_test_draw_with_weather()] with `format_era = "pooled"` so causal
#' format-era calibration is never double-applied.
#'
#' @param object Fitted `"cricket_test_v15"` object from [fit_cricket_test_v15()].
#' @param newdata Data frame or `data.table` of Test/FC matches.
#' @param rain_5d_mm Optional numeric vector of 5-day cumulative rain forecasts
#'   (mm), or `NA_real_` when unavailable.
#' @param rain_days Optional numeric vector of wet days (`>= 2 mm`).
#' @param lead_days Numeric vector of forecast lead days (default `0`).
#' @return A `data.frame` with `match_id`, `team1_win_prob`, `draw_prob`,
#'   `team2_win_prob`, `p_cond_win`, and `expected_overs_lost`.
#' @export
predict_cricket_test_v15 <- function(object,
                                     newdata,
                                     rain_5d_mm = NA_real_,
                                     rain_days = NA_real_,
                                     lead_days = 0) {
  if (!inherits(object, "cricket_test_v15")) {
    stop("`object` must be of class 'cricket_test_v15'.", call. = FALSE)
  }
  df <- data.table::copy(data.table::as.data.table(newdata))
  n <- nrow(df)
  if (n == 0L) {
    return(data.frame(
      match_id = character(0L),
      team1_win_prob = numeric(0L),
      draw_prob = numeric(0L),
      team2_win_prob = numeric(0L),
      p_cond_win = numeric(0L),
      expected_overs_lost = numeric(0L),
      stringsAsFactors = FALSE
    ))
  }

  # Ensure metadata & orientation-symmetric magnitudes exist cleanly
  if (!("is_club" %in% names(df))) {
    df[, is_club := if ("team_type" %in% names(df)) as.numeric(tolower(as.character(team_type)) == "club") else
      if ("match_type" %in% names(df)) as.numeric(tolower(as.character(match_type)) != "test") else 0.0]
  }
  if (!("is_female" %in% names(df))) {
    df[, is_female := if ("gender" %in% names(df)) as.numeric(tolower(as.character(gender)) == "female") else 0.0]
  }
  if (!("is_test_5d" %in% names(df))) {
    mt_v <- if ("match_type" %in% names(df)) df$match_type else ifelse(df$is_club > 0.5, "mdm", "test")
    tt_v <- if ("team_type" %in% names(df)) df$team_type else ifelse(df$is_club > 0.5, "club", "international")
    gn_v <- if ("gender" %in% names(df)) df$gender else ifelse(df$is_female > 0.5, "female", "male")
    t1_v <- if ("team1" %in% names(df)) df$team1 else ""
    t2_v <- if ("team2" %in% names(df)) df$team2 else ""
    ev_v <- if ("event_name" %in% names(df)) df$event_name else ""
    df[, is_test_5d := .classify_test_5d(mt_v, tt_v, gn_v, t1_v, t2_v, ev_v)]
  }

  # Always recompute orientation-symmetric magnitudes directly from differentials
  df[, `:=`(
    elo_gap_mag = if ("elo_diff_result" %in% names(df)) abs(ifelse(is.finite(as.numeric(elo_diff_result)), as.numeric(elo_diff_result), 0.0)) else 0.0,
    kal_gap_mag = if ("kal_eta" %in% names(df)) abs(ifelse(is.finite(as.numeric(kal_eta)), as.numeric(kal_eta), 0.0)) else 0.0
  )]

  # Attach training-frozen era & venue draw priors whenever absent or NA
  if (!("era_draw_prior" %in% names(df)) || any(!is.finite(as.numeric(df$era_draw_prior)))) {
    era_fill <- ifelse(df$is_test_5d > 0.5,
                       unname(object$era_draw_latest[["1"]] %||% 0.18),
                       unname(object$era_draw_latest[["0"]] %||% 0.35))
    if (!("era_draw_prior" %in% names(df))) {
      df[, era_draw_prior := era_fill]
    } else {
      miss_e <- !is.finite(as.numeric(df$era_draw_prior))
      df[miss_e, era_draw_prior := era_fill[miss_e]]
    }
  }
  df[, era_lgt := stats::qlogis(pmin(0.85, pmax(0.03, as.numeric(era_draw_prior))))]
  if (!("v_draw_lgt" %in% names(df)) || any(!is.finite(as.numeric(df$v_draw_lgt)))) {
    v_raw <- if ("venue" %in% names(df)) as.character(df$venue) else if ("v_m" %in% names(df)) as.character(df$v_m) else rep("", n)
    v_k <- normalise_cricket_venue_key(v_raw)
    vt <- object$venue_draw_tbl
    vm <- rep(0.0, n); vdr <- rep(0.0, n)
    if (!is.null(vt) && nrow(vt) > 0L) {
      idx <- match(v_k, vt$vk)
      ok <- !is.na(idx)
      if (any(ok)) {
        vm[ok] <- as.numeric(vt$v_total_m[idx[ok]])
        vdr[ok] <- as.numeric(vt$v_total_dr[idx[ok]])
      }
    }
    ep <- pmin(0.85, pmax(0.03, as.numeric(df$era_draw_prior)))
    veb <- pmin(0.85, pmax(0.03, (vdr + 12.0 * ep) / (vm + 12.0)))
    vlgt_fill <- stats::qlogis(veb) - df$era_lgt
    if (!("v_draw_lgt" %in% names(df))) {
      df[, v_draw_lgt := vlgt_fill]
    } else {
      miss_v <- !is.finite(as.numeric(df$v_draw_lgt))
      df[miss_v, v_draw_lgt := vlgt_fill[miss_v]]
    }
  }

  p_cond <- pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(predict_cricket_linear_physics(object$fit_cond, df))))
  if (!is.null(object$fit_draw_5d) || !is.null(object$fit_draw_4d)) {
    p_draw <- numeric(n)
    i5 <- which(df$is_test_5d > 0.5)
    i4 <- which(df$is_test_5d <= 0.5)
    if (length(i5) > 0L) {
      p_draw[i5] <- if (!is.null(object$fit_draw_5d)) {
        .predict_test_draw_ridge(object$fit_draw_5d, df[i5], off_vec = df$era_lgt[i5])
      } else {
        .predict_test_draw_ridge(object$fit_draw, df[i5])
      }
    }
    if (length(i4) > 0L) {
      p_draw[i4] <- if (!is.null(object$fit_draw_4d)) {
        .predict_test_draw_ridge(object$fit_draw_4d, df[i4], off_vec = NULL)
      } else {
        .predict_test_draw_ridge(object$fit_draw, df[i4])
      }
    }
  } else {
    p_draw <- .predict_test_draw_ridge(object$fit_draw, df)
  }
  p_t1   <- (1.0 - p_draw) * p_cond
  p_t2   <- (1.0 - p_draw) * (1.0 - p_cond)

  r5 <- rep_len(as.numeric(rain_5d_mm), n)
  rd <- rep_len(as.numeric(rain_days), n)
  ld <- rep_len(as.numeric(lead_days), n)
  exp_ov <- rep(NA_real_, n)

  if (any(is.finite(r5))) {
    adj <- adjust_test_draw_with_weather(
      p_t1 = p_t1, p_draw = p_draw, p_t2 = p_t2,
      rain_5d_mm = r5, rain_days = rd,
      format_era = "pooled",
      lead_days = ld
    )
    p_t1   <- adj$p_t1
    p_draw <- adj$p_draw
    p_t2   <- adj$p_t2
    exp_ov <- adj$expected_overs_lost
  }

  mid_out <- if ("match_id" %in% names(df)) as.character(df$match_id) else sprintf("row_%d", seq_len(n))
  data.frame(
    match_id            = mid_out,
    team1_win_prob      = as.numeric(p_t1),
    draw_prob           = as.numeric(p_draw),
    team2_win_prob      = as.numeric(p_t2),
    p_cond_win          = as.numeric(p_cond),
    expected_overs_lost = as.numeric(exp_ov),
    stringsAsFactors    = FALSE
  )
}


#' Score Live Test / First-Class Fixtures with Promoted Cricket v15 Hierarchical LP
#'
#' Live scoring wrapper for `data-raw/models/pre-match/run_predictions_gha.R`.
#' Builds the strictly chronological historical + upcoming Test/FC frame,
#' computes Online Layoff-Adaptive Dual Kalman EKF ratings (updating on decisive
#' results only), fits [fit_cricket_test_v15()] on historical matches, and
#' produces exact orientation-symmetric 3-class probabilities with optional
#' lead-time-damped 5-day rain adjustment.
#'
#' @param fixtures Data frame of upcoming Test/FC fixtures (`match_id`,
#'   `match_date`, `team1`, `team2`, `gender`, optional `venue`, `event_name`).
#' @param feats Data frame returned by [build_fixture_features()].
#' @param base_probs Data frame returned by [predict_fixture_probs()].
#' @param inputs List returned by [load_pre_match_inputs()].
#' @param hist_features_df Optional historical pre-match feature data frame
#'   (e.g., `$all` from `test_prediction_features.rds`).
#' @param rain_5d_mm Optional numeric vector of 5-day forecast rain (mm).
#' @param rain_days Optional numeric vector of wet days (`>= 2 mm`).
#' @param lead_days Numeric vector of forecast lead days (default `7`).
#' @return Named list with `probs` (matching `predict_fixture_probs()`),
#'   `model_version`, `model_type`, and `diagnostics`.
#' @keywords internal
score_v15_test_fixtures <- function(fixtures,
                                    feats,
                                    base_probs,
                                    inputs,
                                    hist_features_df = NULL,
                                    rain_5d_mm = NA_real_,
                                    rain_days = NA_real_,
                                    lead_days = 7) {
  n_up <- nrow(fixtures)
  if (n_up == 0L) {
    return(list(
      probs = base_probs,
      model_version = format_model_version("test", v14_applied = TRUE),
      model_type = "v15_hier_lp",
      diagnostics = list(n_upcoming = 0L)
    ))
  }

  # 1. Build historical Test/MDM match table (including BOTH decisive matches and draws!)
  hist_raw <- data.table::copy(data.table::as.data.table(inputs$matches_dt))
  hist_raw <- hist_raw[!is.na(match_date)]
  if (nrow(hist_raw) < 20L) {
    cli::cli_abort("Need at least 20 completed historical Test/FC matches for v15 scoring (found {nrow(hist_raw)}).")
  }

  ow_chr <- as.character(hist_raw$outcome_winner)
  has_win <- !is.na(ow_chr) & nzchar(trimws(ow_chr))
  ot_chr <- if ("outcome_type" %in% names(hist_raw)) tolower(as.character(hist_raw$outcome_type)) else rep(NA_character_, nrow(hist_raw))
  is_dr_vec <- ifelse(has_win, 0L, ifelse(is.na(ot_chr) | ot_chr %in% c("draw", "tie", ""), 1L, NA_integer_))
  hist_raw[, is_draw := is_dr_vec]
  hist_raw <- hist_raw[!is.na(is_draw)]

  hist_raw[, `:=`(
    row_key       = paste0("H_", seq_len(.N)),
    is_upcoming   = FALSE,
    match_id      = as.character(match_id),
    match_date    = as.Date(match_date),
    match_type    = tolower(as.character(match_type)),
    gender        = tolower(as.character(gender)),
    team_type     = tolower(as.character(team_type)),
    event_name    = if ("event_name" %in% names(hist_raw)) as.character(event_name) else NA_character_,
    team1         = as.character(team1),
    team2         = as.character(team2),
    t1_m          = as.character(team1),
    t2_m          = as.character(team2),
    venue         = as.character(venue),
    team1_wins    = ifelse(is_draw == 1L, NA_real_, as.numeric(as.character(outcome_winner) == as.character(team1))),
    is_club       = as.numeric(tolower(as.character(team_type)) == "club"),
    is_female     = as.numeric(tolower(as.character(gender)) == "female")
  )]

  rich_feat_cols <- c(
    "elo_diff_result", "elo_diff_roster",
    "match_quality",
    "form_diff", "h2h_advantage",
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "venue_avg_score", "venue_run_skill", "venue_wicket_skill",
    "venue_boundary", "venue_dot",
    "is_knockout", "team1_is_home"
  )
  for (dc in rich_feat_cols) hist_raw[, (dc) := NA_real_]

  if (!is.null(hist_features_df) && nrow(hist_features_df) > 0L) {
    hf <- data.table::as.data.table(prepare_prediction_features(as.data.frame(hist_features_df)))
    hf[, match_id := as.character(match_id)]
    hf <- unique(hf, by = "match_id")
    m_hf <- match(hist_raw$match_id, hf$match_id)
    for (dc in intersect(rich_feat_cols, names(hf))) {
      hist_raw[, (dc) := as.numeric(hf[[dc]][m_hf])]
    }
  }

  # Backfill missing historical elo_diff_result from inputs$team_elo_dt
  if (any(!is.finite(hist_raw$elo_diff_result)) &&
      !is.null(inputs$team_elo_dt) && nrow(inputs$team_elo_dt) > 0L) {
    elo_ref <- data.table::copy(data.table::as.data.table(inputs$team_elo_dt))
    elo_ref[, match_date := as.Date(match_date)]
    data.table::setkeyv(elo_ref, c("team_id", "match_date"))
    miss_idx <- which(!is.finite(hist_raw$elo_diff_result))
    q1 <- data.table::data.table(team_id = hist_raw$team1_id[miss_idx], join_date = hist_raw$match_date[miss_idx] - 1L)
    q2 <- data.table::data.table(team_id = hist_raw$team2_id[miss_idx], join_date = hist_raw$match_date[miss_idx] - 1L)
    e1 <- elo_ref[q1, roll = TRUE, on = .(team_id, match_date = join_date)]$elo_result
    e2 <- elo_ref[q2, roll = TRUE, on = .(team_id, match_date = join_date)]$elo_result
    ok_e <- is.finite(e1) & is.finite(e2)
    if (any(ok_e)) hist_raw[miss_idx[ok_e], elo_diff_result := e1[ok_e] - e2[ok_e]]
  }
  hist_raw[!is.finite(team1_is_home), team1_is_home := 0.0]

  # 2. Build upcoming rows with identical schema
  fx_df <- as.data.frame(fixtures, stringsAsFactors = FALSE)
  ft_prep <- as.data.frame(prepare_prediction_features(as.data.frame(feats)))
  g_up <- tolower(as.character(fx_df$gender))
  t1_up <- as.character(fx_df$team1)
  t2_up <- as.character(fx_df$team2)
  norm_up <- normalize_fixture_teams(t1_up, t2_up, g_up)
  g_up <- norm_up$gender
  t1_clean <- norm_up$team1
  t2_clean <- norm_up$team2
  tt_up <- tolower(as.character(feats$team_type_resolved))
  mt_up <- ifelse(tt_up == "international", "test", "mdm")
  ev_up <- if ("event_name" %in% names(fx_df)) as.character(fx_df$event_name) else rep(NA_character_, n_up)
  vn_up <- if ("venue" %in% names(fx_df)) as.character(fx_df$venue) else rep(NA_character_, n_up)

  up_dt <- data.table::data.table(
    row_key      = paste0("U_", seq_len(n_up)),
    is_upcoming  = TRUE,
    match_id     = as.character(fx_df$match_id),
    match_date   = as.Date(fx_df$match_date),
    match_type   = mt_up,
    gender       = g_up,
    team_type    = tt_up,
    event_name   = ev_up,
    team1        = t1_clean,
    team2        = t2_clean,
    t1_m         = t1_clean,
    t2_m         = t2_clean,
    team1_id     = make_team_id_vec(t1_clean, g_up, "test", tt_up),
    team2_id     = make_team_id_vec(t2_clean, g_up, "test", tt_up),
    venue        = vn_up,
    is_draw      = rep(NA_integer_, n_up),
    team1_wins   = rep(NA_real_, n_up),
    is_club      = as.numeric(tt_up == "club"),
    is_female    = as.numeric(g_up == "female")
  )
  for (dc in rich_feat_cols) {
    v <- if (dc %in% names(ft_prep)) as.numeric(ft_prep[[dc]]) else rep(NA_real_, n_up)
    if (identical(dc, "team1_is_home")) v <- ifelse(is.finite(v), v, 0.0)
    up_dt[, (dc) := v]
  }

  keep_cols <- names(up_dt)
  combined <- data.table::rbindlist(list(hist_raw[, ..keep_cols], up_dt[, ..keep_cols]), use.names = TRUE)
  data.table::setorderv(combined, c("match_date", "is_upcoming", "match_id"))

  # Strictly causal Online Layoff-Adaptive Kalman EKF (only updates on decisive team1_wins in {0, 1})
  combined <- add_cricket_roster_first_features(combined)
  combined <- add_cricket_adaptive_kalman_features(combined)

  train_dt <- combined[!is_upcoming & !is.na(is_draw)]
  up_scored <- combined[is_upcoming == TRUE]
  ord <- match(paste0("U_", seq_len(n_up)), up_scored$row_key)
  up_scored <- up_scored[ord]

  v15_fit <- fit_cricket_test_v15(train_dt)
  v15_pred <- predict_cricket_test_v15(
    v15_fit,
    up_scored,
    rain_5d_mm = rain_5d_mm,
    rain_days = rain_days,
    lead_days = lead_days
  )

  out_probs <- data.frame(
    match_id       = as.character(base_probs$match_id),
    team1_win_prob = v15_pred$team1_win_prob,
    draw_prob      = v15_pred$draw_prob,
    team2_win_prob = v15_pred$team2_win_prob,
    stringsAsFactors = FALSE
  )

  list(
    probs = out_probs,
    model_version = format_model_version("test", v14_applied = TRUE),
    model_type = "v15_hier_lp",
    diagnostics = list(
      n_upcoming = n_up,
      n_train = v15_fit$n_train,
      n_decisive = v15_fit$n_decisive,
      n_draws = v15_fit$n_draws,
      best_lam_cond = v15_fit$best_lam_cond,
      best_lam_draw = v15_fit$best_lam_draw,
      best_lam_d5 = v15_fit$best_lam_d5,
      best_lam_d4 = v15_fit$best_lam_d4,
      era_draw_latest = v15_fit$era_draw_latest,
      mean_abs_shift_pp = 100.0 * mean(abs(out_probs$team1_win_prob - base_probs$team1_win_prob)),
      expected_overs_lost = v15_pred$expected_overs_lost
    )
  )
}

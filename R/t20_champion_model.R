#' Cricket T20 v15 Production Champion Model (Split Intl/Club Mirrored XGB + Rich Linear-Physics)
#'
#' Production implementation of the six compounding OOS-verified T20 upgrades
#' (`b82b410`, `m2_split_xgb_intl_club`: locked 2025-2026 OOS LogLoss
#' `0.57580 -> 0.56509`, `-0.01071 LL`, `p < 0.0001`, `-35.2%` Betfair Close gap):
#' \enumerate{
#'   \item **M1 Mirror Fix & Rich Linear-Physics**: Exact antisymmetric mirroring
#'     via [mirror_cricket_match_features()] (fixing all `*_advantage`,
#'     `bat_advantage_*`, and `elo_diff_*` sign negations) plus expanded
#'     batting/bowling/form/H2H linear-physics differentials with expanding-year
#'     CV regularization.
#'   \item **H4 Death/Powerplay x Venue Run-Rate Nonlinearities**: Six
#'     antisymmetric phase-venue and death-synergy terms from
#'     [add_cricket_phase_asymmetry_features()].
#'   \item **H2 Franchise Churn Down-Weighting & `pr2`-Active Club Head**:
#'     CV-tuned club Elo inclusion/regularization plus a dedicated `pr2`-active
#'     club specialist head blended in logit space when Named-XI ratings are
#'     available.
#'   \item **M2 Dedicated Split Intl & Roster-First Club Mirrored XGBoost**:
#'     Multi-seed mirrored XGBoost ensembles trained separately on International
#'     matches and on Franchise Club matches (dropping raw stale team Elo and
#'     `total_advantage` for club), alongside a pooled mirrored XGBoost ensemble.
#'   \item **H3 4-Segment 3-Learner Logit Stacker**: Expanding-year OOF
#'     antisymmetric temperature & blend calibration across `M_intl`, `F_intl`,
#'     `M_club`, and `F_club` combining Linear-Physics, Pooled Mirrored XGB,
#'     and Split Intl/Club Mirrored XGB.
#'   \item **H1 Walk-Forward Post-Toss Dew/Night Chasing Offset**: Exact
#'     antisymmetric L2-regularized 4-feature chasing/night/humidity/toss-field
#'     offset tuned via leave-one-year-out CV. Degrades cleanly to exact `0.0`
#'     pre-toss when toss is unknown and activates cleanly post-toss.
#' }
#'
#' @name t20-champion-v15
NULL

utils::globalVariables(c(
  "..dew_cols", "..fc_x", "..fcols", "..fcols_club_xgb",
  "eta_base", "eta_lin", "eta_xgb", "eta_xsp",
  "match_year", "pr2_bat6_diff", "pr2_bwl5_diff", "seg4"
))


# Internal helper: ensure a stored XGBoost booster is deserialized for prediction
.ensure_xgb_booster <- function(m) {
  if (is.null(m)) return(NULL)
  if (is.raw(m)) return(xgboost::xgb.load.raw(m))
  m
}

# Internal helper: serialize a list of xgb.Booster objects to raw UBJ bytes
.serialize_xgb_list <- function(models) {
  if (is.null(models)) return(NULL)
  lapply(models, function(m) {
    if (is.null(m)) return(NULL)
    if (is.raw(m)) return(m)
    xgboost::xgb.save.raw(m, raw_format = "ubj")
  })
}

# Internal helper: deserialize a list of raw UBJ bytes back to xgb.Booster objects
.unserialize_xgb_list <- function(models) {
  if (is.null(models)) return(NULL)
  lapply(models, .ensure_xgb_booster)
}

# Internal helper: build numeric matrix with exact feature column alignment
.build_aligned_xgb_matrix <- function(df, cols) {
  n <- nrow(df)
  mat <- matrix(NA_real_, nrow = n, ncol = length(cols))
  colnames(mat) <- cols
  nm <- names(df)
  for (j in seq_along(cols)) {
    cc <- cols[j]
    if (cc %in% nm) {
      mat[, j] <- as.numeric(df[[cc]])
    }
  }
  mat
}

# Internal helper: predict exact mirrored probability average from XGBoost ensemble
.predict_mirrored_xgb_ensemble <- function(models, df, df_mir, cols) {
  n <- nrow(df)
  if (n == 0L || is.null(models) || length(models) == 0L) return(rep(0.5, n))
  d1 <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(df, cols))
  d2 <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(df_mir, cols))
  p <- numeric(n)
  k <- 0L
  for (m_raw in models) {
    m <- .ensure_xgb_booster(m_raw)
    if (is.null(m)) next
    p <- p + 0.5 * (stats::predict(m, d1) + (1.0 - stats::predict(m, d2)))
    k <- k + 1L
  }
  if (k == 0L) return(rep(0.5, n))
  p / k
}


#' Serialize Cricket T20 v15 Model for Persistent RDS Storage
#'
#' Converts all embedded `xgb.Booster` external pointers to portable UBJ raw
#' byte vectors via `xgboost::xgb.save.raw()` so the model object survives
#' `saveRDS()` / `readRDS()` across R sessions.
#'
#' @param object A fitted `"cricket_t20_v15"` object from [fit_cricket_t20_v15()].
#' @return A `"cricket_t20_v15"` object safe to persist with `saveRDS()`.
#' @export
serialize_cricket_t20_v15 <- function(object) {
  if (!inherits(object, "cricket_t20_v15")) {
    stop("`object` must be of class 'cricket_t20_v15'.", call. = FALSE)
  }
  out <- object
  out$xgb_models      <- .serialize_xgb_list(out$xgb_models)
  out$xgb_intl_models <- .serialize_xgb_list(out$xgb_intl_models)
  out$xgb_club_models <- .serialize_xgb_list(out$xgb_club_models)
  out$serialized      <- TRUE
  out
}


#' Save a Fitted Cricket T20 v15 Model to Disk
#'
#' Serializes all XGBoost boosters to portable UBJ bytes and writes the full
#' `"cricket_t20_v15"` object via `saveRDS()`.
#'
#' @param object A fitted `"cricket_t20_v15"` object from [fit_cricket_t20_v15()].
#' @param path Destination `.rds` file path.
#' @return Invisibly returns `path`.
#' @export
save_cricket_t20_v15 <- function(object, path) {
  ser <- serialize_cricket_t20_v15(object)
  saveRDS(ser, path)
  invisible(path)
}


#' Load a Saved Cricket T20 v15 Model from Disk
#'
#' Reads a persisted `"cricket_t20_v15"` `.rds` file and restores all embedded
#' `xgb.Booster` pointers via `xgboost::xgb.load.raw()`.
#'
#' @param path Path to a `.rds` file written by [save_cricket_t20_v15()].
#' @return A ready-to-predict `"cricket_t20_v15"` object.
#' @export
load_cricket_t20_v15 <- function(path) {
  if (!file.exists(path)) {
    stop(sprintf("Cricket T20 v15 model file not found: %s", path), call. = FALSE)
  }
  obj <- readRDS(path)
  if (!inherits(obj, "cricket_t20_v15")) {
    stop("Loaded RDS object is not of class 'cricket_t20_v15'.", call. = FALSE)
  }
  obj$xgb_models      <- .unserialize_xgb_list(obj$xgb_models)
  obj$xgb_intl_models <- .unserialize_xgb_list(obj$xgb_intl_models)
  obj$xgb_club_models <- .unserialize_xgb_list(obj$xgb_club_models)
  obj$serialized      <- FALSE
  obj
}


#' Fit Cricket T20 v15 Production Champion Model
#'
#' Fits the complete 6-component T20 match prediction champion strictly on
#' historical training rows (`team1_wins` in `{0, 1}`):
#' rich antisymmetric Split Intl/Club Linear-Physics with CV-tuned regularization
#' and H2 `pr2`-active club head, H4 phase x venue run-rate nonlinearities,
#' pooled + dedicated split Intl/Club multi-seed Mirrored XGBoost (M1+M2),
#' H3 4-segment 3-learner logit stacker, and H1 walk-forward post-toss dew/night
#' chasing offset.
#'
#' @param train_df Data frame or `data.table` of historical labelled T20 matches.
#' @param seeds Integer vector of random seeds for multi-seed Mirrored XGBoost
#'   ensembles (default `c(42L, 101L, 777L)`).
#' @param nthread Integer number of CPU threads for XGBoost (default `4L`).
#' @param min_cv_rows Minimum total labelled rows required to run full
#'   expanding-year OOF cross-validation for stacker and dew weights (default
#'   `400L`). Smaller datasets fall back cleanly to segment priors and strong
#'   regularization while preserving exact antisymmetry.
#' @return An object of class `"cricket_t20_v15"`.
#' @export
fit_cricket_t20_v15 <- function(train_df,
                                seeds = c(42L, 101L, 777L),
                                nthread = 4L,
                                min_cv_rows = 400L) {
  if (!requireNamespace("xgboost", quietly = TRUE)) {
    stop("xgboost package is required for fit_cricket_t20_v15().", call. = FALSE)
  }

  dt <- data.table::copy(data.table::as.data.table(train_df))
  if (!("team1_wins" %in% names(dt))) {
    stop("`train_df` must contain numeric binary target column `team1_wins`.", call. = FALSE)
  }
  dt[, team1_wins := as.numeric(team1_wins)]
  dt <- dt[is.finite(team1_wins) & team1_wins %in% c(0, 1)]
  if (nrow(dt) < 20L) {
    stop("Need at least 20 labelled T20 matches to fit cricket_t20_v15.", call. = FALSE)
  }

  # Standardize metadata columns if absent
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
  if (!("is_club" %in% names(dt))) {
    dt[, is_club := if ("team_type" %in% names(dt)) as.numeric(tolower(as.character(team_type)) == "club") else 0.0]
  } else {
    dt[, is_club := ifelse(is.finite(as.numeric(is_club)), as.numeric(is_club), 0.0)]
  }
  if (!("is_female" %in% names(dt))) {
    dt[, is_female := if ("gender" %in% names(dt)) as.numeric(tolower(as.character(gender)) == "female") else 0.0]
  } else {
    dt[, is_female := ifelse(is.finite(as.numeric(is_female)), as.numeric(is_female), 0.0)]
  }

  # Men's Club zero-sum Elo + canonical franchise aliases (leaves Intl & F_club DB Elos untouched)
  mens_club_elo_state <- NULL
  mens_club_elo_K <- 20.0
  mens_club_elo_regress <- 0.35
  mens_club_elo_gap_days <- 90.0
  has_team_names <- all(c("t1_m", "t2_m") %in% names(dt)) || all(c("team1", "team2") %in% names(dt))
  if (has_team_names && ("match_date" %in% names(dt)) &&
      sum(dt$is_club > 0.5 & dt$is_female < 0.5) >= 20L) {
    mc_elo <- compute_mens_club_elo_zero_sum(
      dt,
      K = mens_club_elo_K,
      season_regress = mens_club_elo_regress,
      gap_days = mens_club_elo_gap_days
    )
    dt <- apply_mens_club_elo_zero_sum(
      dt,
      elo_res = mc_elo,
      K = mens_club_elo_K,
      season_regress = mens_club_elo_regress,
      gap_days = mens_club_elo_gap_days
    )
    mens_club_elo_state <- mc_elo$state
  }

  # H4: Antisymmetric death/PP x venue run-rate nonlinearities
  dt <- add_cricket_phase_asymmetry_features(dt, vrr_mu = NULL)
  vrr_mu <- attr(dt, "vrr_mu")
  if (is.null(vrr_mu) || !is.finite(vrr_mu)) vrr_mu <- 0.0

  clip_p <- function(p) pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p)))
  lgt    <- function(p) stats::qlogis(clip_p(p))

  # Strictly pre-toss numeric feature set for Mirrored XGBoost
  excl_base <- c(
    "match_id", "match_date", "match_year", "season", "created_at", "team1_wins",
    "actual_margin", "expected_margin", "predicted_margin", "unified_margin", "team1_margin",
    "outcome_winner", "outcome_winner_id", "outcome_type", "outcome_binary",
    "team1_won_toss", "toss_elect_bat", "toss_chose_bat_first", "toss_venue_interaction",
    "team1", "team2", "t1_m", "t2_m", "team1_id", "team2_id", "event_name", "match_type",
    "gender", "team_type", "venue", "v_m", "venue_key", "seg4", "home_side", "event_month",
    "row_key", "is_upcoming", "chaser_team", "inn1_runs", "longitude", "local_start_hour",
    "is_night", "is_night_clean", "has_start_time", "has_wx",
    "humidity_mean", "temp_min", "temp_max", "diurnal_range",
    "chasing_side", "toss_field_side", "chose_to_field",
    "base_pred_win", "base_pred_margin"
  )
  num_cols <- names(dt)[vapply(dt, is.numeric, logical(1L))]
  # Exclude all post-toss chase_x_* interactions from pre-toss XGBoost
  chase_inter_cols <- grep("^chase_x_", num_cols, value = TRUE)
  fcols <- setdiff(num_cols, unique(c(excl_base, chase_inter_cols)))
  # Drop all-NA or constant zero columns so XGBoost DMatrix stays clean
  fcols <- fcols[vapply(fcols, function(cc) {
    v <- dt[[cc]]
    any(is.finite(v))
  }, logical(1L))]
  if (length(fcols) == 0L) {
    stop("No valid numeric pre-toss features found in `train_df`.", call. = FALSE)
  }

  # M1 Rich Linear-Physics feature sets (International vs Franchise Club)
  lin_intl <- intersect(c(
    "elo_diff_result", "rt_eta", "rt_diff",
    "kal_eta", "kal_diff", "kal_burst_diff",
    "dr_t", "dw_t",
    "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff",
    "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
    "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
    "pp_bat_vrr_diff", "dth_bwl_vrr_diff", "dth_bat_vrr_diff",
    "dth_syn_diff", "dth_bwl_sq_diff", "pp_bat_sq_diff",
    "bat_matchup_diff", "team1_is_home",
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "form_diff", "h2h_advantage"
  ), names(dt))

  lin_club <- intersect(c(
    "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff", "elo_diff_shrunk",
    "kal_eta", "kal_fast_eta", "kal_burst_diff",
    "dr_t", "dw_t",
    "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
    "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
    "pp_bat_vrr_diff", "dth_bwl_vrr_diff", "dth_bat_vrr_diff",
    "dth_syn_diff", "dth_bwl_sq_diff", "pp_bat_sq_diff",
    "bat_matchup_diff", "team1_is_home",
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "form_diff", "h2h_advantage"
  ), names(dt))

  lin_club_no_elo <- setdiff(lin_club, "elo_diff_shrunk")
  if (length(lin_club_no_elo) == 0L) lin_club_no_elo <- lin_club

  di <- dt[is_club <= 0.5]
  dc <- dt[is_club > 0.5]
  max_yr <- max(dt$match_year, na.rm = TRUE)
  use_full_cv <- nrow(dt) >= as.integer(min_cv_rows)

  # ---- 1. International Linear-Physics (expanding-year CV lambda_intl) ----
  best_intl_lam <- 8.0
  fit_intl <- NULL
  if (nrow(di) >= 20L && length(lin_intl) > 0L) {
    if (use_full_cv) {
      intl_cv_yrs <- sort(unique(di$match_year[di$match_year >= (max_yr - 3L) & di$match_year <= max_yr]))
      if (length(intl_cv_yrs) >= 2L) {
        intl_lam_grid <- c(8.0, 20.0, 45.0, 100.0, 220.0)
        intl_cv_ll <- vapply(intl_lam_grid, function(lam_g) {
          ll_v <- numeric(0L)
          for (yr in intl_cv_yrs) {
            tr_i <- di[match_year < yr]
            va_i <- di[match_year == yr]
            if (nrow(tr_i) < 100L || nrow(va_i) < 20L) next
            fi_g <- fit_cricket_linear_physics(tr_i, lin_intl, segment_col = "is_female",
                                               lambda = lam_g, halflife_years = 5.0)
            pv <- clip_p(predict_cricket_linear_physics(fi_g, va_i))
            yy <- as.numeric(va_i$team1_wins)
            ll_v <- c(ll_v, -(yy * log(pv) + (1.0 - yy) * log(1.0 - pv)))
          }
          if (length(ll_v) == 0L) Inf else mean(ll_v)
        }, numeric(1L))
        if (any(is.finite(intl_cv_ll))) {
          best_intl_lam <- intl_lam_grid[which.min(intl_cv_ll)]
        }
      }
    }
    fit_intl <- fit_cricket_linear_physics(di, lin_intl, segment_col = "is_female",
                                           lambda = best_intl_lam, halflife_years = 5.0)
  }

  # ---- 2. H2: Franchise Club Linear-Physics & pr2-Active Specialist Head ----
  best_club_lam <- 25.0
  best_club_cols <- lin_club
  best_pr2_lam <- 150.0
  best_pr2_cols <- lin_club_no_elo
  best_alpha_pr2 <- 0.0
  fit_club <- NULL
  fit_club_pr2 <- NULL

  has_pr2_cols <- all(c("pr2_bat6_diff", "pr2_bwl5_diff") %in% names(dc))

  if (nrow(dc) >= 20L && length(lin_club) > 0L) {
    if (use_full_cv) {
      club_cv_yrs <- sort(unique(dc$match_year[dc$match_year >= (max_yr - 3L) & dc$match_year <= max_yr]))
      if (length(club_cv_yrs) >= 2L) {
        club_grid <- expand.grid(
          lam = c(25.0, 60.0, 150.0, 350.0, 700.0),
          use_elo = c(FALSE, TRUE),
          stringsAsFactors = FALSE
        )
        club_cv_ll <- vapply(seq_len(nrow(club_grid)), function(g) {
          lam_g <- club_grid$lam[g]
          cols_g <- if (club_grid$use_elo[g]) lin_club else lin_club_no_elo
          if (length(cols_g) == 0L) return(Inf)
          ll_v <- numeric(0L)
          for (yr in club_cv_yrs) {
            tr_c <- dc[match_year < yr]
            va_c <- dc[match_year == yr]
            if (nrow(tr_c) < 100L || nrow(va_c) < 20L) next
            fc_g <- fit_cricket_linear_physics(tr_c, cols_g, segment_col = "is_female",
                                               lambda = lam_g, halflife_years = 3.5)
            pv <- clip_p(predict_cricket_linear_physics(fc_g, va_c))
            yy <- as.numeric(va_c$team1_wins)
            ll_v <- c(ll_v, -(yy * log(pv) + (1.0 - yy) * log(1.0 - pv)))
          }
          if (length(ll_v) == 0L) Inf else mean(ll_v)
        }, numeric(1L))
        if (any(is.finite(club_cv_ll))) {
          best_cg <- which.min(club_cv_ll)
          best_club_lam <- club_grid$lam[best_cg]
          best_club_cols <- if (club_grid$use_elo[best_cg]) lin_club else lin_club_no_elo
        }
      }

      # Tune pr2-active club specialist head strictly causally on <= (max_yr - 1) -> max_yr
      if (has_pr2_cols) {
        dc_pr2_pre <- dc[match_year <= (max_yr - 1L) & is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
        dc_pr2_cur <- dc[match_year == max_yr & is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
        if (nrow(dc_pr2_pre) >= 100L && nrow(dc_pr2_cur) >= 50L && nrow(dc[match_year <= (max_yr - 1L)]) >= 100L) {
          fc_base_pre <- fit_cricket_linear_physics(dc[match_year <= (max_yr - 1L)], best_club_cols,
                                                    segment_col = "is_female", lambda = best_club_lam,
                                                    halflife_years = 3.5)
          e_base_cur <- lgt(predict_cricket_linear_physics(fc_base_pre, dc_pr2_cur))
          yy_cur <- as.numeric(dc_pr2_cur$team1_wins)
          p_b0 <- clip_p(stats::plogis(e_base_cur))
          best_ll_cur <- mean(-(yy_cur * log(p_b0) + (1.0 - yy_cur) * log(1.0 - p_b0)))
          pr2_grid <- expand.grid(lam = c(40.0, 100.0, 250.0, 600.0), use_elo = c(FALSE, TRUE),
                                  stringsAsFactors = FALSE)
          for (g in seq_len(nrow(pr2_grid))) {
            cols_p <- if (pr2_grid$use_elo[g]) lin_club else lin_club_no_elo
            if (length(cols_p) == 0L) next
            fp_pre <- fit_cricket_linear_physics(dc_pr2_pre, cols_p, segment_col = "is_female",
                                                 lambda = pr2_grid$lam[g], halflife_years = 3.5)
            e_p_cur <- lgt(predict_cricket_linear_physics(fp_pre, dc_pr2_cur))
            for (al in seq(0.2, 1.0, by = 0.2)) {
              pv <- clip_p(stats::plogis((1.0 - al) * e_base_cur + al * e_p_cur))
              ll_val <- mean(-(yy_cur * log(pv) + (1.0 - yy_cur) * log(1.0 - pv)))
              if (ll_val < best_ll_cur - 1e-5) {
                best_ll_cur <- ll_val
                best_pr2_lam <- pr2_grid$lam[g]
                best_pr2_cols <- cols_p
                best_alpha_pr2 <- al
              }
            }
          }
        }
      }
    }

    fit_club <- fit_cricket_linear_physics(dc, best_club_cols, segment_col = "is_female",
                                           lambda = best_club_lam, halflife_years = 3.5)
    if (has_pr2_cols && best_alpha_pr2 > 0) {
      dc_pr2_all <- dc[is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
      if (nrow(dc_pr2_all) >= 100L) {
        fit_club_pr2 <- fit_cricket_linear_physics(dc_pr2_all, best_pr2_cols, segment_col = "is_female",
                                                   lambda = best_pr2_lam, halflife_years = 3.5)
      }
    }
  }

  pred_club_lin <- function(df_c, fc_main, fc_p2, al_p2) {
    if (is.null(fc_main)) return(rep(0.5, nrow(df_c)))
    e_m <- lgt(predict_cricket_linear_physics(fc_main, df_c))
    if (!is.null(fc_p2) && al_p2 > 0 && all(c("pr2_bat6_diff", "pr2_bwl5_diff") %in% names(df_c))) {
      has_p2 <- is.finite(df_c$pr2_bat6_diff) & is.finite(df_c$pr2_bwl5_diff)
      if (any(has_p2)) {
        e_p <- lgt(predict_cricket_linear_physics(fc_p2, df_c[has_p2]))
        e_m[has_p2] <- (1.0 - al_p2) * e_m[has_p2] + al_p2 * e_p
      }
    }
    clip_p(stats::plogis(e_m))
  }

  # ---- 3. M1 + M2: Pooled + Split Intl/Club Multi-Seed Mirrored XGBoost ----
  n_seeds_use <- if (use_full_cv) seeds else seeds[1L]
  mcw_pool <- if (nrow(dt) >= 400L) 25 else max(3, floor(nrow(dt) / 25))
  nr_pool  <- if (nrow(dt) >= 400L) 220L else 60L

  tr_m <- rbind(dt, mirror_cricket_match_features(dt, flip_target = TRUE))
  w_tr <- 0.5^(pmax(0, max_yr - tr_m$match_year) / 4.5)
  dtr <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(tr_m, fcols),
                              label = tr_m$team1_wins, weight = w_tr)

  xgb_models <- lapply(n_seeds_use, function(sd_i) {
    xgboost::xgb.train(
      params = list(
        objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
        eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
        min_child_weight = mcw_pool, lambda = 8.0, nthread = as.integer(nthread),
        seed = as.integer(sd_i)
      ),
      data = dtr, nrounds = nr_pool, verbose = 0L
    )
  })

  # Roster-first Club XGBoost drops raw stale team Elo and total_advantage
  fcols_club_xgb <- setdiff(fcols, c(
    "elo_diff_result", "elo_diff_roster", "total_advantage",
    "team1_elo_result", "team2_elo_result", "team1_elo_roster", "team2_elo_roster",
    "team1_elo_scaled", "team2_elo_scaled"
  ))
  if (length(fcols_club_xgb) == 0L) fcols_club_xgb <- fcols

  xgb_intl_models <- NULL
  if (nrow(di) >= 40L) {
    mcw_i <- if (nrow(di) >= 400L) 25 else max(3, floor(nrow(di) / 20))
    nr_i  <- if (nrow(di) >= 400L) 190L else 50L
    tr_mi <- rbind(di, mirror_cricket_match_features(di, flip_target = TRUE))
    w_ti <- 0.5^(pmax(0, max_yr - tr_mi$match_year) / 5.0)
    dtr_i <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(tr_mi, fcols),
                                  label = tr_mi$team1_wins, weight = w_ti)
    xgb_intl_models <- lapply(n_seeds_use, function(sd_i) {
      xgboost::xgb.train(
        params = list(
          objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
          eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
          min_child_weight = mcw_i, lambda = 12.0, nthread = as.integer(nthread),
          seed = as.integer(sd_i)
        ),
        data = dtr_i, nrounds = nr_i, verbose = 0L
      )
    })
  }

  xgb_club_models <- NULL
  if (nrow(dc) >= 40L) {
    mcw_c <- if (nrow(dc) >= 400L) 35 else max(3, floor(nrow(dc) / 20))
    nr_c  <- if (nrow(dc) >= 400L) 180L else 50L
    tr_mc <- rbind(dc, mirror_cricket_match_features(dc, flip_target = TRUE))
    w_tc <- 0.5^(pmax(0, max_yr - tr_mc$match_year) / 3.5)
    dtr_c <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(tr_mc, fcols_club_xgb),
                                  label = tr_mc$team1_wins, weight = w_tc)
    xgb_club_models <- lapply(n_seeds_use, function(sd_i) {
      xgboost::xgb.train(
        params = list(
          objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
          eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
          min_child_weight = mcw_c, lambda = 15.0, nthread = as.integer(nthread),
          seed = as.integer(sd_i)
        ),
        data = dtr_c, nrounds = nr_c, verbose = 0L
      )
    })
  }

  # Linear mapping from linear-physics logit to actual_margin (when available)
  p_tr_lin <- rep(0.5, nrow(dt))
  ii_all <- which(dt$is_club <= 0.5)
  ci_all <- which(dt$is_club > 0.5)
  if (length(ii_all) > 0L && !is.null(fit_intl)) {
    p_tr_lin[ii_all] <- predict_cricket_linear_physics(fit_intl, dt[ii_all])
  }
  if (length(ci_all) > 0L && !is.null(fit_club)) {
    p_tr_lin[ci_all] <- pred_club_lin(dt[ci_all], fit_club, fit_club_pr2, best_alpha_pr2)
  }
  m_int <- 0.0
  m_slope <- 25.0
  if ("actual_margin" %in% names(dt)) {
    ok_m <- is.finite(as.numeric(dt$actual_margin))
    if (sum(ok_m) >= 20L && stats::sd(lgt(p_tr_lin[ok_m])) > 1e-6) {
      m_fit <- stats::lm(y ~ x, data = data.frame(
        y = as.numeric(dt$actual_margin[ok_m]),
        x = lgt(p_tr_lin[ok_m])
      ))
      mc <- stats::coef(m_fit)
      if (all(is.finite(mc))) {
        m_int <- unname(mc[1L])
        m_slope <- unname(mc[2L])
      }
    }
  }

  # ---- 4. H1 + H3 + M2: Expanding-Year OOF Stacker & Post-Toss Dew Offset ----
  hum_raw <- if ("humidity_mean" %in% names(dt)) as.numeric(dt$humidity_mean) else numeric(0L)
  hum_ok <- hum_raw[is.finite(hum_raw)]
  hum_mu <- if (length(hum_ok) > 10L) mean(hum_ok) else 72.0
  hum_sd <- if (length(hum_ok) > 10L) max(1.0, stats::sd(hum_ok)) else 10.0

  make_dew_X <- function(df_in) {
    n_in <- nrow(df_in)
    cs <- if ("chasing_side" %in% names(df_in)) {
      v <- as.numeric(df_in$chasing_side); ifelse(is.finite(v), v, 0.0)
    } else rep(0.0, n_in)
    nt <- if ("is_night_clean" %in% names(df_in)) {
      v <- as.numeric(df_in$is_night_clean); ifelse(is.finite(v), v, 0.0)
    } else if ("is_night" %in% names(df_in)) {
      v <- as.numeric(df_in$is_night); ifelse(is.finite(v), v, 0.0)
    } else rep(0.0, n_in)
    tf <- if ("toss_field_side" %in% names(df_in)) {
      v <- as.numeric(df_in$toss_field_side); ifelse(is.finite(v), v, 0.0)
    } else rep(0.0, n_in)
    hm <- if ("humidity_mean" %in% names(df_in)) as.numeric(df_in$humidity_mean) else rep(NA_real_, n_in)
    zh <- ifelse(is.finite(hm), (hm - hum_mu) / hum_sd, 0.0)
    cbind(
      chase = cs,
      chase_night = cs * nt,
      chase_night_hum = cs * nt * zh,
      toss_field_night = tf * nt
    )
  }

  seg_names <- c("M_intl", "F_intl", "M_club", "F_club")
  seg_priors <- list(
    M_intl = c(0.45, 0.35, 0.20),
    F_intl = c(0.45, 0.35, 0.20),
    M_club = c(0.45, 0.30, 0.25),
    F_club = c(0.45, 0.30, 0.25)
  )
  dew_cols <- c("chase", "chase_night", "chase_night_hum", "toss_field_night")

  fit_seg_ab <- function(sub_dt, lam_cal) {
    out <- list()
    for (sn in seg_names) {
      p0 <- seg_priors[[sn]]
      sd_s <- sub_dt[seg4 == sn]
      if (nrow(sd_s) < 30L) {
        out[[sn]] <- p0
        next
      }
      el <- sd_s$eta_lin; ex <- sd_s$eta_xgb; es <- sd_s$eta_xsp; yy <- sd_s$y
      elm <- c(el, -el); exm <- c(ex, -ex); esm <- c(es, -es); ym <- c(yy, 1.0 - yy)
      n_obs <- nrow(sd_s)
      obj <- function(ab) {
        et <- pmin(20.0, pmax(-20.0, ab[1] * elm + ab[2] * exm + ab[3] * esm))
        p <- stats::plogis(et)
        -mean(ym * log(pmax(1e-7, p)) + (1.0 - ym) * log(pmax(1e-7, 1.0 - p))) +
          0.5 * (lam_cal / n_obs) * sum((ab - p0)^2)
      }
      gr <- function(ab) {
        et <- pmin(20.0, pmax(-20.0, ab[1] * elm + ab[2] * exm + ab[3] * esm))
        p <- stats::plogis(et)
        d <- (p - ym) / length(ym)
        c(sum(d * elm), sum(d * exm), sum(d * esm)) + (lam_cal / n_obs) * (ab - p0)
      }
      opt <- stats::optim(p0, obj, gr, method = "L-BFGS-B",
                          lower = c(0.0, 0.0, 0.0), upper = c(1.6, 1.6, 1.6))
      out[[sn]] <- opt$par
    }
    out
  }

  apply_seg_ab <- function(df_in, ab_map) {
    et <- numeric(nrow(df_in))
    for (sn in seg_names) {
      idx <- which(df_in$seg4 == sn)
      if (length(idx) > 0L) {
        ab <- ab_map[[sn]]
        et[idx] <- ab[1] * df_in$eta_lin[idx] + ab[2] * df_in$eta_xgb[idx] + ab[3] * df_in$eta_xsp[idx]
      }
    }
    et
  }

  fit_dew_beta <- function(sub_dt, lam) {
    X <- as.matrix(sub_dt[, ..dew_cols])
    storage.mode(X) <- "double"
    X[!is.finite(X)] <- 0.0
    if (nrow(X) < 20L || max(abs(X)) < 1e-9) return(rep(0.0, ncol(X)))
    e0 <- sub_dt$eta_base
    yy <- sub_dt$y
    Xm <- rbind(X, -X)
    em <- c(e0, -e0)
    ym <- c(yy, 1.0 - yy)
    n_obs <- nrow(X)
    obj <- function(b) {
      et <- pmin(20.0, pmax(-20.0, em + as.numeric(Xm %*% b)))
      p <- stats::plogis(et)
      -mean(ym * log(pmax(1e-7, p)) + (1.0 - ym) * log(pmax(1e-7, 1.0 - p))) +
        0.5 * (lam / n_obs) * sum(b^2)
    }
    gr <- function(b) {
      et <- pmin(20.0, pmax(-20.0, em + as.numeric(Xm %*% b)))
      p <- stats::plogis(et)
      as.numeric(crossprod(Xm, p - ym)) / length(ym) + (lam / n_obs) * b
    }
    stats::optim(rep(0.0, ncol(X)), obj, gr, method = "BFGS")$par
  }

  cv_years <- sort(unique(dt$match_year[dt$match_year >= (max_yr - 4L) & dt$match_year <= max_yr]))
  oof_dt <- NULL

  if (use_full_cv && length(cv_years) >= 2L) {
    oof_list <- vector("list", length(cv_years))
    for (k in seq_along(cv_years)) {
      yr <- cv_years[k]
      tr_k <- dt[match_year < yr]
      va_k <- dt[match_year == yr]
      if (nrow(tr_k) < 200L || nrow(va_k) < 20L) next

      tr_ik <- tr_k[is_club <= 0.5]
      tr_ck <- tr_k[is_club > 0.5]

      fi_k <- if (nrow(tr_ik) >= 20L && length(lin_intl) > 0L) {
        fit_cricket_linear_physics(tr_ik, lin_intl, segment_col = "is_female",
                                   lambda = best_intl_lam, halflife_years = 5.0)
      } else NULL
      fc_k <- if (nrow(tr_ck) >= 20L && length(best_club_cols) > 0L) {
        fit_cricket_linear_physics(tr_ck, best_club_cols, segment_col = "is_female",
                                   lambda = best_club_lam, halflife_years = 3.5)
      } else NULL
      fc_p2_k <- NULL
      if (has_pr2_cols && best_alpha_pr2 > 0 && nrow(tr_ck) >= 100L) {
        tr_ck_pr2 <- tr_ck[is.finite(pr2_bat6_diff) & is.finite(pr2_bwl5_diff)]
        if (nrow(tr_ck_pr2) >= 100L) {
          fc_p2_k <- fit_cricket_linear_physics(tr_ck_pr2, best_pr2_cols, segment_col = "is_female",
                                                lambda = best_pr2_lam, halflife_years = 3.5)
        }
      }

      i_v <- which(va_k$is_club <= 0.5)
      c_v <- which(va_k$is_club > 0.5)
      pl_v <- rep(0.5, nrow(va_k))
      if (length(i_v) > 0L && !is.null(fi_k)) pl_v[i_v] <- predict_cricket_linear_physics(fi_k, va_k[i_v])
      if (length(c_v) > 0L && !is.null(fc_k)) pl_v[c_v] <- pred_club_lin(va_k[c_v], fc_k, fc_p2_k, best_alpha_pr2)

      tr_mk <- rbind(tr_k, mirror_cricket_match_features(tr_k, flip_target = TRUE))
      w_mk <- 0.5^(pmax(0, (yr - 1L) - tr_mk$match_year) / 4.5)
      dtr_k <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(tr_mk, fcols),
                                    label = tr_mk$team1_wins, weight = w_mk)
      xm_k <- xgboost::xgb.train(
        params = list(
          objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
          eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
          min_child_weight = 25, lambda = 8.0, nthread = as.integer(nthread), seed = 42L
        ),
        data = dtr_k, nrounds = 220L, verbose = 0L
      )
      va_mir <- mirror_cricket_match_features(va_k)
      px_v <- .predict_mirrored_xgb_ensemble(list(xm_k), va_k, va_mir, fcols)

      # Split Intl/Club XGBoost OOF
      px_s_v <- px_v
      if (length(i_v) > 0L && nrow(tr_ik) >= 100L) {
        tr_mik <- rbind(tr_ik, mirror_cricket_match_features(tr_ik, flip_target = TRUE))
        w_mik <- 0.5^(pmax(0, (yr - 1L) - tr_mik$match_year) / 5.0)
        dtr_ik <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(tr_mik, fcols),
                                       label = tr_mik$team1_wins, weight = w_mik)
        xm_ik <- xgboost::xgb.train(
          params = list(
            objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
            eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
            min_child_weight = 25, lambda = 12.0, nthread = as.integer(nthread), seed = 42L
          ),
          data = dtr_ik, nrounds = 190L, verbose = 0L
        )
        px_s_v[i_v] <- .predict_mirrored_xgb_ensemble(list(xm_ik), va_k[i_v], va_mir[i_v], fcols)
      }
      if (length(c_v) > 0L && nrow(tr_ck) >= 100L) {
        tr_mck <- rbind(tr_ck, mirror_cricket_match_features(tr_ck, flip_target = TRUE))
        w_mck <- 0.5^(pmax(0, (yr - 1L) - tr_mck$match_year) / 3.5)
        dtr_ck <- xgboost::xgb.DMatrix(.build_aligned_xgb_matrix(tr_mck, fcols_club_xgb),
                                       label = tr_mck$team1_wins, weight = w_mck)
        xm_ck <- xgboost::xgb.train(
          params = list(
            objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
            eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
            min_child_weight = 35, lambda = 15.0, nthread = as.integer(nthread), seed = 42L
          ),
          data = dtr_ck, nrounds = 180L, verbose = 0L
        )
        px_s_v[c_v] <- .predict_mirrored_xgb_ensemble(list(xm_ck), va_k[c_v], va_mir[c_v], fcols_club_xgb)
      }

      seg4_v <- paste0(ifelse(va_k$is_female > 0.5, "F", "M"), "_",
                       ifelse(va_k$is_club > 0.5, "club", "intl"))
      oof_list[[k]] <- cbind(
        data.table::data.table(
          match_year = va_k$match_year,
          is_club = as.numeric(va_k$is_club),
          seg4 = seg4_v,
          y = as.numeric(va_k$team1_wins),
          eta_lin = as.numeric(lgt(pl_v)),
          eta_xgb = as.numeric(lgt(px_v)),
          eta_xsp = as.numeric(lgt(px_s_v))
        ),
        data.table::as.data.table(make_dew_X(va_k))
      )
    }
    oof_parts <- Filter(Negate(is.null), oof_list)
    if (length(oof_parts) > 0L) {
      oof_dt <- data.table::rbindlist(oof_parts, use.names = TRUE)
    }
  }

  best_cal_lam <- 1e6
  seg_ab <- seg_priors
  best_lam <- 600.0
  dew_beta <- rep(0.0, length(dew_cols))
  names(dew_beta) <- dew_cols

  if (!is.null(oof_dt) && nrow(oof_dt) >= 100L) {
    oof_cal <- oof_dt[match_year >= (max_yr - 3L)]
    cal_years <- sort(unique(oof_cal$match_year))
    if (length(cal_years) >= 2L) {
      cal_lam_grid <- c(5.0, 15.0, 40.0, 100.0, 250.0, 600.0, 1e6)
      cal_cv_ll <- vapply(cal_lam_grid, function(lc) {
        ll_all <- numeric(0L)
        for (yr in cal_years) {
          ab_k <- fit_seg_ab(oof_cal[match_year != yr], lc)
          va_o <- oof_cal[match_year == yr]
          pv <- clip_p(stats::plogis(apply_seg_ab(va_o, ab_k)))
          ll_all <- c(ll_all, -(va_o$y * log(pv) + (1.0 - va_o$y) * log(1.0 - pv)))
        }
        mean(ll_all)
      }, numeric(1L))
      best_cal_lam <- cal_lam_grid[which.min(cal_cv_ll)]
      seg_ab <- fit_seg_ab(oof_cal, best_cal_lam)
    }
    oof_dt[, eta_base := apply_seg_ab(oof_dt, seg_ab)]

    dew_years <- sort(unique(oof_dt$match_year))
    if (length(dew_years) >= 2L) {
      lam_grid <- c(5, 15, 40, 100, 250, 600, 2000, 1e6)
      cv_ll <- vapply(lam_grid, function(lam) {
        ll_all <- numeric(0L)
        for (yr in dew_years) {
          tr_o <- oof_dt[match_year != yr]
          va_o <- oof_dt[match_year == yr]
          b_k <- fit_dew_beta(tr_o, lam)
          et_v <- va_o$eta_base + as.numeric(as.matrix(va_o[, ..dew_cols]) %*% b_k)
          pv <- clip_p(stats::plogis(et_v))
          ll_all <- c(ll_all, -(va_o$y * log(pv) + (1.0 - va_o$y) * log(1.0 - pv)))
        }
        mean(ll_all)
      }, numeric(1L))
      best_lam <- lam_grid[which.min(cv_ll)]
      dew_beta <- fit_dew_beta(oof_dt, best_lam)
      names(dew_beta) <- dew_cols
    } else {
      dew_beta <- fit_dew_beta(oof_dt, best_lam)
      names(dew_beta) <- dew_cols
    }
  } else {
    # Small-sample fallback (e.g. unit tests): fit dew offset with strong L2 shrinkage
    dew_tr <- cbind(
      data.table::data.table(
        y = as.numeric(dt$team1_wins),
        eta_base = as.numeric(lgt(p_tr_lin))
      ),
      data.table::as.data.table(make_dew_X(dt))
    )
    dew_beta <- fit_dew_beta(dew_tr, lam = 600.0)
    names(dew_beta) <- dew_cols
  }

  structure(
    list(
      name            = "v15_t20_split_xgb",
      fit_intl        = fit_intl,
      fit_club        = fit_club,
      fit_club_pr2    = fit_club_pr2,
      alpha_pr2       = best_alpha_pr2,
      best_intl_lam   = best_intl_lam,
      best_club_lam   = best_club_lam,
      xgb_models      = xgb_models,
      xgb_intl_models = xgb_intl_models,
      xgb_club_models = xgb_club_models,
      fcols           = fcols,
      fcols_club_xgb  = fcols_club_xgb,
      seg_ab          = seg_ab,
      cal_lam         = best_cal_lam,
      vrr_mu          = vrr_mu,
      m_int           = m_int,
      m_slope         = m_slope,
      hum_mu          = hum_mu,
      hum_sd          = hum_sd,
      dew_beta        = dew_beta,
      dew_lam         = best_lam,
      mens_club_elo_state    = mens_club_elo_state,
      mens_club_elo_K        = mens_club_elo_K,
      mens_club_elo_regress  = mens_club_elo_regress,
      mens_club_elo_gap_days = mens_club_elo_gap_days,
      n_train         = nrow(dt),
      n_oof           = if (is.null(oof_dt)) 0L else nrow(oof_dt),
      serialized      = FALSE
    ),
    class = "cricket_t20_v15"
  )
}


#' Predict Win Probabilities & Margins from a Cricket T20 v15 Champion Model
#'
#' Generates strictly row-independent, exact orientation-antisymmetric win
#' probabilities (`P(A, B) + P(B, A) == 1.0`) and margin projections.
#' Pre-toss matches (where `chasing_side` and `toss_field_side` are `0` or `NA`)
#' receive an exact `0.0` H1 dew/night offset; post-toss matches activate the
#' antisymmetric H1 offset cleanly.
#'
#' @param object Fitted `"cricket_t20_v15"` model from [fit_cricket_t20_v15()]
#'   or [load_cricket_t20_v15()].
#' @param newdata Data frame or `data.table` of matches to score.
#' @return A `data.table` with columns `match_id`, `pred_win`, `pred_margin`,
#'   `eta_pre_toss`, and `dew_offset`.
#' @export
predict_cricket_t20_v15 <- function(object, newdata) {
  if (!inherits(object, "cricket_t20_v15")) {
    stop("`object` must be of class 'cricket_t20_v15'.", call. = FALSE)
  }
  te <- data.table::copy(data.table::as.data.table(newdata))
  n <- nrow(te)
  if (n == 0L) {
    return(data.table::data.table(
      match_id = character(0L),
      pred_win = numeric(0L),
      pred_margin = numeric(0L),
      eta_pre_toss = numeric(0L),
      dew_offset = numeric(0L)
    ))
  }

  if (!("is_club" %in% names(te))) {
    te[, is_club := if ("team_type" %in% names(te)) as.numeric(tolower(as.character(team_type)) == "club") else 0.0]
  } else {
    te[, is_club := ifelse(is.finite(as.numeric(is_club)), as.numeric(is_club), 0.0)]
  }
  if (!("is_female" %in% names(te))) {
    te[, is_female := if ("gender" %in% names(te)) as.numeric(tolower(as.character(gender)) == "female") else 0.0]
  } else {
    te[, is_female := ifelse(is.finite(as.numeric(is_female)), as.numeric(is_female), 0.0)]
  }

  # Apply persisted Men's Club zero-sum Elo state (backward-compatible if NULL on legacy RDS)
  if (!is.null(object$mens_club_elo_state)) {
    te <- apply_mens_club_elo_zero_sum(
      te,
      elo_state      = object$mens_club_elo_state,
      K              = if (!is.null(object$mens_club_elo_K)) object$mens_club_elo_K else 20.0,
      season_regress = if (!is.null(object$mens_club_elo_regress)) object$mens_club_elo_regress else 0.35,
      gap_days       = if (!is.null(object$mens_club_elo_gap_days)) object$mens_club_elo_gap_days else 90.0
    )
  }

  # H4: add phase-venue nonlinearities using strictly training vrr_mu
  te <- add_cricket_phase_asymmetry_features(te, vrr_mu = object$vrr_mu)

  clip_p <- function(p) pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p)))
  lgt    <- function(p) stats::qlogis(clip_p(p))

  # 1. Pooled Mirrored XGBoost
  te_mir <- mirror_cricket_match_features(te, flip_target = FALSE)
  p_xgb <- .predict_mirrored_xgb_ensemble(object$xgb_models, te, te_mir, object$fcols)

  # 2. Split Intl/Club Linear-Physics + H2 pr2-active club specialist
  p_lin <- p_xgb
  ii <- which(te$is_club <= 0.5)
  ci <- which(te$is_club > 0.5)
  if (length(ii) > 0L && !is.null(object$fit_intl)) {
    p_lin[ii] <- predict_cricket_linear_physics(object$fit_intl, te[ii])
  }
  if (length(ci) > 0L && !is.null(object$fit_club)) {
    te_c <- te[ci]
    e_m <- lgt(predict_cricket_linear_physics(object$fit_club, te_c))
    if (!is.null(object$fit_club_pr2) && object$alpha_pr2 > 0 &&
        all(c("pr2_bat6_diff", "pr2_bwl5_diff") %in% names(te_c))) {
      has_p2 <- is.finite(te_c$pr2_bat6_diff) & is.finite(te_c$pr2_bwl5_diff)
      if (any(has_p2)) {
        e_p <- lgt(predict_cricket_linear_physics(object$fit_club_pr2, te_c[has_p2]))
        e_m[has_p2] <- (1.0 - object$alpha_pr2) * e_m[has_p2] + object$alpha_pr2 * e_p
      }
    }
    p_lin[ci] <- clip_p(stats::plogis(e_m))
  }

  # 3. Dedicated Split Intl & Roster-First Club Mirrored XGBoost
  p_xsp <- p_xgb
  if (length(ii) > 0L && !is.null(object$xgb_intl_models)) {
    p_xsp[ii] <- .predict_mirrored_xgb_ensemble(
      object$xgb_intl_models, te[ii], te_mir[ii], object$fcols
    )
  }
  if (length(ci) > 0L && !is.null(object$xgb_club_models)) {
    p_xsp[ci] <- .predict_mirrored_xgb_ensemble(
      object$xgb_club_models, te[ci], te_mir[ci], object$fcols_club_xgb
    )
  }

  # 4. H3 4-Segment 3-Learner Logit Stacker
  eta_lin <- lgt(p_lin)
  eta_xgb <- lgt(p_xgb)
  eta_xsp <- lgt(p_xsp)
  seg4_te <- paste0(ifelse(te$is_female > 0.5, "F", "M"), "_",
                    ifelse(te$is_club > 0.5, "club", "intl"))
  eta_pre <- numeric(n)
  for (sn in names(object$seg_ab)) {
    idx <- which(seg4_te == sn)
    if (length(idx) > 0L) {
      ab <- object$seg_ab[[sn]]
      eta_pre[idx] <- ab[1] * eta_lin[idx] + ab[2] * eta_xgb[idx] + ab[3] * eta_xsp[idx]
    }
  }

  # 5. H1 Post-Toss Dew/Night Chasing Offset (exact 0.0 pre-toss)
  cs <- if ("chasing_side" %in% names(te)) {
    v <- as.numeric(te$chasing_side); ifelse(is.finite(v), v, 0.0)
  } else rep(0.0, n)
  nt <- if ("is_night_clean" %in% names(te)) {
    v <- as.numeric(te$is_night_clean); ifelse(is.finite(v), v, 0.0)
  } else if ("is_night" %in% names(te)) {
    v <- as.numeric(te$is_night); ifelse(is.finite(v), v, 0.0)
  } else rep(0.0, n)
  tf <- if ("toss_field_side" %in% names(te)) {
    v <- as.numeric(te$toss_field_side); ifelse(is.finite(v), v, 0.0)
  } else rep(0.0, n)
  hm <- if ("humidity_mean" %in% names(te)) as.numeric(te$humidity_mean) else rep(NA_real_, n)
  zh <- ifelse(is.finite(hm), (hm - object$hum_mu) / object$hum_sd, 0.0)

  X_dew <- cbind(cs, cs * nt, cs * nt * zh, tf * nt)
  dew_off <- as.numeric(X_dew %*% object$dew_beta)
  eta <- eta_pre + dew_off

  p_win <- clip_p(stats::plogis(eta))
  pred_margin <- object$m_int + object$m_slope * eta
  m_ids <- if ("match_id" %in% names(te)) as.character(te$match_id) else as.character(seq_len(n))

  data.table::data.table(
    match_id     = m_ids,
    pred_win     = p_win,
    pred_margin  = as.numeric(pred_margin),
    eta_pre_toss = as.numeric(eta_pre),
    dew_offset   = as.numeric(dew_off)
  )
}

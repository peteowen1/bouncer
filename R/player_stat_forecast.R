#' Cricket Next-Game Player Stat Forecaster & Prop Distribution Engine
#'
#' Strictly causal (zero-leakage) next-match player stat forecasting and
#' calibrated Negative-Binomial / Zero-Inflated Negative-Binomial (ZINB) prop
#' distribution engine for limited-overs cricket (**T20** and **ODI**).
#'
#' Predicts next-match:
#' \itemize{
#'   \item **Batter Runs** (`pred_runs`) + `P(20+)`, `P(30+)`, `P(50+)`
#'   \item **Batter Boundaries (4s + 6s)** (`pred_boundaries`) + `P(4+)`
#'   \item **Bowler Wickets** (`pred_wickets`) + `P(1+)`, `P(2+)`, `P(3+)`
#'   \item **Bowler Runs Conceded** (`pred_runs_conceded`) & **Economy** (`pred_economy`)
#'   \item **Bottom-Up Team Total** summing unconditional XI batter projections +
#'     extras, plus Hybrid blend with Top-Down team total projection.
#' }
#'
#' All rolling player, team, and venue features use strictly pre-match history
#' (ordered chronologically by `match_date` and `match_id`, excluding the target
#' match itself), and all dispersion / regression parameters are fitted strictly
#' on training matches up to `train_cutoff`.
#'
#' @name player-stat-forecast
NULL


# ============================================================================
# FORMAT DEFAULTS & INTERNAL HELPERS
# ============================================================================

#' Default Hyperparameters for Cricket Player Stat Forecasting
#'
#' Returns format-specific shrinkage strengths, exponential decay half-lives,
#' batting-order exposure priors, phase boundaries, and initial dispersion
#' parameters for `"t20"` or `"odi"` cricket.
#'
#' @param format Character. Match format: `"t20"` (default) or `"odi"`.
#'
#' @return Named list of format forecasting parameters.
#' @export
default_player_forecast_params <- function(format = c("t20", "odi")) {
  format <- match.arg(format)
  if (format == "t20") {
    list(
      format = "t20",
      max_balls = 120.0,
      max_overs = 20.0,
      max_bowler_overs = 4.0,
      pp_over_end = 5L,
      mid_over_end = 14L,
      # Exponential decay half-lives (in matches)
      hl_bat_matches = 22.0,
      hl_bowl_matches = 22.0,
      hl_team_matches = 18.0,
      hl_venue_matches = 28.0,
      # Empirical-Bayes prior means
      prior_rpb = 1.24,
      prior_boundary_rate = 0.148,
      prior_out_rate = 0.058,
      prior_balls_per_inn = 16.5,
      prior_runs_per_inn = 20.5,
      prior_wkts_per_over = 0.35,
      prior_overs_per_match = 3.15,
      prior_econ = 8.10,
      # Empirical-Bayes shrinkage pseudo-exposures
      k_rpb_balls = 140.0,
      k_bnd_balls = 160.0,
      k_out_balls = 180.0,
      k_bpi_inns = 8.0,
      k_rpi_inns = 10.0,
      k_raa_balls = 180.0,
      k_wpo_overs = 28.0,
      k_opm_matches = 6.0,
      k_econ_overs = 28.0,
      k_phase_overs = 12.0,
      k_team_inns = 10.0,
      k_venue_inns = 14.0,
      k_venue_style_overs = 40.0,
      # Batting-position prior expected balls faced (positions 1..11, given bats)
      pos_balls_prior = c(22.5, 21.5, 20.5, 18.0, 15.0, 12.0, 9.5, 7.2, 5.5, 4.2, 3.0),
      # Unconditional probability of batting by order position 1..11 (inn 1 baseline)
      pos_bat_prob = c(1.00, 1.00, 0.99, 0.95, 0.87, 0.74, 0.56, 0.37, 0.21, 0.11, 0.05),
      extras_rate = 0.056,
      # Initial dispersion defaults (overwritten by MLE during fitting)
      default_k_runs = 0.85,
      default_k_boundaries = 1.25,
      default_k_wickets = 6.0,
      default_k_runs_conceded = 14.0
    )
  } else {
    list(
      format = "odi",
      max_balls = 300.0,
      max_overs = 50.0,
      max_bowler_overs = 10.0,
      pp_over_end = 9L,
      mid_over_end = 39L,
      # Exponential decay half-lives (in matches)
      hl_bat_matches = 20.0,
      hl_bowl_matches = 20.0,
      hl_team_matches = 16.0,
      hl_venue_matches = 24.0,
      # Empirical-Bayes prior means
      prior_rpb = 0.85,
      prior_boundary_rate = 0.092,
      prior_out_rate = 0.030,
      prior_balls_per_inn = 31.0,
      prior_runs_per_inn = 26.5,
      prior_wkts_per_over = 0.19,
      prior_overs_per_match = 7.40,
      prior_econ = 5.35,
      # Empirical-Bayes shrinkage pseudo-exposures
      k_rpb_balls = 240.0,
      k_bnd_balls = 260.0,
      k_out_balls = 280.0,
      k_bpi_inns = 7.0,
      k_rpi_inns = 9.0,
      k_raa_balls = 280.0,
      k_wpo_overs = 55.0,
      k_opm_matches = 6.0,
      k_econ_overs = 55.0,
      k_phase_overs = 24.0,
      k_team_inns = 10.0,
      k_venue_inns = 14.0,
      k_venue_style_overs = 80.0,
      # Batting-position prior expected balls faced (positions 1..11, given bats)
      pos_balls_prior = c(41.0, 39.5, 41.0, 37.5, 32.0, 25.5, 19.5, 14.0, 10.0, 7.2, 5.0),
      # Unconditional probability of batting by order position 1..11
      pos_bat_prob = c(1.00, 1.00, 0.99, 0.96, 0.90, 0.81, 0.68, 0.52, 0.36, 0.23, 0.12),
      extras_rate = 0.052,
      default_k_runs = 0.75,
      default_k_boundaries = 1.10,
      default_k_wickets = 5.0,
      default_k_runs_conceded = 18.0
    )
  }
}


# Internal: strictly causal (exclusive) exponentially-decayed sum via C-backed stats::filter
.causal_exp_sum <- function(x, decay) {
  n <- length(x)
  if (n == 0L) return(numeric(0))
  if (n == 1L) return(0.0)
  v <- as.numeric(x)
  v[!is.finite(v)] <- 0.0
  as.numeric(stats::filter(c(0.0, v[-n]), filter = decay, method = "recursive"))
}


# Internal: strictly causal (exclusive) expanding cumulative sum
.causal_cum_sum <- function(x) {
  n <- length(x)
  if (n == 0L) return(numeric(0))
  if (n == 1L) return(0.0)
  v <- as.numeric(x)
  v[!is.finite(v)] <- 0.0
  c(0.0, cumsum(v[-n]))
}


# Internal: strictly causal (exclusive) last-k rolling sum (uses available 1..k prior obs)
.causal_last_k_sum <- function(x, k = 10L) {
  n <- length(x)
  if (n == 0L) return(numeric(0))
  cs <- .causal_cum_sum(x)
  if (n <= k) return(cs)
  idx <- seq_len(n)
  lag_idx <- pmax(1L, idx - as.integer(k))
  cs - ifelse(idx > k, cs[lag_idx], 0.0)
}


# Internal: map batting position (1..11) to 3-level slot group
.bat_pos_to_slot <- function(pos) {
  p <- as.integer(pos)
  data.table::fcase(
    is.na(p), "MID46",
    p <= 3L, "TOP3",
    p <= 6L, "MID46",
    default = "FIN7P"
  )
}


# Internal: classify bowler style string (from cricinfo / cricsheet) into pace/spin/unknown
.classify_bowler_style <- function(style) {
  s <- tolower(trimws(as.character(style)))
  s[is.na(s) | s == ""] <- "unknown"
  is_spin <- grepl("^(ob|lb|lbg|sla|lws|rws|rab|lsm|rsm|slow|spin|offbreak|legbreak|orthodox)", s)
  is_pace <- !is_spin & grepl("^(rf|rm|lf|lm|fast|medium|seam|pace)", s)
  out <- rep("unknown", length(s))
  out[is_spin] <- "spin"
  out[is_pace] <- "pace"
  out
}


# Internal: classify causal bowling phase role from powerplay/middle/death shares
.classify_bowling_role <- function(pp_share, death_share) {
  data.table::fcase(
    death_share >= 0.32, "DEATH",
    pp_share >= 0.38, "POWERPLAY",
    (pp_share + death_share) <= 0.35, "MIDDLE",
    default = "ALL_PHASE"
  )
}


# Internal: safe numeric column extractor with default fill
.fc_num_col <- function(dt, col, default = 0.0) {
  if (!col %in% names(dt)) return(rep(as.numeric(default), nrow(dt)))
  v <- as.numeric(dt[[col]])
  v[!is.finite(v)] <- as.numeric(default)
  v
}


# Internal: strip heavy training payload from glm/lm fits for lean serialization
.trim_fc_fit <- function(fit) {
  if (is.null(fit)) return(NULL)
  fit$y <- NULL
  fit$model <- NULL
  fit$residuals <- NULL
  fit$fitted.values <- NULL
  fit$effects <- NULL
  fit$linear.predictors <- NULL
  fit$weights <- NULL
  fit$prior.weights <- NULL
  fit$data <- NULL
  if (!is.null(fit$terms)) {
    attr(fit$terms, ".Environment") <- asNamespace("stats")
  }
  fit
}


# Internal: safe GLM/LM prediction handling unseen factor levels cleanly
.safe_predict_model <- function(fit, newdata, type = "response", fallback = 1.0) {
  n <- nrow(newdata)
  if (is.null(fit) || n == 0L) return(rep(as.numeric(fallback), n))
  nd <- as.data.frame(newdata)
  if (!is.null(fit$xlevels)) {
    for (nm in names(fit$xlevels)) {
      if (nm %in% names(nd)) {
        lvls <- fit$xlevels[[nm]]
        vals <- as.character(nd[[nm]])
        vals[is.na(vals) | !(vals %in% lvls)] <- lvls[1L]
        nd[[nm]] <- factor(vals, levels = lvls)
      }
    }
  }
  preds <- suppressWarnings(stats::predict(fit, newdata = nd, type = type))
  preds <- as.numeric(preds)
  preds[!is.finite(preds)] <- as.numeric(fallback)
  preds
}


# ============================================================================
# NEGATIVE BINOMIAL / ZINB PROP DISTRIBUTION ENGINE
# ============================================================================

#' Negative Binomial / Zero-Inflated Negative Binomial Prop Probabilities
#'
#' Computes calibrated upper-tail prop probabilities `P(X >= m)` for integer
#' thresholds `m` under a mean-preserving Negative Binomial (when `pi0 = 0`)
#' or Zero-Inflated Negative Binomial (ZINB, when `pi0 > 0`) distribution.
#'
#' Under the mean-preserving ZINB parameterization, `E[X] = mu` holds exactly:
#' the non-zero component has mean `mu_nb = mu / (1 - pi0)`,
#' `P(X = 0) = pi0 + (1 - pi0) * NB(0; mu_nb, size)`, and for `m >= 1`,
#' `P(X >= m) = (1 - pi0) * P(NB(mu_nb, size) >= m)`.
#' Probabilities are strictly monotone non-increasing in `m` and clamped to `[0, 1]`.
#'
#' @param mu Numeric vector of expected counts (`mu >= 0`).
#' @param size Positive numeric scalar or vector of Negative Binomial dispersion
#'   parameter `k` (smaller `k` = heavier right tail; large `k` approaches Poisson).
#' @param thresholds Integer vector of thresholds `m` (e.g., `c(30L, 50L)` for
#'   batter runs, `c(2L, 3L)` for bowler wickets).
#' @param pi0 Numeric scalar or vector of excess-zero inflation probability in
#'   `[0, 0.95)` (default `0`, pure Negative Binomial).
#'
#' @return A numeric matrix with `length(mu)` rows and `length(thresholds)`
#'   columns named `paste0("p_", thresholds, "plus")`. If `length(thresholds) == 1L`,
#'   returns a numeric vector of length `length(mu)`.
#' @export
calc_prop_probabilities <- function(mu, size, thresholds, pi0 = 0.0) {
  mu <- pmax(as.numeric(mu), 0.0)
  mu[!is.finite(mu)] <- 0.0
  n <- length(mu)

  sz <- rep_len(pmax(as.numeric(size), 1e-3), n)
  sz[!is.finite(sz)] <- 1.0
  p0 <- rep_len(pmin(pmax(as.numeric(pi0), 0.0), 0.95), n)
  p0[!is.finite(p0)] <- 0.0

  mu_nb <- mu / pmax(1.0 - p0, 1e-6)
  thr <- as.integer(thresholds)

  out <- matrix(0.0, nrow = n, ncol = length(thr))
  colnames(out) <- paste0("p_", thr, "plus")

  for (j in seq_along(thr)) {
    m <- thr[j]
    if (m <= 0L) {
      out[, j] <- 1.0
    } else {
      tail_nb <- ifelse(
        mu_nb <= 1e-12,
        0.0,
        stats::pnbinom(m - 1L, size = sz, mu = mu_nb, lower.tail = FALSE)
      )
      prob <- (1.0 - p0) * tail_nb
      prob[!is.finite(prob)] <- 0.0
      out[, j] <- pmin(pmax(prob, 0.0), 1.0)
    }
  }

  # Enforce exact monotonicity across ascending thresholds in case of numerical noise
  if (length(thr) > 1L) {
    ord <- order(thr)
    for (idx in seq.int(2L, length(ord))) {
      c_prev <- ord[idx - 1L]
      c_curr <- ord[idx]
      out[, c_curr] <- pmin(out[, c_curr], out[, c_prev])
    }
  }

  if (length(thr) == 1L) {
    return(as.numeric(out[, 1L]))
  }
  out
}


#' Negative Binomial / ZINB Mean Negative Log-Likelihood (Log-Loss)
#'
#' Computes mean negative log-likelihood `-mean(log P(Y = y | mu, size, pi0))`
#' for count targets under a mean-preserving Negative Binomial or ZINB model.
#'
#' @param y Non-negative integer vector of observed counts.
#' @param mu Positive numeric vector of predicted expected counts.
#' @param size Positive numeric scalar or vector of dispersion parameter `k`.
#' @param pi0 Numeric scalar or vector of excess-zero inflation probability in
#'   `[0, 0.95)` (default `0`).
#'
#' @return Numeric scalar: mean negative log-likelihood (lower is better).
#' @export
negbin_log_loss <- function(y, mu, size, pi0 = 0.0) {
  y_int <- as.integer(round(pmax(as.numeric(y), 0)))
  mu_pos <- pmax(as.numeric(mu), 1e-6)
  n <- length(y_int)
  sz <- rep_len(pmax(as.numeric(size), 1e-3), n)
  p0 <- rep_len(pmin(pmax(as.numeric(pi0), 0.0), 0.95), n)
  ok <- is.finite(y_int) & is.finite(mu_pos) & is.finite(sz) & is.finite(p0)
  if (!any(ok)) return(NA_real_)

  y_int <- y_int[ok]
  mu_nb <- mu_pos[ok] / pmax(1.0 - p0[ok], 1e-6)
  sz <- sz[ok]
  p0 <- p0[ok]

  ll_nb <- stats::dnbinom(y_int, size = sz, mu = mu_nb, log = TRUE)
  if (all(p0 == 0.0)) {
    ll <- ll_nb
  } else {
    is_zero <- (y_int == 0L)
    ll <- numeric(length(y_int))
    # For y == 0: log(pi0 + (1 - pi0) * exp(ll_nb))
    if (any(is_zero)) {
      p_zero <- p0[is_zero] + (1.0 - p0[is_zero]) * exp(ll_nb[is_zero])
      ll[is_zero] <- log(pmax(p_zero, 1e-15))
    }
    if (any(!is_zero)) {
      ll[!is_zero] <- log(pmax(1.0 - p0[!is_zero], 1e-15)) + ll_nb[!is_zero]
    }
  }
  -mean(pmax(ll, -50.0))
}


#' Estimate Negative Binomial / ZINB Dispersion Parameters by MLE
#'
#' Fits the empirical dispersion parameter `k` (and optionally mean-preserving
#' zero-inflation `pi0`) by maximizing the count log-likelihood on training
#' observations `(y, mu)`. Zero-inflation (`pi0 > 0`) is only retained when
#' `allow_zi = TRUE` and it improves log-likelihood by more than `zi_aic_pen / 2`
#' (default AIC threshold = 4.0 log-likelihood points).
#'
#' @param y Non-negative integer vector of training outcomes.
#' @param mu Positive numeric vector of predicted means on the training set.
#' @param allow_zi Logical. Whether to consider zero-inflation (`pi0 > 0`).
#' @param min_k Numeric lower bound for dispersion `k` (default `0.25`).
#' @param max_k Numeric upper bound for dispersion `k` (default `200.0`).
#' @param zi_aic_pen Numeric penalized likelihood threshold to accept `pi0 > 0`
#'   (default `8.0`, i.e., >= 4.0 total log-likelihood gain).
#'
#' @return Named list with elements `size` (`k`), `pi0`, `log_loss`, and `n`.
#' @export
fit_count_dispersion <- function(y, mu, allow_zi = FALSE,
                                 min_k = 0.25, max_k = 200.0,
                                 zi_aic_pen = 8.0) {
  y_int <- as.integer(round(pmax(as.numeric(y), 0)))
  mu_pos <- pmax(as.numeric(mu), 1e-4)
  ok <- is.finite(y_int) & is.finite(mu_pos)
  y_int <- y_int[ok]
  mu_pos <- mu_pos[ok]
  n <- length(y_int)
  if (n < 20L) {
    return(list(size = 2.0, pi0 = 0.0, log_loss = NA_real_, n = n))
  }

  # Subsample deterministically if extremely large for fast optimization
  if (n > 60000L) {
    idx <- seq.int(1L, n, length.out = 60000L)
    idx <- unique(as.integer(round(idx)))
    y_fit <- y_int[idx]
    mu_fit <- mu_pos[idx]
  } else {
    y_fit <- y_int
    mu_fit <- mu_pos
  }

  # Pure Negative Binomial MLE on log(k)
  opt_nb <- stats::optimize(
    function(log_k) negbin_log_loss(y_fit, mu_fit, size = exp(log_k), pi0 = 0.0),
    interval = c(log(min_k), log(max_k))
  )
  best_k <- exp(opt_nb$minimum)
  best_pi0 <- 0.0
  best_ll <- opt_nb$objective

  if (isTRUE(allow_zi) && mean(y_fit == 0L) > 0.02) {
    obj_zi <- function(par) {
      k_try <- exp(par[1L])
      p0_try <- stats::plogis(par[2L]) * 0.40
      if (k_try < min_k || k_try > max_k) return(1e9)
      negbin_log_loss(y_fit, mu_fit, size = k_try, pi0 = p0_try)
    }
    opt_zi <- tryCatch(
      stats::optim(
        par = c(log(best_k), stats::qlogis(0.05 / 0.40)),
        fn = obj_zi,
        method = "Nelder-Mead",
        control = list(maxit = 200L)
      ),
      error = function(e) NULL
    )
    if (!is.null(opt_zi) && is.finite(opt_zi$value)) {
      total_gain <- length(y_fit) * (best_ll - opt_zi$value)
      k_zi <- min(max(exp(opt_zi$par[1L]), min_k), max_k)
      p0_zi <- stats::plogis(opt_zi$par[2L]) * 0.40
      if (total_gain > (zi_aic_pen / 2.0) && p0_zi > 0.005) {
        best_k <- k_zi
        best_pi0 <- p0_zi
        best_ll <- opt_zi$value
      }
    }
  }

  list(
    size = as.numeric(best_k),
    pi0 = as.numeric(best_pi0),
    log_loss = as.numeric(best_ll),
    n = n
  )
}


# ============================================================================
# STRICTLY CAUSAL FEATURE ENGINEERING
# ============================================================================

#' Build Strictly Causal Pre-Match Features for Cricket Player Stat Forecasting
#'
#' Transforms player-match batting and/or bowling tables into strictly causal
#' (zero-leakage) feature tables ordered chronologically by `(match_date, match_id)`.
#' Every rolling player stat, empirical-Bayes rate, talent prior (`raa_run`, `waa`),
#' team strength, and venue scoring/wicket/pace-spin environment feature is computed
#' exclusively from matches strictly prior to the target match.
#'
#' Also computes strictly causal benchmark baseline predictions on every row:
#' \itemize{
#'   \item `baseline_career_*`: causal career expanding mean (with format fallback
#'     on a player's debut).
#'   \item `baseline_last10_*`: causal rolling mean of the player's last 10 innings/matches.
#'   \item `baseline_slot_*` / `baseline_role_*`: causal expanding format + batting-order
#'     slot (or bowling role) mean.
#' }
#'
#' @param batting_dt Data frame / `data.table` of batting appearances (one row per
#'   batter-innings) with columns: `match_id`, `match_date`, `player_id`, `team`,
#'   `opponent`, `venue`, `innings`, `batting_position`, `balls_faced`, `runs`,
#'   `boundaries`, `dismissed`. Optional pre-match columns preserved/used if present:
#'   `bat_raa_run`, `bat_waa`, `player_rating_v2_prior`, `opp_bowl_runs_skill`,
#'   `opp_bowl_wkt_skill`, `own_bat_runs_skill`, `own_bowl_wkt_skill`,
#'   `venue_run_rate`, `venue_wicket_rate`, `venue_boundary_rate`,
#'   `comp_tier`, `is_international`, `is_home`, `gender`, `overs_cap`.
#' @param bowling_dt Optional data frame / `data.table` of bowling spells (one row
#'   per bowler-innings) with columns: `match_id`, `match_date`, `player_id`, `team`,
#'   `opponent`, `venue`, `innings`, `balls_bowled`, `runs_conceded`, `wickets`,
#'   and optional `pp_overs`, `mid_overs`, `death_overs`, `bowler_style_group`,
#'   `bowl_raa_run`, `bowl_waa`, `player_rating_v2_prior`, `opp_bat_runs_skill`,
#'   `opp_bat_wkt_skill`, `own_bowl_wkt_skill`, `venue_run_rate`,
#'   `venue_wicket_rate`, `venue_boundary_rate`, `comp_tier`, `is_international`,
#'   `is_home`, `gender`, `overs_cap`.
#' @param format Character. `"t20"` or `"odi"`.
#' @param params Optional parameter list from [default_player_forecast_params()].
#' @param squad_appearances Optional data frame / `data.table` of all match squad
#'   appearances (`match_id`, `match_date`, `player_id`) used to compute strictly
#'   causal BOUNCER v4.1 unconditional exposure priors (`v4_exp_bat_balls` and
#'   `v4_exp_bowl_balls`: exponentially-decayed balls faced/bowled per match
#'   played across all appearances, distinguishing frontline volume players from
#'   occasional part-timers). Pre-computed `v4_exp_bat_balls` / `v4_exp_bowl_balls`
#'   columns on `batting_dt` / `bowling_dt` are also preserved if supplied directly.
#'
#' @return A named list with `batting` (`data.table` or `NULL`) and `bowling`
#'   (`data.table` or `NULL`) enriched with strictly causal pre-match features.
#' @importFrom data.table as.data.table copy setorder fifelse fcase := .N
#' @export
build_player_forecast_features <- function(batting_dt = NULL,
                                           bowling_dt = NULL,
                                           format = c("t20", "odi"),
                                           params = NULL,
                                           squad_appearances = NULL) {
  format <- match.arg(format)
  if (is.null(params)) params <- default_player_forecast_params(format)

  res_bat <- NULL
  res_bowl <- NULL

  # ------------------------------------------------------------------
  # 0. Strictly causal BOUNCER v4.1 unconditional exposure priors
  #    (exp_bat_balls & exp_bowl_balls per match played, lagged by date)
  # ------------------------------------------------------------------
  v4_exp_dt <- NULL
  if (!is.null(squad_appearances) && nrow(squad_appearances) > 0L) {
    sq <- unique(
      data.table::as.data.table(squad_appearances)[, .(
        match_id = as.character(match_id),
        match_date = as.Date(match_date),
        player_id = as.character(player_id)
      )],
      by = c("match_id", "player_id")
    )
    if (!is.null(batting_dt) && nrow(batting_dt) > 0L) {
      mb <- data.table::as.data.table(batting_dt)[, .(
        .bf_m = sum(pmax(as.numeric(balls_faced), 0.0), na.rm = TRUE)
      ), by = .(match_id = as.character(match_id), player_id = as.character(player_id))]
      sq[mb, .bf_m := i..bf_m, on = .(match_id, player_id)]
    }
    if (!".bf_m" %in% names(sq)) sq[, .bf_m := 0.0]
    sq[is.na(.bf_m), .bf_m := 0.0]

    if (!is.null(bowling_dt) && nrow(bowling_dt) > 0L) {
      mw <- data.table::as.data.table(bowling_dt)[, .(
        .bw_m = sum(pmax(as.numeric(balls_bowled), 0.0), na.rm = TRUE)
      ), by = .(match_id = as.character(match_id), player_id = as.character(player_id))]
      sq[mw, .bw_m := i..bw_m, on = .(match_id, player_id)]
    }
    if (!".bw_m" %in% names(sq)) sq[, .bw_m := 0.0]
    sq[is.na(.bw_m), .bw_m := 0.0]

    # Group by (player_id, match_date) so same-day doubleheaders never leak
    pday <- sq[, .(
      .bf_d = sum(.bf_m),
      .bw_d = sum(.bw_m),
      .nm_d = as.numeric(.N)
    ), by = .(player_id, match_date)]
    data.table::setorder(pday, player_id, match_date)
    dec_exp <- 0.5^(1.0 / 15.0)
    kw_exp <- 3.0
    pday[, `:=`(
      .w_bf = .causal_exp_sum(.bf_d, dec_exp),
      .w_bw = .causal_exp_sum(.bw_d, dec_exp),
      .w_nm = .causal_exp_sum(.nm_d, dec_exp)
    ), by = player_id]
    pday[, `:=`(
      .v4_exp_bat_balls  = .w_bf / (.w_nm + kw_exp),
      .v4_exp_bowl_balls = .w_bw / (.w_nm + kw_exp)
    )]
    v4_exp_dt <- pday[, .(player_id, match_date, .v4_exp_bat_balls, .v4_exp_bowl_balls)]
  }

  # ------------------------------------------------------------------
  # 1. Derive strictly causal venue pace/spin bias from bowling_dt (if supplied)
  # ------------------------------------------------------------------
  venue_style_dt <- NULL
  if (!is.null(bowling_dt) && nrow(bowling_dt) > 0L) {
    bw0 <- data.table::as.data.table(bowling_dt)
    bw0[, match_date := as.Date(match_date)]
    if (!"bowler_style_group" %in% names(bw0)) {
      if ("bowling_style" %in% names(bw0)) {
        bw0[, bowler_style_group := .classify_bowler_style(bowling_style)]
      } else {
        bw0[, bowler_style_group := "unknown"]
      }
    } else {
      bw0[, bowler_style_group := .classify_bowler_style(bowler_style_group)]
    }
    bw0[, .overs := as.numeric(balls_bowled) / 6.0]
    bw0[!.overs > 0, .overs := 0.0]

    # Daily venue totals for pace vs spin (strictly lag by date so same-day games never leak)
    vs_day <- bw0[bowler_style_group %in% c("pace", "spin"), .(
      pace_overs = sum(.overs[bowler_style_group == "pace"], na.rm = TRUE),
      pace_wkts  = sum(as.numeric(wickets)[bowler_style_group == "pace"], na.rm = TRUE),
      pace_runs  = sum(as.numeric(runs_conceded)[bowler_style_group == "pace"], na.rm = TRUE),
      spin_overs = sum(.overs[bowler_style_group == "spin"], na.rm = TRUE),
      spin_wkts  = sum(as.numeric(wickets)[bowler_style_group == "spin"], na.rm = TRUE),
      spin_runs  = sum(as.numeric(runs_conceded)[bowler_style_group == "spin"], na.rm = TRUE)
    ), by = .(venue, match_date)]

    if (nrow(vs_day) > 0L) {
      data.table::setorder(vs_day, venue, match_date)
      dec_v <- 0.5^(1.0 / params$hl_venue_matches)
      k_st <- params$k_venue_style_overs
      vs_day[, `:=`(
        w_po = .causal_exp_sum(pace_overs, dec_v),
        w_pw = .causal_exp_sum(pace_wkts, dec_v),
        w_pr = .causal_exp_sum(pace_runs, dec_v),
        w_so = .causal_exp_sum(spin_overs, dec_v),
        w_sw = .causal_exp_sum(spin_wkts, dec_v),
        w_sr = .causal_exp_sum(spin_runs, dec_v)
      ), by = venue]
      vs_day[, `:=`(
        venue_pace_wpo = (w_pw + k_st * params$prior_wkts_per_over) / (w_po + k_st),
        venue_spin_wpo = (w_sw + k_st * params$prior_wkts_per_over) / (w_so + k_st),
        venue_pace_econ = (w_pr + k_st * params$prior_econ) / (w_po + k_st),
        venue_spin_econ = (w_sr + k_st * params$prior_econ) / (w_so + k_st)
      )]
      vs_day[, `:=`(
        venue_pace_spin_wkt_diff = venue_spin_wpo - venue_pace_wpo,
        venue_pace_spin_econ_diff = venue_spin_econ - venue_pace_econ
      )]
      venue_style_dt <- vs_day[, .(venue, match_date, venue_pace_spin_wkt_diff, venue_pace_spin_econ_diff)]
    }
  }

  # ------------------------------------------------------------------
  # 2. BATTING CAUSAL FEATURES
  # ------------------------------------------------------------------
  if (!is.null(batting_dt) && nrow(batting_dt) > 0L) {
    dt <- data.table::copy(data.table::as.data.table(batting_dt))
    dt[, match_date := as.Date(match_date)]
    dt[, match_id := as.character(match_id)]
    dt[, player_id := as.character(player_id)]
    dt[, innings := as.integer(innings)]
    dt[is.na(innings) | innings < 1L, innings := 1L]
    dt[, batting_position := as.integer(batting_position)]
    dt[is.na(batting_position) | batting_position < 1L, batting_position := 6L]
    dt[, batting_position := pmin(batting_position, 11L)]
    dt[, bat_pos_clamped := pmin(batting_position, 9L)]
    dt[, bat_slot := .bat_pos_to_slot(batting_position)]
    dt[, is_opener := as.integer(batting_position <= 2L)]
    dt[, is_chase := as.integer(innings == 2L)]

    dt[, balls_faced := pmax(as.numeric(balls_faced), 0.0)]
    dt[, runs := pmax(as.numeric(runs), 0.0)]
    dt[, boundaries := pmax(.fc_num_col(dt, "boundaries", 0.0), 0.0)]
    dt[, dismissed := as.numeric(pmin(pmax(.fc_num_col(dt, "dismissed", 0.0), 0.0), 1.0))]
    dt[, .bat_raa := .fc_num_col(dt, "bat_raa_run", 0.0)]
    dt[, .bat_waa := .fc_num_col(dt, "bat_waa", 0.0)]

    # Sort strictly chronologically for all causal prefix/decay computations
    data.table::setorder(dt, match_date, match_id, innings, batting_position, player_id)

    dec_b <- 0.5^(1.0 / params$hl_bat_matches)
    pos_b_prior <- params$pos_balls_prior[pmin(dt$batting_position, length(params$pos_balls_prior))]
    dt[, .pos_balls_prior := pos_b_prior]

    # Player-level strictly causal rolling features
    dt[, `:=`(
      .w_inns  = .causal_exp_sum(rep(1.0, .N), dec_b),
      .w_balls = .causal_exp_sum(balls_faced, dec_b),
      .w_runs  = .causal_exp_sum(runs, dec_b),
      .w_bnd   = .causal_exp_sum(boundaries, dec_b),
      .w_outs  = .causal_exp_sum(dismissed, dec_b),
      .w_raa   = .causal_exp_sum(.bat_raa, dec_b),
      .w_waa   = .causal_exp_sum(.bat_waa, dec_b),
      .w_pos   = .causal_exp_sum(as.numeric(batting_position), dec_b),
      career_bat_inns  = seq_len(.N) - 1L,
      career_bat_balls = .causal_cum_sum(balls_faced),
      .cum_runs        = .causal_cum_sum(runs),
      .cum_bnd         = .causal_cum_sum(boundaries),
      .l10_runs        = .causal_last_k_sum(runs, 10L),
      .l10_balls       = .causal_last_k_sum(balls_faced, 10L),
      .l10_bnd         = .causal_last_k_sum(boundaries, 10L),
      .prev_date       = data.table::shift(match_date, 1L, type = "lag")
    ), by = player_id]

    dt[, `:=`(
      .l10_n = pmin(career_bat_inns, 10L),
      days_since_last_match = data.table::fifelse(
        is.na(.prev_date), 30.0,
        pmin(pmax(as.numeric(match_date - .prev_date), 0.0), 365.0)
      )
    )]
    dt[, log_days_rest := log1p(days_since_last_match)]
    dt[, log_career_bat_inns := log1p(career_bat_inns)]

    # Empirical-Bayes shrunk player rates
    dt[, `:=`(
      eb_rpb = (.w_runs + params$k_rpb_balls * params$prior_rpb) /
        (.w_balls + params$k_rpb_balls),
      eb_boundary_rate = (.w_bnd + params$k_bnd_balls * params$prior_boundary_rate) /
        (.w_balls + params$k_bnd_balls),
      eb_out_rate = (.w_outs + params$k_out_balls * params$prior_out_rate) /
        (.w_balls + params$k_out_balls),
      eb_balls_per_inn = (.w_balls + params$k_bpi_inns * .pos_balls_prior) /
        (.w_inns + params$k_bpi_inns),
      eb_runs_per_inn = (.w_runs + params$k_rpi_inns * (.pos_balls_prior * params$prior_rpb)) /
        (.w_inns + params$k_rpi_inns),
      eb_bat_raa_pb = .w_raa / (.w_balls + params$k_raa_balls),
      eb_bat_waa_pb = .w_waa / (.w_balls + params$k_raa_balls),
      causal_avg_bat_pos = (.w_pos + 3.0 * as.numeric(batting_position)) / (.w_inns + 3.0)
    )]
    dt[, `:=`(
      eb_survival_rate = pmin(pmax(1.0 - eb_out_rate, 0.70), 0.992),
      eb_exp_balls_surv = pmin(1.0 / pmax(eb_out_rate, 0.008), params$max_balls * 0.65),
      bat_pos_shift = as.numeric(batting_position) - causal_avg_bat_pos,
      recent10_rpb = (.l10_runs + 60.0 * params$prior_rpb) / (.l10_balls + 60.0),
      recent10_balls = (.l10_balls + 4.0 * .pos_balls_prior) / (.l10_n + 4.0),
      recent10_runs = (.l10_runs + 4.0 * (.pos_balls_prior * params$prior_rpb)) / (.l10_n + 4.0)
    )]
    dt[, recent10_rpb_diff := recent10_rpb - eb_rpb]

    # Causal team & venue rolling scoring/wicket environment (strictly lagged by date)
    inn_agg <- dt[, .(
      inn_runs = sum(runs, na.rm = TRUE),
      inn_balls = sum(balls_faced, na.rm = TRUE),
      inn_wkts = sum(dismissed, na.rm = TRUE),
      inn_bnd = sum(boundaries, na.rm = TRUE)
    ), by = .(match_id, match_date, team, opponent, venue, innings)]

    # Venue causal aggregates (grouped by venue + match_date to prevent same-day leakage)
    ven_day <- inn_agg[, .(
      v_runs = sum(inn_runs), v_balls = sum(inn_balls),
      v_wkts = sum(inn_wkts), v_bnd = sum(inn_bnd), v_inns = .N
    ), by = .(venue, match_date)]
    data.table::setorder(ven_day, venue, match_date)
    dec_v <- 0.5^(1.0 / params$hl_venue_matches)
    kv_b <- params$k_venue_inns * (params$max_balls * 0.85)
    ven_day[, `:=`(
      wv_r = .causal_exp_sum(v_runs, dec_v),
      wv_b = .causal_exp_sum(v_balls, dec_v),
      wv_w = .causal_exp_sum(v_wkts, dec_v),
      wv_bn = .causal_exp_sum(v_bnd, dec_v)
    ), by = venue]
    ven_day[, `:=`(
      .calc_venue_rpb = (wv_r + kv_b * params$prior_rpb) / (wv_b + kv_b) - params$prior_rpb,
      .calc_venue_wkt = (wv_w + kv_b * params$prior_out_rate) / (wv_b + kv_b) - params$prior_out_rate,
      .calc_venue_bnd = (wv_bn + kv_b * params$prior_boundary_rate) / (wv_b + kv_b)
    )]
    dt[ven_day, `:=`(
      .calc_venue_rpb = i..calc_venue_rpb,
      .calc_venue_wkt = i..calc_venue_wkt,
      .calc_venue_bnd = i..calc_venue_bnd
    ), on = .(venue, match_date)]

    # Team causal batting & bowling aggregates (grouped by team + match_date)
    dec_t <- 0.5^(1.0 / params$hl_team_matches)
    kt_b <- params$k_team_inns * (params$max_balls * 0.85)
    tbat_day <- inn_agg[, .(
      tb_r = sum(inn_runs), tb_b = sum(inn_balls), tb_w = sum(inn_wkts)
    ), by = .(team, match_date)]
    data.table::setorder(tbat_day, team, match_date)
    tbat_day[, `:=`(
      wt_r = .causal_exp_sum(tb_r, dec_t),
      wt_b = .causal_exp_sum(tb_b, dec_t),
      wt_w = .causal_exp_sum(tb_w, dec_t)
    ), by = team]
    tbat_day[, `:=`(
      .calc_own_bat_r = (wt_r + kt_b * params$prior_rpb) / (wt_b + kt_b) - params$prior_rpb,
      .calc_own_bat_w = (wt_w + kt_b * params$prior_out_rate) / (wt_b + kt_b) - params$prior_out_rate
    )]
    dt[tbat_day, `:=`(
      .calc_own_bat_r = i..calc_own_bat_r,
      .calc_own_bat_w = i..calc_own_bat_w
    ), on = .(team, match_date)]

    tbowl_day <- inn_agg[, .(
      ob_r = sum(inn_runs), ob_b = sum(inn_balls), ob_w = sum(inn_wkts)
    ), by = .(opponent, match_date)]
    data.table::setorder(tbowl_day, opponent, match_date)
    tbowl_day[, `:=`(
      wo_r = .causal_exp_sum(ob_r, dec_t),
      wo_b = .causal_exp_sum(ob_b, dec_t),
      wo_w = .causal_exp_sum(ob_w, dec_t)
    ), by = opponent]
    tbowl_day[, `:=`(
      .calc_opp_bowl_r = (wo_r + kt_b * params$prior_rpb) / (wo_b + kt_b) - params$prior_rpb,
      .calc_opp_bowl_w = (wo_w + kt_b * params$prior_out_rate) / (wo_b + kt_b) - params$prior_out_rate
    )]
    dt[tbowl_day, `:=`(
      .calc_opp_bowl_r = i..calc_opp_bowl_r,
      .calc_opp_bowl_w = i..calc_opp_bowl_w
    ), on = .(opponent, match_date)]

    # Use pre-supplied bouncer skill tables when present, otherwise use causal rolling fallback
    if (!"venue_run_rate" %in% names(dt)) dt[, venue_run_rate := .calc_venue_rpb]
    if (!"venue_wicket_rate" %in% names(dt)) dt[, venue_wicket_rate := .calc_venue_wkt]
    if (!"venue_boundary_rate" %in% names(dt)) dt[, venue_boundary_rate := .calc_venue_bnd]
    if (!"opp_bowl_runs_skill" %in% names(dt)) dt[, opp_bowl_runs_skill := .calc_opp_bowl_r]
    if (!"opp_bowl_wkt_skill" %in% names(dt)) dt[, opp_bowl_wkt_skill := .calc_opp_bowl_w]
    if (!"own_bat_runs_skill" %in% names(dt)) dt[, own_bat_runs_skill := .calc_own_bat_r]
    if (!"own_bowl_wkt_skill" %in% names(dt)) dt[, own_bowl_wkt_skill := 0.0]

    # Fill any NA skill values cleanly with causal rolling fallback
    dt[!is.finite(venue_run_rate), venue_run_rate := .calc_venue_rpb]
    dt[!is.finite(venue_wicket_rate), venue_wicket_rate := .calc_venue_wkt]
    dt[!is.finite(venue_boundary_rate), venue_boundary_rate := .calc_venue_bnd]
    dt[!is.finite(opp_bowl_runs_skill), opp_bowl_runs_skill := .calc_opp_bowl_r]
    dt[!is.finite(opp_bowl_wkt_skill), opp_bowl_wkt_skill := .calc_opp_bowl_w]
    dt[!is.finite(own_bat_runs_skill), own_bat_runs_skill := .calc_own_bat_r]
    dt[!is.finite(own_bowl_wkt_skill), own_bowl_wkt_skill := 0.0]

    # Join venue pace/spin bias if available
    if (!is.null(venue_style_dt)) {
      dt[venue_style_dt, `:=`(
        venue_pace_spin_wkt_diff = i.venue_pace_spin_wkt_diff,
        venue_pace_spin_econ_diff = i.venue_pace_spin_econ_diff
      ), on = .(venue, match_date)]
    }
    if (!"venue_pace_spin_wkt_diff" %in% names(dt)) dt[, venue_pace_spin_wkt_diff := 0.0]
    if (!"venue_pace_spin_econ_diff" %in% names(dt)) dt[, venue_pace_spin_econ_diff := 0.0]
    dt[!is.finite(venue_pace_spin_wkt_diff), venue_pace_spin_wkt_diff := 0.0]
    dt[!is.finite(venue_pace_spin_econ_diff), venue_pace_spin_econ_diff := 0.0]

    # Talent prior (player_rating_v2_prior if supplied, else 0 neutral)
    if (!"player_rating_v2_prior" %in% names(dt)) {
      dt[, player_rating_v2_prior := NA_real_]
    }
    dt[, has_rating_v2 := as.integer(is.finite(player_rating_v2_prior))]
    dt[!is.finite(player_rating_v2_prior), player_rating_v2_prior := 0.0]

    # BOUNCER v4.1 unconditional batting exposure prior (balls faced per match played)
    if (!is.null(v4_exp_dt) && !"v4_exp_bat_balls" %in% names(dt)) {
      dt[v4_exp_dt, v4_exp_bat_balls := i..v4_exp_bat_balls, on = .(player_id, match_date)]
    }
    if (!"v4_exp_bat_balls" %in% names(dt)) {
      dt[, v4_exp_bat_balls := NA_real_]
    }
    dt[, has_v4_exp_bat := as.integer(is.finite(v4_exp_bat_balls) & v4_exp_bat_balls >= 0.0)]
    dt[has_v4_exp_bat == 0L, v4_exp_bat_balls := params$prior_balls_per_inn]

    # Context metadata defaults
    if (!"comp_tier" %in% names(dt)) dt[, comp_tier := 2L]
    dt[, comp_tier := as.integer(comp_tier)]
    dt[is.na(comp_tier) | comp_tier < 1L | comp_tier > 4L, comp_tier := 3L]
    if (!"is_international" %in% names(dt)) dt[, is_international := 0L]
    dt[, is_international := as.integer(is_international)]
    dt[is.na(is_international), is_international := 0L]
    if (!"is_home" %in% names(dt)) dt[, is_home := 0L]
    dt[, is_home := as.integer(is_home)]
    dt[is.na(is_home), is_home := 0L]
    if (!"gender" %in% names(dt)) dt[, gender := "male"]
    dt[, gender := tolower(as.character(gender))]
    dt[is.na(gender) | gender == "", gender := "male"]

    # Strictly causal benchmark baselines (zero leakage!)
    # 1. Career expanding mean (prior innings only; format prior on debut)
    dt[, `:=`(
      baseline_career_runs = data.table::fifelse(
        career_bat_inns > 0L, .cum_runs / career_bat_inns, params$prior_runs_per_inn
      ),
      baseline_career_boundaries = data.table::fifelse(
        career_bat_inns > 0L, .cum_bnd / career_bat_inns,
        params$prior_balls_per_inn * params$prior_boundary_rate
      )
    )]
    # 2. Last-10 rolling mean (prior <=10 innings; format prior on debut)
    dt[, `:=`(
      baseline_last10_runs = data.table::fifelse(
        .l10_n > 0L, .l10_runs / .l10_n, params$prior_runs_per_inn
      ),
      baseline_last10_boundaries = data.table::fifelse(
        .l10_n > 0L, .l10_bnd / .l10_n,
        params$prior_balls_per_inn * params$prior_boundary_rate
      )
    )]
    # 3. Role/Slot expanding baseline (strictly lagged by date within bat_pos_clamped)
    slot_day <- dt[, .(
      sr_sum = sum(runs), sb_sum = sum(boundaries), sn = .N
    ), by = .(bat_pos_clamped, match_date)]
    data.table::setorder(slot_day, bat_pos_clamped, match_date)
    slot_day[, `:=`(
      cr = .causal_cum_sum(sr_sum),
      cb = .causal_cum_sum(sb_sum),
      cn = .causal_cum_sum(sn)
    ), by = bat_pos_clamped]
    slot_day[, `:=`(
      baseline_slot_runs = data.table::fifelse(cn > 0, cr / cn, params$prior_runs_per_inn),
      baseline_slot_boundaries = data.table::fifelse(
        cn > 0, cb / cn, params$prior_balls_per_inn * params$prior_boundary_rate
      )
    )]
    dt[slot_day, `:=`(
      baseline_slot_runs = i.baseline_slot_runs,
      baseline_slot_boundaries = i.baseline_slot_boundaries
    ), on = .(bat_pos_clamped, match_date)]

    # Drop temporary scratch columns
    tmp_cols <- grep("^\\.", names(dt), value = TRUE)
    if (length(tmp_cols) > 0L) dt[, (tmp_cols) := NULL]
    res_bat <- dt
  }

  # ------------------------------------------------------------------
  # 3. BOWLING CAUSAL FEATURES
  # ------------------------------------------------------------------
  if (!is.null(bowling_dt) && nrow(bowling_dt) > 0L) {
    bw <- data.table::copy(data.table::as.data.table(bowling_dt))
    bw[, match_date := as.Date(match_date)]
    bw[, match_id := as.character(match_id)]
    bw[, player_id := as.character(player_id)]
    bw[, innings := as.integer(innings)]
    bw[is.na(innings) | innings < 1L, innings := 1L]
    bw[, is_defending := as.integer(innings == 2L)]

    bw[, balls_bowled := pmax(as.numeric(balls_bowled), 0.0)]
    bw[, overs_bowled := balls_bowled / 6.0]
    bw[, runs_conceded := pmax(as.numeric(runs_conceded), 0.0)]
    bw[, wickets := pmax(as.numeric(wickets), 0.0)]
    bw[, economy := data.table::fifelse(overs_bowled > 0, runs_conceded / overs_bowled, NA_real_)]

    bw[, .pp_ov := pmax(.fc_num_col(bw, "pp_overs", 0.0), 0.0)]
    bw[, .mid_ov := pmax(.fc_num_col(bw, "mid_overs", 0.0), 0.0)]
    bw[, .death_ov := pmax(.fc_num_col(bw, "death_overs", 0.0), 0.0)]
    bw[, .bowl_raa := .fc_num_col(bw, "bowl_raa_run", 0.0)]
    bw[, .bowl_waa := .fc_num_col(bw, "bowl_waa", 0.0)]

    if (!"bowler_style_group" %in% names(bw)) {
      if ("bowling_style" %in% names(bw)) {
        bw[, bowler_style_group := .classify_bowler_style(bowling_style)]
      } else {
        bw[, bowler_style_group := "unknown"]
      }
    } else {
      bw[, bowler_style_group := .classify_bowler_style(bowler_style_group)]
    }
    bw[, is_spin := as.integer(bowler_style_group == "spin")]
    bw[, is_pace := as.integer(bowler_style_group == "pace")]

    data.table::setorder(bw, match_date, match_id, innings, player_id)

    dec_w <- 0.5^(1.0 / params$hl_bowl_matches)
    bw[, `:=`(
      .w_m     = .causal_exp_sum(rep(1.0, .N), dec_w),
      .w_ov    = .causal_exp_sum(overs_bowled, dec_w),
      .w_balls = .causal_exp_sum(balls_bowled, dec_w),
      .w_wkts  = .causal_exp_sum(wickets, dec_w),
      .w_rc    = .causal_exp_sum(runs_conceded, dec_w),
      .w_pp    = .causal_exp_sum(.pp_ov, dec_w),
      .w_mid   = .causal_exp_sum(.mid_ov, dec_w),
      .w_death = .causal_exp_sum(.death_ov, dec_w),
      .w_raa   = .causal_exp_sum(.bowl_raa, dec_w),
      .w_waa   = .causal_exp_sum(.bowl_waa, dec_w),
      career_bowl_matches = seq_len(.N) - 1L,
      career_bowl_overs   = .causal_cum_sum(overs_bowled),
      .cum_wkts           = .causal_cum_sum(wickets),
      .cum_rc             = .causal_cum_sum(runs_conceded),
      .l10_ov             = .causal_last_k_sum(overs_bowled, 10L),
      .l10_wkts           = .causal_last_k_sum(wickets, 10L),
      .l10_rc             = .causal_last_k_sum(runs_conceded, 10L),
      .prev_date          = data.table::shift(match_date, 1L, type = "lag")
    ), by = player_id]

    bw[, `:=`(
      .l10_n = pmin(career_bowl_matches, 10L),
      days_since_last_match = data.table::fifelse(
        is.na(.prev_date), 30.0,
        pmin(pmax(as.numeric(match_date - .prev_date), 0.0), 365.0)
      )
    )]
    bw[, log_days_rest := log1p(days_since_last_match)]
    bw[, log_career_bowl_matches := log1p(career_bowl_matches)]

    # Empirical-Bayes shrunk bowler rates & phase shares
    bw[, `:=`(
      eb_wkts_per_over = (.w_wkts + params$k_wpo_overs * params$prior_wkts_per_over) /
        (.w_ov + params$k_wpo_overs),
      eb_overs_per_match = pmin(
        (.w_ov + params$k_opm_matches * params$prior_overs_per_match) /
          (.w_m + params$k_opm_matches),
        params$max_bowler_overs
      ),
      eb_econ = (.w_rc + params$k_econ_overs * params$prior_econ) /
        (.w_ov + params$k_econ_overs),
      eb_bowl_raa_pb = .w_raa / (.w_balls + params$k_raa_balls),
      eb_bowl_waa_pb = .w_waa / (.w_balls + params$k_raa_balls),
      pp_over_share = (.w_pp + params$k_phase_overs * 0.30) /
        (.w_ov + params$k_phase_overs),
      mid_over_share = (.w_mid + params$k_phase_overs * 0.45) /
        (.w_ov + params$k_phase_overs),
      death_over_share = (.w_death + params$k_phase_overs * 0.25) /
        (.w_ov + params$k_phase_overs),
      recent10_overs = pmin(
        (.l10_ov + 3.0 * params$prior_overs_per_match) / (.l10_n + 3.0),
        params$max_bowler_overs
      ),
      recent10_econ = (.l10_rc + 12.0 * params$prior_econ) / (.l10_ov + 12.0),
      recent10_wpo = (.l10_wkts + 12.0 * params$prior_wkts_per_over) / (.l10_ov + 12.0)
    )]
    bw[, bowling_role := .classify_bowling_role(pp_over_share, death_over_share)]
    bw[, recent10_econ_diff := recent10_econ - eb_econ]

    # Causal team & venue fallbacks from bowling innings
    binn <- bw[, .(
      inn_rc = sum(runs_conceded, na.rm = TRUE),
      inn_ov = sum(overs_bowled, na.rm = TRUE),
      inn_wkts = sum(wickets, na.rm = TRUE)
    ), by = .(match_id, match_date, team, opponent, venue, innings)]

    dec_v <- 0.5^(1.0 / params$hl_venue_matches)
    dec_t <- 0.5^(1.0 / params$hl_team_matches)
    kv_o <- params$k_venue_inns * (params$max_overs * 0.85)
    kt_o <- params$k_team_inns * (params$max_overs * 0.85)

    vday <- binn[, .(vr = sum(inn_rc), vo = sum(inn_ov), vw = sum(inn_wkts)), by = .(venue, match_date)]
    data.table::setorder(vday, venue, match_date)
    vday[, `:=`(
      wvr = .causal_exp_sum(vr, dec_v),
      wvo = .causal_exp_sum(vo, dec_v),
      wvw = .causal_exp_sum(vw, dec_v)
    ), by = venue]
    vday[, `:=`(
      .calc_v_rpb = ((wvr + kv_o * params$prior_econ) / (wvo + kv_o) - params$prior_econ) / 6.0,
      .calc_v_wkt = ((wvw + kv_o * params$prior_wkts_per_over) / (wvo + kv_o) - params$prior_wkts_per_over) / 6.0
    )]
    bw[vday, `:=`(.calc_v_rpb = i..calc_v_rpb, .calc_v_wkt = i..calc_v_wkt), on = .(venue, match_date)]

    oday <- binn[, .(or = sum(inn_rc), oo = sum(inn_ov), ow = sum(inn_wkts)), by = .(opponent, match_date)]
    data.table::setorder(oday, opponent, match_date)
    oday[, `:=`(
      wor = .causal_exp_sum(or, dec_t),
      woo = .causal_exp_sum(oo, dec_t),
      wow = .causal_exp_sum(ow, dec_t)
    ), by = opponent]
    oday[, `:=`(
      .calc_ob_r = ((wor + kt_o * params$prior_econ) / (woo + kt_o) - params$prior_econ) / 6.0,
      .calc_ob_w = ((wow + kt_o * params$prior_wkts_per_over) / (woo + kt_o) - params$prior_wkts_per_over) / 6.0
    )]
    bw[oday, `:=`(.calc_ob_r = i..calc_ob_r, .calc_ob_w = i..calc_ob_w), on = .(opponent, match_date)]

    if (!"venue_run_rate" %in% names(bw)) bw[, venue_run_rate := .calc_v_rpb]
    if (!"venue_wicket_rate" %in% names(bw)) bw[, venue_wicket_rate := .calc_v_wkt]
    if (!"venue_boundary_rate" %in% names(bw)) bw[, venue_boundary_rate := params$prior_boundary_rate]
    if (!"opp_bat_runs_skill" %in% names(bw)) bw[, opp_bat_runs_skill := .calc_ob_r]
    if (!"opp_bat_wkt_skill" %in% names(bw)) bw[, opp_bat_wkt_skill := .calc_ob_w]
    if (!"own_bowl_wkt_skill" %in% names(bw)) bw[, own_bowl_wkt_skill := 0.0]

    bw[!is.finite(venue_run_rate), venue_run_rate := .calc_v_rpb]
    bw[!is.finite(venue_wicket_rate), venue_wicket_rate := .calc_v_wkt]
    bw[!is.finite(venue_boundary_rate), venue_boundary_rate := params$prior_boundary_rate]
    bw[!is.finite(opp_bat_runs_skill), opp_bat_runs_skill := .calc_ob_r]
    bw[!is.finite(opp_bat_wkt_skill), opp_bat_wkt_skill := .calc_ob_w]
    bw[!is.finite(own_bowl_wkt_skill), own_bowl_wkt_skill := 0.0]

    if (!is.null(venue_style_dt)) {
      bw[venue_style_dt, `:=`(
        venue_pace_spin_wkt_diff = i.venue_pace_spin_wkt_diff,
        venue_pace_spin_econ_diff = i.venue_pace_spin_econ_diff
      ), on = .(venue, match_date)]
    }
    if (!"venue_pace_spin_wkt_diff" %in% names(bw)) bw[, venue_pace_spin_wkt_diff := 0.0]
    if (!"venue_pace_spin_econ_diff" %in% names(bw)) bw[, venue_pace_spin_econ_diff := 0.0]
    bw[!is.finite(venue_pace_spin_wkt_diff), venue_pace_spin_wkt_diff := 0.0]
    bw[!is.finite(venue_pace_spin_econ_diff), venue_pace_spin_econ_diff := 0.0]

    # Signed venue style match-up: positive when venue favors THIS bowler's style
    bw[, venue_style_wkt_edge := data.table::fcase(
      bowler_style_group == "spin",  venue_pace_spin_wkt_diff,
      bowler_style_group == "pace", -venue_pace_spin_wkt_diff,
      default = 0.0
    )]
    bw[, venue_style_econ_edge := data.table::fcase(
      bowler_style_group == "spin",  venue_pace_spin_econ_diff,
      bowler_style_group == "pace", -venue_pace_spin_econ_diff,
      default = 0.0
    )]

    if (!"player_rating_v2_prior" %in% names(bw)) bw[, player_rating_v2_prior := NA_real_]
    bw[, has_rating_v2 := as.integer(is.finite(player_rating_v2_prior))]
    bw[!is.finite(player_rating_v2_prior), player_rating_v2_prior := 0.0]

    # BOUNCER v4.1 unconditional bowling exposure prior (balls bowled per match played)
    if (!is.null(v4_exp_dt) && !"v4_exp_bowl_balls" %in% names(bw)) {
      bw[v4_exp_dt, v4_exp_bowl_balls := i..v4_exp_bowl_balls, on = .(player_id, match_date)]
    }
    if (!"v4_exp_bowl_balls" %in% names(bw)) {
      bw[, v4_exp_bowl_balls := NA_real_]
    }
    bw[, has_v4_exp_bowl := as.integer(is.finite(v4_exp_bowl_balls) & v4_exp_bowl_balls >= 0.0)]
    bw[has_v4_exp_bowl == 0L, v4_exp_bowl_balls := params$prior_overs_per_match * 6.0]
    bw[, v4_exp_bowl_overs := pmax(v4_exp_bowl_balls, 0.0) / 6.0]

    if (!"comp_tier" %in% names(bw)) bw[, comp_tier := 2L]
    bw[, comp_tier := as.integer(comp_tier)]
    bw[is.na(comp_tier) | comp_tier < 1L | comp_tier > 4L, comp_tier := 3L]
    if (!"is_international" %in% names(bw)) bw[, is_international := 0L]
    bw[, is_international := as.integer(is_international)]
    bw[is.na(is_international), is_international := 0L]
    if (!"is_home" %in% names(bw)) bw[, is_home := 0L]
    bw[, is_home := as.integer(is_home)]
    bw[is.na(is_home), is_home := 0L]
    if (!"gender" %in% names(bw)) bw[, gender := "male"]
    bw[, gender := tolower(as.character(gender))]
    bw[is.na(gender) | gender == "", gender := "male"]

    # Strictly causal benchmark baselines for bowling
    bw[, `:=`(
      baseline_career_wickets = data.table::fifelse(
        career_bowl_matches > 0L, .cum_wkts / career_bowl_matches,
        params$prior_wkts_per_over * params$prior_overs_per_match
      ),
      baseline_career_runs_conc = data.table::fifelse(
        career_bowl_matches > 0L, .cum_rc / career_bowl_matches,
        params$prior_econ * params$prior_overs_per_match
      ),
      baseline_career_econ = data.table::fifelse(
        career_bowl_overs > 0, .cum_rc / career_bowl_overs, params$prior_econ
      ),
      baseline_last10_wickets = data.table::fifelse(
        .l10_n > 0L, .l10_wkts / .l10_n,
        params$prior_wkts_per_over * params$prior_overs_per_match
      ),
      baseline_last10_runs_conc = data.table::fifelse(
        .l10_n > 0L, .l10_rc / .l10_n,
        params$prior_econ * params$prior_overs_per_match
      ),
      baseline_last10_econ = data.table::fifelse(
        .l10_ov > 0, .l10_rc / .l10_ov, params$prior_econ
      )
    )]

    # Role baseline (strictly lagged by date within bowling_role)
    rday <- bw[, .(
      rw = sum(wickets), rrc = sum(runs_conceded), rov = sum(overs_bowled), rn = .N
    ), by = .(bowling_role, match_date)]
    data.table::setorder(rday, bowling_role, match_date)
    rday[, `:=`(
      cw = .causal_cum_sum(rw),
      crc = .causal_cum_sum(rrc),
      cov = .causal_cum_sum(rov),
      cn = .causal_cum_sum(rn)
    ), by = bowling_role]
    rday[, `:=`(
      baseline_role_wickets = data.table::fifelse(
        cn > 0, cw / cn, params$prior_wkts_per_over * params$prior_overs_per_match
      ),
      baseline_role_runs_conc = data.table::fifelse(
        cn > 0, crc / cn, params$prior_econ * params$prior_overs_per_match
      ),
      baseline_role_econ = data.table::fifelse(cov > 0, crc / cov, params$prior_econ)
    )]
    bw[rday, `:=`(
      baseline_role_wickets = i.baseline_role_wickets,
      baseline_role_runs_conc = i.baseline_role_runs_conc,
      baseline_role_econ = i.baseline_role_econ
    ), on = .(bowling_role, match_date)]

    tmp_cols <- grep("^\\.", names(bw), value = TRUE)
    if (length(tmp_cols) > 0L) bw[, (tmp_cols) := NULL]
    res_bowl <- bw
  }

  list(batting = res_bat, bowling = res_bowl, format = format)
}


# ============================================================================
# MODEL FITTING & PREDICTION
# ============================================================================

#' Fit Cricket Next-Game Player Stat Forecaster
#'
#' Fits two-stage multiplicative Poisson-offset GLMs (exposure stage + rate/count
#' stage) and empirical-MLE Negative Binomial / ZINB dispersion parameters for
#' Batter Runs, Batter Boundaries, Bowler Wickets, and Bowler Runs Conceded / Economy.
#'
#' When `train_cutoff` is provided, strictly filters training rows to
#' `match_date <= as.Date(train_cutoff)` so holdout matches remain untouched.
#'
#' @param bat_features `data.table` of causal batting features from
#'   [build_player_forecast_features()] (or `NULL` to skip batting models).
#' @param bowl_features `data.table` of causal bowling features from
#'   [build_player_forecast_features()] (or `NULL` to skip bowling models).
#' @param format Character. `"t20"` or `"odi"`.
#' @param train_cutoff Optional `Date` (or `"YYYY-MM-DD"` string). Only rows
#'   with `match_date <= train_cutoff` are used for fitting.
#' @param params Optional parameter list from [default_player_forecast_params()].
#'
#' @return An S3 object of class `"bouncer_player_stat_forecaster"`.
#' @export
fit_player_stat_forecaster <- function(bat_features = NULL,
                                       bowl_features = NULL,
                                       format = c("t20", "odi"),
                                       train_cutoff = NULL,
                                       params = NULL) {
  format <- match.arg(format)
  if (is.null(params)) params <- default_player_forecast_params(format)
  cutoff_dt <- if (!is.null(train_cutoff)) as.Date(train_cutoff) else NULL

  bat_models <- NULL
  bowl_models <- NULL

  # ------------------------------------------------------------------
  # BATTING MODELS (Balls -> Runs & Boundaries + Slot-Stratified Dispersion)
  # ------------------------------------------------------------------
  if (!is.null(bat_features) && nrow(bat_features) > 0L) {
    bt <- data.table::copy(data.table::as.data.table(bat_features))
    bt[, match_date := as.Date(match_date)]
    if (!is.null(cutoff_dt)) bt <- bt[match_date <= cutoff_dt]

    if (nrow(bt) >= 50L) {
      if (!"v4_exp_bat_balls" %in% names(bt)) bt[, v4_exp_bat_balls := params$prior_balls_per_inn]
      if (!"has_v4_exp_bat" %in% names(bt)) bt[, has_v4_exp_bat := 0L]
      bt[, `:=`(
        bat_pos_f = factor(pmin(pmax(as.integer(bat_pos_clamped), 1L), 9L), levels = 1:9),
        comp_tier_f = factor(pmin(pmax(as.integer(comp_tier), 1L), 4L), levels = 1:4),
        log_eb_balls = log(pmax(eb_balls_per_inn, 1.0)),
        log_eb_surv_balls = log(pmax(eb_exp_balls_surv, 1.0)),
        log_eb_rpb = log(pmax(eb_rpb, 0.15)),
        log_eb_bnd = log(pmax(eb_boundary_rate, 0.015)),
        log_recent10_balls = log(pmax(recent10_balls, 1.0)),
        log_v4_exp_bat = log1p(pmax(fifelse(is.finite(v4_exp_bat_balls), as.numeric(v4_exp_bat_balls), params$prior_balls_per_inn), 0.0))
      )]

      # Guard factor covariates against single-level subsets (e.g. single-league fits)
      bat_pos_term <- if (length(unique(bt$bat_pos_clamped)) >= 2L) "bat_pos_f * is_chase" else "is_chase"
      bat_pos_main <- if (length(unique(bt$bat_pos_clamped)) >= 2L) "bat_pos_f + is_chase" else "is_chase"
      tier_term_b <- if (length(unique(bt$comp_tier)) >= 2L) " + comp_tier_f" else ""
      use_v4_bat_exp <- sum(bt$has_v4_exp_bat == 1L, na.rm = TRUE) >= 50L &&
        is.finite(stats::sd(bt$log_v4_exp_bat, na.rm = TRUE)) &&
        stats::sd(bt$log_v4_exp_bat, na.rm = TRUE) > 1e-6
      v4_bat_s1_term <- if (use_v4_bat_exp) {
        if (length(unique(bt$has_v4_exp_bat)) >= 2L) " + log_v4_exp_bat + has_v4_exp_bat" else " + log_v4_exp_bat"
      } else ""
      v4_bat_s2_term <- if (use_v4_bat_exp) " + log_v4_exp_bat" else ""

      # Stage 1: Expected balls faced (Poisson log-link GLM)
      f_balls <- stats::as.formula(paste0(
        "balls_faced ~ ", bat_pos_term, " + log_eb_balls + log_eb_surv_balls + ",
        "log_recent10_balls + bat_pos_shift + eb_bat_waa_pb + eb_bat_raa_pb + ",
        "player_rating_v2_prior + has_rating_v2", v4_bat_s1_term, " + ",
        "opp_bowl_wkt_skill + opp_bowl_runs_skill + own_bat_runs_skill + ",
        "own_bowl_wkt_skill + venue_wicket_rate + venue_run_rate",
        tier_term_b, " + is_international + is_home + log_career_bat_inns + log_days_rest"
      ))
      fit_balls <- suppressWarnings(stats::glm(
        f_balls, data = bt, family = stats::poisson(link = "log")
      ))

      pred_balls_tr <- pmin(
        pmax(.safe_predict_model(fit_balls, bt, type = "response", fallback = params$prior_balls_per_inn), 0.5),
        params$max_balls * 0.70
      )
      bt[, pred_balls := pred_balls_tr]
      bt[, log_off_runs := log(pmax(pred_balls * eb_rpb, 0.5))]
      bt[, log_off_bnd := log(pmax(pred_balls * eb_boundary_rate, 0.05))]

      # Stage 2a: Batter Runs (Poisson log-link with multiplicative balls*rpb offset)
      f_runs <- stats::as.formula(paste0(
        "runs ~ offset(log_off_runs) + ", bat_pos_main, " + ",
        "log_eb_rpb + recent10_rpb_diff + eb_bat_raa_pb + eb_bat_waa_pb + ",
        "player_rating_v2_prior + has_rating_v2", v4_bat_s2_term, " + ",
        "opp_bowl_runs_skill + opp_bowl_wkt_skill + own_bat_runs_skill + ",
        "venue_run_rate + venue_wicket_rate + venue_boundary_rate",
        tier_term_b, " + is_international + is_home + log_career_bat_inns + log_days_rest"
      ))
      fit_runs <- suppressWarnings(stats::glm(
        f_runs, data = bt, family = stats::poisson(link = "log")
      ))

      # Stage 2b: Batter Boundaries (4s + 6s)
      f_bnd <- stats::as.formula(paste0(
        "boundaries ~ offset(log_off_bnd) + ", bat_pos_main, " + ",
        "log_eb_bnd + log_eb_rpb + eb_bat_raa_pb + ",
        "player_rating_v2_prior + has_rating_v2 + ",
        "opp_bowl_runs_skill + opp_bowl_wkt_skill + ",
        "venue_run_rate + venue_boundary_rate + venue_wicket_rate",
        tier_term_b, " + is_international + is_home + log_career_bat_inns"
      ))
      fit_bnd <- suppressWarnings(stats::glm(
        f_bnd, data = bt, family = stats::poisson(link = "log")
      ))

      pred_runs_tr <- pmax(.safe_predict_model(fit_runs, bt, type = "response", fallback = params$prior_runs_per_inn), 0.1)
      pred_bnd_tr <- pmax(.safe_predict_model(fit_bnd, bt, type = "response", fallback = 2.0), 0.02)

      # Fit global & slot-stratified NegBin/ZINB dispersion strictly on training set
      disp_runs_global <- fit_count_dispersion(
        bt$runs, pred_runs_tr, allow_zi = TRUE, min_k = 0.25, max_k = 20.0
      )
      disp_runs_by_slot <- list()
      for (sl in c("TOP3", "MID46", "FIN7P")) {
        idx_sl <- which(bt$bat_slot == sl)
        if (length(idx_sl) >= 200L) {
          disp_runs_by_slot[[sl]] <- fit_count_dispersion(
            bt$runs[idx_sl], pred_runs_tr[idx_sl], allow_zi = TRUE, min_k = 0.25, max_k = 20.0
          )
        } else {
          disp_runs_by_slot[[sl]] <- disp_runs_global
        }
      }
      disp_bnd <- fit_count_dispersion(
        bt$boundaries, pred_bnd_tr, allow_zi = FALSE, min_k = 0.30, max_k = 30.0
      )

      bat_models <- list(
        fit_balls = .trim_fc_fit(fit_balls),
        fit_runs = .trim_fc_fit(fit_runs),
        fit_boundaries = .trim_fc_fit(fit_bnd),
        disp_runs_global = disp_runs_global,
        disp_runs_by_slot = disp_runs_by_slot,
        disp_boundaries = disp_bnd,
        n_train = nrow(bt)
      )
    }
  }

  # ------------------------------------------------------------------
  # BOWLING MODELS (Overs -> Wickets & Runs Conceded/Economy + Dispersion)
  # ------------------------------------------------------------------
  if (!is.null(bowl_features) && nrow(bowl_features) > 0L) {
    bw <- data.table::copy(data.table::as.data.table(bowl_features))
    bw[, match_date := as.Date(match_date)]
    if (!is.null(cutoff_dt)) bw <- bw[match_date <= cutoff_dt]

    if (nrow(bw) >= 50L) {
      if (!"v4_exp_bowl_balls" %in% names(bw)) bw[, v4_exp_bowl_balls := params$prior_overs_per_match * 6.0]
      if (!"has_v4_exp_bowl" %in% names(bw)) bw[, has_v4_exp_bowl := 0L]
      bw[, `:=`(
        style_f = factor(bowler_style_group, levels = c("pace", "spin", "unknown")),
        role_f = factor(bowling_role, levels = c("POWERPLAY", "MIDDLE", "DEATH", "ALL_PHASE")),
        comp_tier_f = factor(pmin(pmax(as.integer(comp_tier), 1L), 4L), levels = 1:4),
        log_eb_wpo = log(pmax(eb_wkts_per_over, 0.03)),
        log_eb_econ = log(pmax(eb_econ, 2.0)),
        v4_exp_bowl_overs = pmax(fifelse(is.finite(v4_exp_bowl_balls), as.numeric(v4_exp_bowl_balls), params$prior_overs_per_match * 6.0), 0.0) / 6.0
      )]

      style_term_w <- if (length(unique(bw$bowler_style_group)) >= 2L) " + style_f" else ""
      tier_term_w <- if (length(unique(bw$comp_tier)) >= 2L) " + comp_tier_f" else ""
      use_v4_bowl_exp <- sum(bw$has_v4_exp_bowl == 1L, na.rm = TRUE) >= 50L &&
        is.finite(stats::sd(bw$v4_exp_bowl_overs, na.rm = TRUE)) &&
        stats::sd(bw$v4_exp_bowl_overs, na.rm = TRUE) > 1e-6
      v4_bowl_s1_term <- if (use_v4_bowl_exp) {
        if (length(unique(bw$has_v4_exp_bowl)) >= 2L) " + v4_exp_bowl_overs + has_v4_exp_bowl" else " + v4_exp_bowl_overs"
      } else ""
      v4_bowl_s2_term <- if (use_v4_bowl_exp) " + v4_exp_bowl_overs" else ""

      # Stage 1: Expected Overs Bowled (bounded linear regression capped to [0.5, max_bowler_overs])
      f_overs <- stats::as.formula(paste0(
        "overs_bowled ~ eb_overs_per_match + recent10_overs", v4_bowl_s1_term, " + ",
        "pp_over_share + death_over_share", style_term_w, " + is_defending + ",
        "eb_bowl_raa_pb + eb_bowl_waa_pb + player_rating_v2_prior + has_rating_v2 + ",
        "opp_bat_wkt_skill + opp_bat_runs_skill + venue_wicket_rate + ",
        "venue_style_wkt_edge", tier_term_w, " + is_international + is_home + ",
        "log_career_bowl_matches + log_days_rest"
      ))
      fit_overs <- suppressWarnings(stats::lm(f_overs, data = bw))

      pred_overs_tr <- pmin(
        pmax(.safe_predict_model(fit_overs, bw, type = "response", fallback = params$prior_overs_per_match), 0.5),
        params$max_bowler_overs
      )
      bw[, pred_overs := pred_overs_tr]
      bw[, log_off_wkts := log(pmax(pred_overs * eb_wkts_per_over, 0.03))]
      bw[, log_off_rc := log(pmax(pred_overs * eb_econ, 0.5))]

      # Stage 2a: Bowler Wickets (Poisson log-link with overs * wpo offset)
      f_wkts <- stats::as.formula(paste0(
        "wickets ~ offset(log_off_wkts) + log_eb_wpo", v4_bowl_s2_term, " + ",
        "pp_over_share + death_over_share", style_term_w, " + is_defending + ",
        "eb_bowl_waa_pb + eb_bowl_raa_pb + player_rating_v2_prior + has_rating_v2 + ",
        "opp_bat_wkt_skill + opp_bat_runs_skill + own_bowl_wkt_skill + ",
        "venue_wicket_rate + venue_run_rate + venue_style_wkt_edge",
        tier_term_w, " + is_international + is_home + log_career_bowl_matches"
      ))
      fit_wkts <- suppressWarnings(stats::glm(
        f_wkts, data = bw, family = stats::poisson(link = "log")
      ))

      # Stage 2b: Bowler Runs Conceded (Poisson log-link with overs * econ offset)
      f_rc <- stats::as.formula(paste0(
        "runs_conceded ~ offset(log_off_rc) + log_eb_econ + recent10_econ_diff", v4_bowl_s2_term, " + ",
        "pp_over_share + death_over_share", style_term_w, " + is_defending + ",
        "eb_bowl_raa_pb + eb_bowl_waa_pb + player_rating_v2_prior + has_rating_v2 + ",
        "opp_bat_runs_skill + opp_bat_wkt_skill + ",
        "venue_run_rate + venue_boundary_rate + venue_wicket_rate + ",
        "venue_style_econ_edge", tier_term_w, " + is_international + is_home + ",
        "log_career_bowl_matches"
      ))
      fit_rc <- suppressWarnings(stats::glm(
        f_rc, data = bw, family = stats::poisson(link = "log")
      ))

      pred_wkts_tr <- pmax(.safe_predict_model(fit_wkts, bw, type = "response", fallback = 1.0), 0.02)
      pred_rc_tr <- pmax(.safe_predict_model(fit_rc, bw, type = "response", fallback = 25.0), 0.5)

      disp_wkts <- fit_count_dispersion(
        bw$wickets, pred_wkts_tr, allow_zi = FALSE, min_k = 0.5, max_k = 200.0
      )
      disp_rc <- fit_count_dispersion(
        bw$runs_conceded, pred_rc_tr, allow_zi = FALSE, min_k = 1.0, max_k = 200.0
      )

      bowl_models <- list(
        fit_overs = .trim_fc_fit(fit_overs),
        fit_wickets = .trim_fc_fit(fit_wkts),
        fit_runs_conceded = .trim_fc_fit(fit_rc),
        disp_wickets = disp_wkts,
        disp_runs_conceded = disp_rc,
        n_train = nrow(bw)
      )
    }
  }

  structure(
    list(
      format = format,
      train_cutoff = cutoff_dt,
      params = params,
      batting = bat_models,
      bowling = bowl_models
    ),
    class = "bouncer_player_stat_forecaster"
  )
}


#' Predict Next-Game Player Stats and Calibrated Prop Probabilities
#'
#' Applies a fitted `"bouncer_player_stat_forecaster"` object to causal batting
#' and/or bowling feature tables, returning expected next-match stats and
#' calibrated NegBin/ZINB prop probabilities (`P(20+)`, `P(30+)`, `P(50+)` runs;
#' `P(4+)` boundaries; `P(1+)`, `P(2+)`, `P(3+)` wickets).
#'
#' @param model A `"bouncer_player_stat_forecaster"` object from
#'   [fit_player_stat_forecaster()].
#' @param bat_features Optional causal batting feature `data.table`.
#' @param bowl_features Optional causal bowling feature `data.table`.
#'
#' @return A named list with `batting` (`data.table` or `NULL`) and `bowling`
#'   (`data.table` or `NULL`) containing predictions and prop probabilities.
#' @export
predict_player_stat_forecasts <- function(model,
                                          bat_features = NULL,
                                          bowl_features = NULL) {
  if (!inherits(model, "bouncer_player_stat_forecaster")) {
    stop("`model` must be a 'bouncer_player_stat_forecaster' object.", call. = FALSE)
  }
  params <- model$params
  out_bat <- NULL
  out_bowl <- NULL

  if (!is.null(bat_features) && nrow(bat_features) > 0L && !is.null(model$batting)) {
    bt <- data.table::copy(data.table::as.data.table(bat_features))
    bm <- model$batting

    if (!"v4_exp_bat_balls" %in% names(bt)) bt[, v4_exp_bat_balls := params$prior_balls_per_inn]
    if (!"has_v4_exp_bat" %in% names(bt)) bt[, has_v4_exp_bat := 0L]
    bt[, `:=`(
      bat_pos_f = factor(pmin(pmax(as.integer(bat_pos_clamped), 1L), 9L), levels = 1:9),
      comp_tier_f = factor(pmin(pmax(as.integer(comp_tier), 1L), 4L), levels = 1:4),
      log_eb_balls = log(pmax(eb_balls_per_inn, 1.0)),
      log_eb_surv_balls = log(pmax(eb_exp_balls_surv, 1.0)),
      log_eb_rpb = log(pmax(eb_rpb, 0.15)),
      log_eb_bnd = log(pmax(eb_boundary_rate, 0.015)),
      log_recent10_balls = log(pmax(recent10_balls, 1.0)),
      log_v4_exp_bat = log1p(pmax(fifelse(is.finite(v4_exp_bat_balls), as.numeric(v4_exp_bat_balls), params$prior_balls_per_inn), 0.0))
    )]

    bt[, pred_balls := pmin(
      pmax(.safe_predict_model(bm$fit_balls, bt, type = "response", fallback = params$prior_balls_per_inn), 0.5),
      params$max_balls * 0.70
    )]
    bt[, log_off_runs := log(pmax(pred_balls * eb_rpb, 0.5))]
    bt[, log_off_bnd := log(pmax(pred_balls * eb_boundary_rate, 0.05))]

    bt[, pred_runs := pmin(
      pmax(.safe_predict_model(bm$fit_runs, bt, type = "response", fallback = params$prior_runs_per_inn), 0.1),
      params$max_balls * 1.8
    )]
    bt[, pred_boundaries := pmin(
      pmax(.safe_predict_model(bm$fit_boundaries, bt, type = "response", fallback = 2.0), 0.02),
      params$max_balls * 0.45
    )]

    # Slot-stratified dispersion lookup
    k_vec <- rep(bm$disp_runs_global$size, nrow(bt))
    pi0_vec <- rep(bm$disp_runs_global$pi0, nrow(bt))
    for (sl in names(bm$disp_runs_by_slot)) {
      idx_sl <- which(bt$bat_slot == sl)
      if (length(idx_sl) > 0L) {
        k_vec[idx_sl] <- bm$disp_runs_by_slot[[sl]]$size
        pi0_vec[idx_sl] <- bm$disp_runs_by_slot[[sl]]$pi0
      }
    }

    rp <- calc_prop_probabilities(bt$pred_runs, size = k_vec, thresholds = c(20L, 30L, 50L), pi0 = pi0_vec)
    bp <- calc_prop_probabilities(bt$pred_boundaries, size = bm$disp_boundaries$size, thresholds = c(2L, 4L), pi0 = 0.0)

    bt[, `:=`(
      nb_k_runs = k_vec,
      zinb_pi0_runs = pi0_vec,
      p_runs_20plus = rp[, "p_20plus"],
      p_runs_30plus = rp[, "p_30plus"],
      p_runs_50plus = rp[, "p_50plus"],
      nb_k_boundaries = bm$disp_boundaries$size,
      p_boundaries_2plus = bp[, "p_2plus"],
      p_boundaries_4plus = bp[, "p_4plus"]
    )]

    # Remove model-matrix helper cols
    drop_cols <- intersect(
      c("bat_pos_f", "comp_tier_f", "log_eb_balls", "log_eb_surv_balls",
        "log_eb_rpb", "log_eb_bnd", "log_recent10_balls", "log_v4_exp_bat",
        "log_off_runs", "log_off_bnd"),
      names(bt)
    )
    if (length(drop_cols) > 0L) bt[, (drop_cols) := NULL]
    out_bat <- bt
  }

  if (!is.null(bowl_features) && nrow(bowl_features) > 0L && !is.null(model$bowling)) {
    bw <- data.table::copy(data.table::as.data.table(bowl_features))
    wm <- model$bowling

    if (!"v4_exp_bowl_balls" %in% names(bw)) bw[, v4_exp_bowl_balls := params$prior_overs_per_match * 6.0]
    if (!"has_v4_exp_bowl" %in% names(bw)) bw[, has_v4_exp_bowl := 0L]
    bw[, `:=`(
      style_f = factor(bowler_style_group, levels = c("pace", "spin", "unknown")),
      role_f = factor(bowling_role, levels = c("POWERPLAY", "MIDDLE", "DEATH", "ALL_PHASE")),
      comp_tier_f = factor(pmin(pmax(as.integer(comp_tier), 1L), 4L), levels = 1:4),
      log_eb_wpo = log(pmax(eb_wkts_per_over, 0.03)),
      log_eb_econ = log(pmax(eb_econ, 2.0)),
      v4_exp_bowl_overs = pmax(fifelse(is.finite(v4_exp_bowl_balls), as.numeric(v4_exp_bowl_balls), params$prior_overs_per_match * 6.0), 0.0) / 6.0
    )]

    bw[, pred_overs := pmin(
      pmax(.safe_predict_model(wm$fit_overs, bw, type = "response", fallback = params$prior_overs_per_match), 0.5),
      params$max_bowler_overs
    )]
    bw[, log_off_wkts := log(pmax(pred_overs * eb_wkts_per_over, 0.03))]
    bw[, log_off_rc := log(pmax(pred_overs * eb_econ, 0.5))]

    bw[, pred_wickets := pmin(
      pmax(.safe_predict_model(wm$fit_wickets, bw, type = "response", fallback = 1.0), 0.02),
      6.0
    )]
    bw[, pred_runs_conceded := pmin(
      pmax(.safe_predict_model(wm$fit_runs_conceded, bw, type = "response", fallback = 25.0), 1.0),
      params$max_bowler_overs * 18.0
    )]
    bw[, pred_economy := pred_runs_conceded / pmax(pred_overs, 0.5)]

    wp <- calc_prop_probabilities(
      bw$pred_wickets, size = wm$disp_wickets$size, thresholds = c(1L, 2L, 3L), pi0 = 0.0
    )
    bw[, `:=`(
      nb_k_wickets = wm$disp_wickets$size,
      nb_k_runs_conceded = wm$disp_runs_conceded$size,
      p_wickets_1plus = wp[, "p_1plus"],
      p_wickets_2plus = wp[, "p_2plus"],
      p_wickets_3plus = wp[, "p_3plus"]
    )]

    drop_cols <- intersect(
      c("style_f", "role_f", "comp_tier_f", "log_eb_wpo", "log_eb_econ",
        "log_off_wkts", "log_off_rc"),
      names(bw)
    )
    if (length(drop_cols) > 0L) bw[, (drop_cols) := NULL]
    out_bowl <- bw
  }

  list(batting = out_bat, bowling = out_bowl)
}


# ============================================================================
# BOTTOM-UP TEAM TOTAL FORECAST & TOP-DOWN HYBRID BLEND
# ============================================================================

#' Aggregate Named-XI Batter Forecasts into a Bottom-Up Team Total Projection
#'
#' Combines unconditional expected batter runs across a named XI (positions 1..11)
#' by multiplying each batter's conditional `pred_runs` by the pre-match probability
#' of getting a bat at that position (`p_bat`), plus expected extras (`1 + extras_rate`).
#' Because every named XI member is summed using strictly pre-match batting
#' probabilities rather than post-hoc realized batting appearances, this projection
#' has zero wicket-count leakage.
#'
#' @param xi_forecasts Data frame / `data.table` of predicted XI batters with columns:
#'   `match_id`, `innings`, `team`, `batting_position`, `pred_runs`, and optional
#'   `p_bat` (if absent, uses `bat_prob_by_pos` or format defaults).
#' @param format Character. `"t20"` or `"odi"`.
#' @param extras_rate Numeric fraction of batter runs added as extras (defaults
#'   to format prior from [default_player_forecast_params()]).
#' @param bat_prob_by_pos Optional numeric vector of length 11 giving `P(bats | pos)`
#'   for positions `1..11`.
#'
#' @return A `data.table` with one row per `(match_id, innings, team)` containing
#'   `n_xi`, `bottom_up_batter_runs`, `bottom_up_total`.
#' @export
predict_bottom_up_team_total <- function(xi_forecasts,
                                         format = c("t20", "odi"),
                                         extras_rate = NULL,
                                         bat_prob_by_pos = NULL) {
  format <- match.arg(format)
  params <- default_player_forecast_params(format)
  if (is.null(extras_rate)) extras_rate <- params$extras_rate
  if (is.null(bat_prob_by_pos)) bat_prob_by_pos <- params$pos_bat_prob

  dt <- data.table::copy(data.table::as.data.table(xi_forecasts))
  dt[, batting_position := pmin(pmax(as.integer(batting_position), 1L), 11L)]
  if (!"p_bat" %in% names(dt)) {
    dt[, p_bat := bat_prob_by_pos[batting_position]]
  }
  dt[, uncond_runs := pmax(as.numeric(pred_runs), 0.0) * pmin(pmax(as.numeric(p_bat), 0.0), 1.0)]

  dt[, .(
    n_xi = .N,
    bottom_up_batter_runs = sum(uncond_runs, na.rm = TRUE),
    bottom_up_total = sum(uncond_runs, na.rm = TRUE) * (1.0 + extras_rate)
  ), by = .(match_id, innings, team)]
}


#' Fit Optimal Hybrid Blend Between Bottom-Up XI and Top-Down Team Total Forecasts
#'
#' Fits an optimal convex blend `w * bottom_up_cal + (1 - w) * top_down` strictly
#' on training innings (with linear recalibration of the bottom-up sum to remove
#' systematic innings-cap bias).
#'
#' @param train_innings Data frame / `data.table` of training innings with columns
#'   `actual_total`, `bottom_up_total`, `top_down_total`.
#'
#' @return Named list with `bu_intercept`, `bu_slope`, `w_bottom_up`, and `n_train`.
#' @export
fit_team_total_hybrid <- function(train_innings) {
  dt <- data.table::as.data.table(train_innings)
  ok <- is.finite(dt$actual_total) & is.finite(dt$bottom_up_total) & is.finite(dt$top_down_total)
  dt <- dt[ok]
  if (nrow(dt) < 30L) {
    return(list(bu_intercept = 0.0, bu_slope = 1.0, w_bottom_up = 0.5, n_train = nrow(dt)))
  }

  # Calibrate bottom-up scale strictly on training set
  cal_fit <- stats::lm(actual_total ~ bottom_up_total, data = dt)
  co <- stats::coef(cal_fit)
  bu_int <- as.numeric(co[1L])
  bu_slp <- as.numeric(co[2L])
  bu_cal <- bu_int + bu_slp * dt$bottom_up_total

  # Constrained MSE-optimal convex weight w in [0, 1]
  diff_vec <- bu_cal - dt$top_down_total
  denom <- sum(diff_vec^2)
  w_opt <- if (denom > 1e-8) {
    sum((dt$actual_total - dt$top_down_total) * diff_vec) / denom
  } else {
    0.5
  }
  w_opt <- min(max(w_opt, 0.0), 1.0)

  list(
    bu_intercept = bu_int,
    bu_slope = bu_slp,
    w_bottom_up = as.numeric(w_opt),
    n_train = nrow(dt)
  )
}


#' Predict Hybrid Team Total from Bottom-Up XI and Top-Down Projections
#'
#' @param hybrid_fit Object returned by [fit_team_total_hybrid()].
#' @param bottom_up_total Numeric vector of raw bottom-up XI total forecasts.
#' @param top_down_total Numeric vector of top-down team total forecasts.
#'
#' @return Numeric vector of calibrated hybrid team total predictions.
#' @export
predict_team_total_hybrid <- function(hybrid_fit, bottom_up_total, top_down_total) {
  bu_cal <- hybrid_fit$bu_intercept + hybrid_fit$bu_slope * as.numeric(bottom_up_total)
  w <- hybrid_fit$w_bottom_up
  w * bu_cal + (1.0 - w) * as.numeric(top_down_total)
}


#' @export
print.bouncer_player_stat_forecaster <- function(x, ...) {
  cat(sprintf("<bouncer_player_stat_forecaster> format=%s", toupper(x$format)))
  if (!is.null(x$train_cutoff)) cat(sprintf(" train_cutoff=%s", as.character(x$train_cutoff)))
  cat("\n")
  if (!is.null(x$batting)) {
    cat(sprintf(
      "  Batting: n_train=%d | runs k=%.2f (pi0=%.3f) | boundaries k=%.2f\n",
      x$batting$n_train,
      x$batting$disp_runs_global$size,
      x$batting$disp_runs_global$pi0,
      x$batting$disp_boundaries$size
    ))
  }
  if (!is.null(x$bowling)) {
    cat(sprintf(
      "  Bowling: n_train=%d | wickets k=%.2f | runs_conceded k=%.2f\n",
      x$bowling$n_train,
      x$bowling$disp_wickets$size,
      x$bowling$disp_runs_conceded$size
    ))
  }
  invisible(x)
}

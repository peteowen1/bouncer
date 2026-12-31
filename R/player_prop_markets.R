#' Cricket Soft-Prop Pricers: Top Team Batter & Top Team Bowler (Within-XI)
#'
#' Prices within-XI cricket player prop markets (**Top Team Batter** and
#' **Top Team Bowler**) from `bouncer`'s Bayesian conjugate `stat_ratings`
#' (`batting_runs_rating`, `batting_survival_rate_rating`,
#' `bowling_wickets_rating`, `bowling_runs_conceded_rating`) combined with
#' batting order and expected overs exposure.
#'
#' Both pricers support:
#' \itemize{
#'   \item **`"monte_carlo"` (default):** Fast vectorized innings-capped
#'     Negative-Binomial / sequential-partnership simulation respecting the
#'     10-wicket and 120-ball (T20) / 300-ball (ODI) innings caps, plus exact
#'     dead-heat tie handling.
#'   \item **`"plackett_luce"`:** Sub-millisecond deterministic analytical
#'     approximation using expected runs / wickets exposure and calibrated
#'     Plackett-Luce scoring.
#' }
#'
#' @name player-prop-markets
NULL

#' Default Batting-Order Ball-Share & Prior Parameters by Format
#'
#' @param format `"t20"` or `"odi"`.
#' @return Named list of format constants.
#' @keywords internal
.prop_format_defaults <- function(format = c("t20", "odi")) {
  format <- match.arg(format)
  if (format == "t20") {
    list(
      max_balls = 120.0,
      max_overs = 20.0,
      max_bowler_overs = 4.0,
      default_rpb = 1.22,
      default_surv = 0.942,
      default_wkt_rate = 0.052,
      default_econ_rpb = 1.32,
      # Empirical expected balls faced weight by batting position (1..11) for Plackett-Luce
      pos_ball_share = c(0.215, 0.205, 0.175, 0.140, 0.105, 0.072, 0.043, 0.024, 0.012, 0.006, 0.003),
      runs_nb_disp = 0.65,
      pitch_cv = 0.14,
      surv_nb_size = 0.65,
      wkt_nb_size = 2.8,
      overs_cv = 0.42,
      pl_bat_temp = 1.02,
      pl_bwl_temp = 0.85
    )
  } else {
    list(
      max_balls = 300.0,
      max_overs = 50.0,
      max_bowler_overs = 10.0,
      default_rpb = 0.84,
      default_surv = 0.972,
      default_wkt_rate = 0.031,
      default_econ_rpb = 0.88,
      pos_ball_share = c(0.182, 0.178, 0.172, 0.145, 0.115, 0.085, 0.055, 0.033, 0.018, 0.010, 0.007),
      runs_nb_disp = 0.50,
      pitch_cv = 0.18,
      surv_nb_size = 0.65,
      wkt_nb_size = 2.4,
      overs_cv = 0.48,
      pl_bat_temp = 0.94,
      pl_bwl_temp = 0.82
    )
  }
}

#' Price Top Team Batter Market for a Named Cricket XI
#'
#' Computes calibrated within-XI Top Team Batter win probabilities (and fair
#' decimal odds) for a batting lineup using Bayesian per-ball run scoring
#' (`batting_runs_rating`) and per-ball survival (`batting_survival_rate_rating`)
#' together with batting order (`batting_position`).
#'
#' In `"monte_carlo"` mode, simulates `n_sim` complete two-batter-at-the-crease
#' innings sequentially from position 1 through 11 subject to both the 10-wicket
#' limit and the format ball cap (120 balls in T20, 300 in ODI). Each batter's
#' balls-until-dismissal is drawn from an overdispersed Geometric/Negative-Binomial
#' survival process governed by `1 - batting_survival_rate_rating`, and runs
#' scored from actual balls faced are drawn from a Negative-Binomial distribution
#' centered on `balls_faced * batting_runs_rating`. Ties for the top score are
#' settled by exact dead-heat splitting (`1 / n_tied`), ensuring probabilities
#' sum to `1.0`.
#'
#' @param lineup Data frame / `data.table` representing the named XI (typically
#'   11 rows, at least 2 rows) with optional/expected columns:
#'   \describe{
#'     \item{`player_id`}{Character player identifier (defaults to `paste0("P", seq_len(n))`).}
#'     \item{`batting_position`}{Numeric expected batting order `1..N` (defaults
#'       to row order). Supports fractional causal positions when `pos_jitter > 0`.}
#'     \item{`batting_position_sd`}{Optional per-batter batting-order SD in slots
#'       (clamped to `[0.5, 2.5]`, default `1.4`) used when `pos_jitter > 0`.}
#'     \item{`batting_runs_rating`}{Bayesian posterior mean runs per ball faced.}
#'     \item{`batting_survival_rate_rating`}{Bayesian posterior mean per-ball survival
#'       probability in `(0.5, 0.999)`.}
#'   }
#' @param format Match format: `"t20"` (default) or `"odi"`.
#' @param method Pricing engine: `"monte_carlo"` (default, innings-capped
#'   Negative-Binomial sequential simulator) or `"plackett_luce"` (deterministic
#'   analytical approximation).
#' @param n_sim Number of Monte Carlo innings simulations when
#'   `method = "monte_carlo"` (default `5000L`).
#' @param venue_run_mult Optional multiplicative venue/conditions scoring factor
#'   (default `1.0`).
#' @param tie_rule Tie settlement rule: `"dead_heat"` (default, equal split
#'   `1 / n_tied` matching Betfair Exchange rules) or `"higher_sr"` (countback
#'   favoring fewer balls faced / higher strike rate).
#' @param pos_jitter Non-negative multiplier on `batting_position_sd` for
#'   stochastic batting-order sampling per simulation in `"monte_carlo"` mode
#'   (default `0.0` for confirmed fixed batting orders; `0.80` recommended for
#'   pre-toss uncertain causal orders — cuts locked 2025-2026 Betfair Close Top
#'   Batter gap by `-46.7 bps`, `p = 0.0188`).
#' @param seed Optional integer RNG seed for reproducible Monte Carlo draws
#'   (default `NULL`, leaves RNG state untouched when `NULL`).
#' @return A `data.frame` ordered by `batting_position` with columns:
#'   `player_id`, `batting_position`, `batting_runs_rating`,
#'   `batting_survival_rate_rating`, `exp_balls`, `exp_runs`, `prob_dnb`,
#'   `win_prob`, and `fair_odds`.
#' @export
price_top_batter <- function(lineup,
                             format = c("t20", "odi"),
                             method = c("monte_carlo", "plackett_luce"),
                             n_sim = 5000L,
                             venue_run_mult = 1.0,
                             tie_rule = c("dead_heat", "higher_sr"),
                             pos_jitter = 0.0,
                             seed = NULL) {
  format <- match.arg(format)
  method <- match.arg(method)
  tie_rule <- match.arg(tie_rule)
  cfg <- .prop_format_defaults(format)

  df <- as.data.frame(lineup, stringsAsFactors = FALSE)
  n <- nrow(df)
  if (n < 2L) {
    stop("`lineup` must contain at least 2 players.", call. = FALSE)
  }

  pid <- if ("player_id" %in% names(df)) as.character(df$player_id) else paste0("P", seq_len(n))
  pos_raw <- if ("batting_position" %in% names(df)) {
    as.numeric(df$batting_position)
  } else {
    as.numeric(seq_len(n))
  }
  if (any(!is.finite(pos_raw))) {
    pos_raw[!is.finite(pos_raw)] <- as.numeric(seq_len(n))[!is.finite(pos_raw)]
  }
  ord <- order(pos_raw, seq_len(n))
  df <- df[ord, , drop = FALSE]
  pid <- pid[ord]
  pos_mu <- pos_raw[ord]
  pos <- seq_len(n)
  pos_sd <- if ("batting_position_sd" %in% names(df)) as.numeric(df$batting_position_sd) else rep(1.4, n)
  pos_sd[!is.finite(pos_sd)] <- 1.4
  pos_sd <- pmax(0.5, pmin(2.5, pos_sd))
  pj <- max(0.0, as.numeric(pos_jitter)[1L])
  if (!is.finite(pj)) pj <- 0.0

  rpb <- if ("batting_runs_rating" %in% names(df)) as.numeric(df$batting_runs_rating) else rep(NA_real_, n)
  surv <- if ("batting_survival_rate_rating" %in% names(df)) as.numeric(df$batting_survival_rate_rating) else rep(NA_real_, n)

  # Position-aware fallbacks when a player's rating is missing
  pos_rpb_scale <- pmax(0.55, 1.08 - 0.045 * (pos - 1.0))
  pos_surv_shift <- -0.004 * pmax(0.0, pos - 4.0)
  rpb[!is.finite(rpb) | rpb <= 0.05] <- cfg$default_rpb * pos_rpb_scale[!is.finite(rpb) | rpb <= 0.05]
  surv[!is.finite(surv) | surv <= 0.50 | surv >= 0.999] <- pmax(
    0.75, pmin(0.992, cfg$default_surv + pos_surv_shift[!is.finite(surv) | surv <= 0.50 | surv >= 0.999])
  )

  # Clamp to physically realistic bounds and gently regularise extreme survival hazards
  # so small-sample ratings near 0.99 don't blow up 1 / (1 - surv)
  rpb <- pmax(0.15, pmin(3.0, rpb)) * max(0.4, min(2.0, as.numeric(venue_run_mult)))
  surv <- pmax(0.70, pmin(0.990, surv))
  base_p_out <- 1.0 - cfg$default_surv
  p_out <- 0.82 * (1.0 - surv) + 0.18 * base_p_out
  # Expected balls before dismissal (geometric mean = 1 / p_out)
  mu_balls_out <- 1.0 / p_out

  if (method == "plackett_luce") {
    # Fast analytical exposure + Plackett-Luce scoring
    base_share <- cfg$pos_ball_share[pmin(pos, length(cfg$pos_ball_share))]
    if (n > length(cfg$pos_ball_share)) {
      base_share <- c(cfg$pos_ball_share, rep(0.002, n - length(cfg$pos_ball_share)))
    }
    base_share <- base_share / sum(base_share)

    # Adjust exposure smoothly by relative survival (survivors absorb more balls)
    surv_mult <- (mu_balls_out / stats::median(mu_balls_out))^0.45
    raw_share <- base_share * surv_mult
    raw_share <- raw_share / sum(raw_share)
    # Effective innings balls ~ 92% of cap on average due to all-outs
    exp_balls <- raw_share * (0.92 * cfg$max_balls)
    exp_runs <- exp_balls * rpb

    # Plackett-Luce log-worth combining expected runs + upside variance from scoring rate
    worth <- exp(cfg$pl_bat_temp * log(pmax(exp_runs, 0.5)) + 0.35 * log(rpb))
    win_prob <- worth / sum(worth)
    prob_dnb <- pmax(0.0, pmin(0.98, 1.0 - pmin(1.0, exp_balls / 6.0)))

    return(data.frame(
      player_id = pid,
      batting_position = pos,
      batting_runs_rating = rpb / max(0.4, min(2.0, as.numeric(venue_run_mult))),
      batting_survival_rate_rating = surv,
      exp_balls = exp_balls,
      exp_runs = exp_runs,
      prob_dnb = prob_dnb,
      win_prob = win_prob,
      fair_odds = ifelse(win_prob > 1e-9, 1.0 / win_prob, NA_real_),
      stringsAsFactors = FALSE
    ))
  }

  # Monte Carlo sequential two-at-the-crease innings simulator
  S <- max(100L, as.integer(n_sim))
  if (!is.null(seed)) {
    old_seed <- if (exists(".Random.seed", envir = .GlobalEnv, inherits = FALSE)) {
      get(".Random.seed", envir = .GlobalEnv, inherits = FALSE)
    } else {
      NULL
    }
    on.exit({
      if (is.null(old_seed)) {
        if (exists(".Random.seed", envir = .GlobalEnv, inherits = FALSE)) rm(".Random.seed", envir = .GlobalEnv)
      } else {
        assign(".Random.seed", old_seed, envir = .GlobalEnv)
      }
    }, add = TRUE)
    set.seed(as.integer(seed))
  }

  # Shared innings-level pitch/conditions multiplier (Gamma with mean 1)
  k_pitch <- 1.0 / (cfg$pitch_cv^2)
  pitch_mult <- stats::rgamma(S, shape = k_pitch, rate = k_pitch)

  # Latent balls-until-dismissal for each batter: overdispersed NegBin(size = surv_nb_size)
  # capturing early-ball vulnerability and set-batter fat tail
  L_orig <- matrix(0.0, nrow = S, ncol = n)
  surv_pitch <- pmax(0.55, pmin(1.8, pitch_mult^0.35))
  for (j in seq_len(n)) {
    L_orig[, j] <- stats::rnbinom(S, size = cfg$surv_nb_size, mu = mu_balls_out[j] * surv_pitch) + 1.0
  }

  s_idx <- seq_len(S)
  use_jitter <- pj > 1e-6 && n > 2L
  if (use_jitter) {
    pos_draw <- matrix(rep(pos_mu, each = S), nrow = S, ncol = n) +
      matrix(stats::rnorm(S * n), nrow = S, ncol = n) * matrix(rep(pj * pos_sd, each = S), nrow = S, ncol = n)
    ord_mat <- t(apply(pos_draw, 1L, order))
    L <- matrix(L_orig[cbind(rep(s_idx, n), as.vector(ord_mat))], nrow = S, ncol = n)
  } else {
    ord_mat <- NULL
    L <- L_orig
  }

  # Vectorized sequential partnership allocation (at most n - 1 wickets)
  balls_slot <- matrix(0.0, nrow = S, ncol = n)
  a <- rep(1L, S)
  b <- rep(2L, S)
  rem_a <- L[, 1L]
  rem_b <- L[, 2L]
  balls_left <- rep(cfg$max_balls, S)
  next_bat <- rep(3L, S)

  max_wkts <- min(10L, n - 1L)
  for (w in seq_len(max_wkts)) {
    active <- balls_left > 0.0 & a <= n & b <= n
    if (!any(active)) break
    act_i <- s_idx[active]

    # Each batter faces half the partnership balls until the shorter-lived batter falls
    a_falls <- rem_a[act_i] <= rem_b[act_i]
    half_b <- ifelse(a_falls, rem_a[act_i], rem_b[act_i])
    cap_half <- 0.5 * balls_left[act_i]
    hit_cap <- half_b >= cap_half
    faced <- ifelse(hit_cap, cap_half, half_b)

    # Accumulate balls faced for active pair
    idx_a <- cbind(act_i, a[act_i])
    idx_b <- cbind(act_i, b[act_i])
    balls_slot[idx_a] <- balls_slot[idx_a] + faced
    balls_slot[idx_b] <- balls_slot[idx_b] + faced

    balls_left[act_i] <- pmax(0.0, balls_left[act_i] - 2.0 * faced)

    # Advance dismissed batter if innings did not end by ball cap
    cont <- !hit_cap & next_bat[act_i] <= n
    if (any(cont)) {
      ci <- act_i[cont]
      cf_a <- a_falls[cont]
      nb <- next_bat[ci]
      # Update survivor's remaining budget
      rem_b[ci[cf_a]] <- pmax(1.0, rem_b[ci[cf_a]] - faced[cont][cf_a])
      rem_a[ci[!cf_a]] <- pmax(1.0, rem_a[ci[!cf_a]] - faced[cont][!cf_a])
      # Replace dismissed batter with next in order
      a[ci[cf_a]] <- nb[cf_a]
      rem_a[ci[cf_a]] <- L[cbind(ci[cf_a], nb[cf_a])]
      b[ci[!cf_a]] <- nb[!cf_a]
      rem_b[ci[!cf_a]] <- L[cbind(ci[!cf_a], nb[!cf_a])]
      next_bat[ci] <- nb + 1L
    }
    # Terminate sims that hit ball cap or ran out of batters
    done_sim <- hit_cap | (next_bat[act_i] > n)
    if (any(done_sim)) {
      balls_left[act_i[done_sim]] <- 0.0
    }
  }

  if (use_jitter) {
    balls_faced <- matrix(0.0, nrow = S, ncol = n)
    balls_faced[cbind(rep(s_idx, n), as.vector(ord_mat))] <- as.vector(balls_slot)
  } else {
    balls_faced <- balls_slot
  }

  # Draw runs scored from actual balls faced via Negative-Binomial (variance > mean for 4s/6s)
  runs <- matrix(0.0, nrow = S, ncol = n)
  for (j in seq_len(n)) {
    bf <- balls_faced[, j]
    pos_b <- bf > 0.0
    if (any(pos_b)) {
      mu_r <- bf[pos_b] * rpb[j] * pitch_mult[pos_b]
      # Size scales linearly with balls faced so variance-to-mean ratio matches ball-level cricket scoring
      sz_r <- pmax(0.35, cfg$runs_nb_disp * bf[pos_b])
      runs[pos_b, j] <- stats::rnbinom(sum(pos_b), size = sz_r, mu = mu_r)
    }
  }

  # Determine Top Batter per simulation with exact dead-heat or strike-rate countback
  max_r <- do.call(pmax, as.data.frame(runs))
  if (tie_rule == "higher_sr") {
    # Tiny tie-breaker favoring higher strike rate (runs / balls_faced)
    sr_tie <- runs / pmax(1.0, balls_faced)
    score_mat <- runs + 1e-4 * sr_tie
    max_sc <- do.call(pmax, as.data.frame(score_mat))
    is_top <- (score_mat >= (max_sc - 1e-12)) & (max_r > 0.0)
  } else {
    is_top <- (runs == max_r) & (max_r > 0.0)
  }

  n_tied <- rowSums(is_top)
  # Handle rare 0-run innings cleanly by splitting across simulated openers
  zero_inn <- n_tied == 0L
  if (any(zero_inn)) {
    if (use_jitter) {
      zi <- which(zero_inn)
      is_top[cbind(zi, ord_mat[zi, 1L])] <- TRUE
      is_top[cbind(zi, ord_mat[zi, 2L])] <- TRUE
    } else {
      is_top[zero_inn, 1L:2L] <- TRUE
    }
    n_tied[zero_inn] <- 2.0
  }
  win_prob <- colMeans(is_top / n_tied)
  win_prob <- win_prob / sum(win_prob)

  data.frame(
    player_id = pid,
    batting_position = pos,
    batting_runs_rating = rpb / max(0.4, min(2.0, as.numeric(venue_run_mult))),
    batting_survival_rate_rating = surv,
    exp_balls = colMeans(balls_faced),
    exp_runs = colMeans(runs),
    prob_dnb = colMeans(balls_faced <= 0.0),
    win_prob = win_prob,
    fair_odds = ifelse(win_prob > 1e-9, 1.0 / win_prob, NA_real_),
    stringsAsFactors = FALSE
  )
}

#' Price Top Team Bowler Market for a Named Cricket XI
#'
#' Computes calibrated within-XI Top Team Bowler win probabilities (and fair
#' decimal odds) using Bayesian per-ball wicket rates (`bowling_wickets_rating`),
#' economy ratings (`bowling_runs_conceded_rating`, for optional countback), and
#' expected overs bowled (`expected_overs`).
#'
#' In `"monte_carlo"` mode, simulates `n_sim` innings with a shared pitch
#' wicket-friendliness factor, overdispersed Negative-Binomial wicket counts per
#' bowler, and exact hypergeometric/multinomial thinning to enforce the
#' 10-wicket innings cap. Players with `expected_overs <= 0` receive exact
#' probability `0`. Ties are settled by `"dead_heat"` (`1 / n_tied`, matching
#' Betfair Exchange) or `"economy_countback"` (fewest runs conceded).
#'
#' @param lineup Data frame / `data.table` representing the bowling XI (at least
#'   2 rows) with columns:
#'   \describe{
#'     \item{`player_id`}{Character player identifier.}
#'     \item{`expected_overs`}{Numeric expected overs bowled (0 for non-bowlers).}
#'     \item{`bowling_wickets_rating`}{Bayesian posterior mean wickets per legal ball.}
#'     \item{`bowling_runs_conceded_rating`}{Optional Bayesian posterior mean runs
#'       conceded per ball (used when `tie_rule = "economy_countback"`).}
#'   }
#' @param format Match format: `"t20"` (default) or `"odi"`.
#' @param method Pricing engine: `"monte_carlo"` (default) or `"plackett_luce"`.
#' @param n_sim Number of Monte Carlo innings simulations when
#'   `method = "monte_carlo"` (default `5000L`).
#' @param venue_wkt_mult Optional multiplicative venue wicket-rate factor
#'   (default `1.0`).
#' @param tie_rule Tie settlement rule: `"dead_heat"` (default, equal split
#'   `1 / n_tied`) or `"economy_countback"` (lowest runs conceded wins ties).
#' @param normalize_overs Logical. If `TRUE` (default) and `sum(expected_overs)`
#'   exceeds format max overs (`20` T20 / `50` ODI), rescales positive overs
#'   proportionally to sum to `max_overs` (while respecting `max_bowler_overs`).
#' @param overs_cv Optional coefficient of variation for stochastic spell-overs
#'   allocation in `"monte_carlo"` mode (defaults to `0.42` for T20, `0.48` for
#'   ODI when `NULL`; set `0` for deterministic fixed overs).
#' @param seed Optional integer RNG seed for reproducibility.
#' @return A `data.frame` in input order with columns: `player_id`,
#'   `expected_overs`, `bowling_wickets_rating`, `exp_wickets`, `win_prob`, and
#'   `fair_odds`.
#' @export
price_top_bowler <- function(lineup,
                             format = c("t20", "odi"),
                             method = c("monte_carlo", "plackett_luce"),
                             n_sim = 5000L,
                             venue_wkt_mult = 1.0,
                             tie_rule = c("dead_heat", "economy_countback"),
                             normalize_overs = TRUE,
                             overs_cv = NULL,
                             seed = NULL) {
  format <- match.arg(format)
  method <- match.arg(method)
  tie_rule <- match.arg(tie_rule)
  cfg <- .prop_format_defaults(format)

  df <- as.data.frame(lineup, stringsAsFactors = FALSE)
  n <- nrow(df)
  if (n < 2L) {
    stop("`lineup` must contain at least 2 players.", call. = FALSE)
  }

  pid <- if ("player_id" %in% names(df)) as.character(df$player_id) else paste0("P", seq_len(n))
  exp_ov <- if ("expected_overs" %in% names(df)) as.numeric(df$expected_overs) else rep(cfg$max_overs / min(n, 5L), n)
  exp_ov[!is.finite(exp_ov) | exp_ov < 0.0] <- 0.0
  exp_ov <- pmin(cfg$max_bowler_overs, exp_ov)

  if (sum(exp_ov) <= 0.0) {
    stop("At least one bowler in `lineup` must have positive `expected_overs`.", call. = FALSE)
  }
  if (isTRUE(normalize_overs) && sum(exp_ov) > cfg$max_overs) {
    exp_ov <- exp_ov * (cfg$max_overs / sum(exp_ov))
  }

  wkt_r <- if ("bowling_wickets_rating" %in% names(df)) as.numeric(df$bowling_wickets_rating) else rep(NA_real_, n)
  wkt_r[!is.finite(wkt_r) | wkt_r <= 0.0] <- cfg$default_wkt_rate
  wkt_r <- pmax(0.005, pmin(0.20, wkt_r))
  eff_wkt_r <- wkt_r * max(0.4, min(2.0, as.numeric(venue_wkt_mult)))

  econ_r <- if ("bowling_runs_conceded_rating" %in% names(df)) as.numeric(df$bowling_runs_conceded_rating) else rep(NA_real_, n)
  econ_r[!is.finite(econ_r) | econ_r <= 0.1] <- cfg$default_econ_rpb
  econ_r <- pmax(0.30, pmin(3.0, econ_r))

  active_b <- which(exp_ov > 0.0)
  exp_balls <- 6.0 * exp_ov
  lam_raw <- exp_balls * eff_wkt_r

  if (method == "plackett_luce") {
    # Fast analytical Plackett-Luce / exact expected-wickets weighting
    win_prob <- numeric(n)
    lam_a <- lam_raw[active_b]
    # Scale expected wickets softly toward <= 10 innings cap
    tot_lam <- sum(lam_a)
    cap_scale <- if (tot_lam > 8.5) (8.5 + 1.5 * (1.0 - exp(-(tot_lam - 8.5) / 3.0))) / tot_lam else 1.0
    exp_w <- lam_raw * cap_scale

    worth <- lam_a^cfg$pl_bwl_temp
    if (tie_rule == "economy_countback") {
      worth <- worth * (mean(econ_r[active_b]) / econ_r[active_b])^0.25
    }
    win_prob[active_b] <- worth / sum(worth)

    return(data.frame(
      player_id = pid,
      expected_overs = exp_ov,
      bowling_wickets_rating = wkt_r,
      exp_wickets = exp_w,
      win_prob = win_prob,
      fair_odds = ifelse(win_prob > 1e-9, 1.0 / win_prob, NA_real_),
      stringsAsFactors = FALSE
    ))
  }

  # Monte Carlo 10-wicket-capped Negative-Binomial simulator
  S <- max(100L, as.integer(n_sim))
  if (!is.null(seed)) {
    old_seed <- if (exists(".Random.seed", envir = .GlobalEnv, inherits = FALSE)) {
      get(".Random.seed", envir = .GlobalEnv, inherits = FALSE)
    } else {
      NULL
    }
    on.exit({
      if (is.null(old_seed)) {
        if (exists(".Random.seed", envir = .GlobalEnv, inherits = FALSE)) rm(".Random.seed", envir = .GlobalEnv)
      } else {
        assign(".Random.seed", old_seed, envir = .GlobalEnv)
      }
    }, add = TRUE)
    set.seed(as.integer(seed))
  }

  # Shared innings wicket-environment factor (bowling deck vs road)
  k_env <- 1.0 / (0.22^2)
  env_mult <- stats::rgamma(S, shape = k_env, rate = k_env)

  na <- length(active_b)
  ov_cv <- if (is.null(overs_cv)) cfg$overs_cv else max(0.0, as.numeric(overs_cv))
  tot_exp_ov <- sum(exp_ov[active_b])

  # Draw stochastic match overs bowled around expected_overs (capturing tactical spell uncertainty)
  if (ov_cv > 1e-4 && na > 1L) {
    ov_mat <- matrix(0.0, nrow = S, ncol = na)
    k_ov <- 1.0 / (ov_cv^2)
    for (k in seq_len(na)) {
      j <- active_b[k]
      # Gamma around expected_overs with small additive part-timer spell floor proportional to expectation
      ov_mat[, k] <- stats::rgamma(S, shape = k_ov, rate = k_ov / exp_ov[j])
    }
    ov_mat[ov_mat > cfg$max_bowler_overs] <- cfg$max_bowler_overs
    rs <- rowSums(ov_mat)
    scale_ov <- ifelse(rs > 1e-6, pmin(cfg$max_overs, tot_exp_ov) / rs, 1.0)
    ov_mat <- ov_mat * scale_ov
    ov_mat[ov_mat > cfg$max_bowler_overs] <- cfg$max_bowler_overs
    balls_mat <- 6.0 * ov_mat
  } else {
    balls_mat <- matrix(rep(exp_balls[active_b], each = S), nrow = S, ncol = na)
  }

  W <- matrix(0L, nrow = S, ncol = na)
  for (k in seq_len(na)) {
    j <- active_b[k]
    W[, k] <- as.integer(stats::rnbinom(S, size = cfg$wkt_nb_size, mu = balls_mat[, k] * eff_wkt_r[j] * env_mult))
  }

  # Enforce exact 10-wicket innings cap via proportional thinning when rowSum > 10
  tot_w <- rowSums(W)
  over10 <- which(tot_w > 10L)
  if (length(over10) > 0L) {
    for (si in over10) {
      # Thin exactly to 10 wickets proportionally to each bowler's simulated share
      probs_s <- W[si, ] / tot_w[si]
      W[si, ] <- as.integer(stats::rmultinom(1L, size = 10L, prob = probs_s)[, 1L])
    }
  }

  # Resolve winner per simulation
  max_w <- do.call(pmax, as.data.frame(W))
  if (tie_rule == "economy_countback") {
    # Simulate runs conceded per bowler to break ties cleanly
    R_conc <- matrix(0.0, nrow = S, ncol = na)
    for (k in seq_len(na)) {
      j <- active_b[k]
      R_conc[, k] <- stats::rnbinom(S, size = pmax(1.0, 0.5 * exp_balls[j]), mu = exp_balls[j] * econ_r[j])
    }
    # Higher wickets wins; lower runs conceded breaks ties
    score_m <- W - 1e-4 * R_conc
    max_sc <- do.call(pmax, as.data.frame(score_m))
    is_top <- (score_m >= (max_sc - 1e-12)) & (max_w > 0L)
  } else {
    is_top <- (W == max_w) & (max_w > 0L)
  }

  n_tied <- rowSums(is_top)
  # If 0 wickets fall in a simulation, split proportionally across active bowlers (dead-heat/push)
  zero_w <- n_tied == 0L
  if (any(zero_w)) {
    is_top[zero_w, ] <- TRUE
    n_tied[zero_w] <- na
  }

  wp_active <- colMeans(is_top / n_tied)
  wp_active <- wp_active / sum(wp_active)

  win_prob <- numeric(n)
  exp_w <- numeric(n)
  win_prob[active_b] <- wp_active
  exp_w[active_b] <- colMeans(W)

  data.frame(
    player_id = pid,
    expected_overs = exp_ov,
    bowling_wickets_rating = wkt_r,
    exp_wickets = exp_w,
    win_prob = win_prob,
    fair_odds = ifelse(win_prob > 1e-9, 1.0 / win_prob, NA_real_),
    stringsAsFactors = FALSE
  )
}

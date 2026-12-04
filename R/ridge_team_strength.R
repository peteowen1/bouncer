#' Two-Horizon Matrix-Free Ridge Bradley-Terry & Epistemic Uncertainty for Cricket
#'
#' Ports the cross-verse Model v6 Ridge solver (`C:/dev/MODELING-PLAYBOOK.md`) to
#' cricket: fits time-decayed L2-regularized logistic Bradley-Terry ratings with
#' explicit home advantage, tier-informed priors (separating Full Members,
#' Associates, and franchise clubs), fast-vs-slow form decomposition, and exact
#' diagonal-Hessian posterior variance (`rating_var`) for epistemic tempering.
#'
#' @name ridge-team-strength
NULL

#' Solve weighted Ridge logistic IRLS via matrix-free Jacobi-PCG
#' @keywords internal
.cricket_irls_pcg <- function(X, y, w, lam, mu0, max_iter = 6L, cg_max = 60L, tol = 1e-6, theta_init = NULL) {
  n_p <- ncol(X)
  Xt <- Matrix::t(X)
  Xt_sq <- Xt * Xt
  theta <- if (is.null(theta_init)) as.numeric(mu0) else as.numeric(theta_init)

  for (iter in seq_len(max_iter)) {
    eta <- pmin(20, pmax(-20, as.numeric(X %*% theta)))
    p <- stats::plogis(eta)
    W <- w * pmax(1e-4, p * (1 - p))
    grad <- as.numeric(Xt %*% (w * (y - p))) - lam * (theta - mu0)

    diag_H <- as.numeric(Xt_sq %*% W) + lam
    d_inv <- 1 / pmax(diag_H, 1e-12)

    step <- numeric(n_p)
    r <- grad
    z <- d_inv * r
    p_cg <- z
    rz <- sum(r * z)
    if (is.finite(rz) && rz > 1e-20) {
      for (cg_it in seq_len(cg_max)) {
        Ap <- as.numeric(Xt %*% (W * as.numeric(X %*% p_cg))) + lam * p_cg
        denom <- sum(p_cg * Ap)
        if (!is.finite(denom) || denom <= 1e-20) break
        alpha <- rz / denom
        step <- step + alpha * p_cg
        r <- r - alpha * Ap
        if (max(abs(r)) < tol) break
        z <- d_inv * r
        rz_new <- sum(r * z)
        if (!is.finite(rz_new) || rz_new <= 1e-20) break
        p_cg <- z + (rz_new / rz) * p_cg
        rz <- rz_new
      }
    }
    theta <- theta + step
    if (max(abs(step)) < 1e-5) break
  }

  eta <- pmin(20, pmax(-20, as.numeric(X %*% theta)))
  p <- stats::plogis(eta)
  W <- w * pmax(1e-4, p * (1 - p))
  diag_H <- as.numeric(Xt_sq %*% W) + lam
  list(theta = theta, diag_var = 1 / pmax(diag_H, 1e-12))
}

#' Fit Two-Horizon Matrix-Free Ridge Bradley-Terry Team Strength Ratings
#'
#' Strictly zero-leakage (`match_date <= as_of_date`). Uses two-horizon decay
#' (`w_fast * 2^(-dt/hl_fast) + (1-w_fast) * 2^(-dt/hl_slow)`) plus explicit
#' home-advantage estimation (`home_side in {-1, 0, +1}`) and diagonal-Hessian
#' epistemic variance (`bt_var`).
#'
#' @param matches Data frame with `match_date`, `team1_id`, `team2_id`,
#'   `team1_wins` (1/0, or 0.5 for draw/tie), optional `home_side` (-1/0/+1),
#'   and optional `margin_share` in `[0, 1]` to blend with binary win.
#' @param as_of_date Strict cutoff date (`match_date <= as_of_date`).
#' @param hl_fast Fast form half-life in days (default `120`).
#' @param hl_slow Slow structural half-life in days (default `540`).
#' @param w_fast Weight on fast kernel (default `0.45`).
#' @param lambda L2 regularization strength (default `5.0`).
#' @param window_days Lookback horizon in days (default `1825`, 5 years).
#' @param tier_priors Optional named numeric vector mapping `team_id` (or
#'   sub-patterns when `tier_prior_vec` is supplied) to prior log-odds means
#'   `mu0` (e.g. Full Member = `+0.45`, Associate = `-0.45`, Club = `0.0`).
#'   Eliminates cross-tier shrinkage distortion when thin Associates meet Full Members.
#' @param prev_fit Optional previous `fit_cricket_ridge_bt()` result to
#'   warm-start IRLS-PCG (~3-4x faster on expanding snapshots).
#' @return A list with `ratings` (data.frame: `team_id`, `bt_theta`, `bt_var`,
#'   `bt_fast_delta`, `eff_matches`), `home_adv`, `as_of_date`, `lambda`.
#' @export
fit_cricket_ridge_bt <- function(matches,
                                 as_of_date = NULL,
                                 hl_fast = 120,
                                 hl_slow = 540,
                                 w_fast = 0.45,
                                 lambda = 5.0,
                                 window_days = 1825,
                                 tier_priors = NULL,
                                 prev_fit = NULL) {
  d <- as.data.frame(matches)
  d$match_date <- as.Date(d$match_date)
  if (is.null(as_of_date)) as_of_date <- max(d$match_date, na.rm = TRUE)
  as_of_date <- as.Date(as_of_date)

  keep <- !is.na(d$match_date) & d$match_date <= as_of_date &
    d$match_date >= (as_of_date - window_days) &
    !is.na(d$team1_id) & !is.na(d$team2_id) &
    d$team1_id != d$team2_id & !is.na(d$team1_wins)
  d <- d[keep, , drop = FALSE]
  n_m <- nrow(d)
  if (n_m == 0L) {
    return(list(ratings = data.frame(), home_adv = 0.15, as_of_date = as_of_date, lambda = lambda))
  }

  teams <- sort(unique(c(as.character(d$team1_id), as.character(d$team2_id))))
  n_t <- length(teams)
  i1 <- match(as.character(d$team1_id), teams)
  i2 <- match(as.character(d$team2_id), teams)

  days_ago <- pmax(0, as.numeric(as_of_date - d$match_date))
  w <- w_fast * 0.5^(days_ago / hl_fast) + (1 - w_fast) * 0.5^(days_ago / hl_slow)
  y <- as.numeric(d$team1_wins)
  if ("margin_share" %in% names(d)) {
    ok_ms <- is.finite(d$margin_share)
    y[ok_ms] <- 0.65 * y[ok_ms] + 0.35 * d$margin_share[ok_ms]
  }
  hs <- if ("home_side" %in% names(d)) {
    ifelse(is.finite(d$home_side), as.numeric(d$home_side), 0.0)
  } else {
    rep(0.0, n_m)
  }

  # Columns: 1..n_t team strengths, n_t + 1 = home advantage
  r_idx <- seq_len(n_m)
  X <- Matrix::sparseMatrix(
    i = c(r_idx, r_idx, r_idx),
    j = c(i1, i2, rep(n_t + 1L, n_m)),
    x = c(rep(1.0, n_m), rep(-1.0, n_m), hs),
    dims = c(n_m, n_t + 1L)
  )

  lam <- c(rep(lambda, n_t), 1.0)
  mu0_teams <- rep(0.0, n_t)
  if (!is.null(tier_priors) && length(tier_priors) > 0L) {
    m_pr <- match(teams, names(tier_priors))
    ok_pr <- !is.na(m_pr) & is.finite(tier_priors[m_pr])
    if (any(ok_pr)) mu0_teams[ok_pr] <- as.numeric(tier_priors[m_pr[ok_pr]])
  }
  mu0 <- c(mu0_teams, 0.15)

  theta_init <- NULL
  if (!is.null(prev_fit) && is.data.frame(prev_fit$ratings) && nrow(prev_fit$ratings) > 0L) {
    theta_init <- mu0
    m_tm <- match(teams, prev_fit$ratings$team_id)
    ok_tm <- !is.na(m_tm)
    if (any(ok_tm)) theta_init[which(ok_tm)] <- prev_fit$ratings$bt_theta[m_tm[ok_tm]]
    if (is.finite(prev_fit$home_adv)) theta_init[n_t + 1L] <- prev_fit$home_adv
  }

  fit <- .cricket_irls_pcg(
    X, y, w, lam, mu0,
    max_iter = if (is.null(theta_init)) 6L else 4L,
    cg_max = if (is.null(theta_init)) 60L else 30L,
    theta_init = theta_init
  )

  # Fast-only (hl=60d) momentum delta anchored to two-horizon solution
  w_f <- 0.5^(days_ago / 60)
  fit_f <- .cricket_irls_pcg(X, y, w_f, lam * 1.3, fit$theta, max_iter = 3L, cg_max = 25L, theta_init = fit$theta)

  eff_m <- as.numeric(rowsum(c(w, w), c(i1, i2), reorder = FALSE)[as.character(seq_len(n_t)), 1])
  eff_m[is.na(eff_m)] <- 0

  list(
    ratings = data.frame(
      team_id = teams,
      bt_theta = fit$theta[seq_len(n_t)],
      bt_var = fit$diag_var[seq_len(n_t)],
      bt_fast_delta = fit_f$theta[seq_len(n_t)] - fit$theta[seq_len(n_t)],
      eff_matches = eff_m,
      stringsAsFactors = FALSE
    ),
    home_adv = fit$theta[n_t + 1L],
    as_of_date = as_of_date,
    lambda = lambda
  )
}

#' Predict cricket win probability with epistemic & match-day variance tempering
#'
#' Uses exact probit-logistic variance scaling (`1 / sqrt(1 + pi^2/8 * var_tot)`)
#' to integrate latent team-strength uncertainty (`bt_var_1 + bt_var_2`) and
#' format-specific match-day form variance (`sigma_form^2`).
#'
#' @param eta_diff Expected log-odds advantage for Team 1.
#' @param var_1,var_2 Epistemic variances for Team 1 and Team 2.
#' @param sigma_form Correlated match-day form SD on logit scale.
#' @param ep_scale Multiplier on epistemic variance (default `1.0`).
#' @return Numeric vector of tempered win probabilities in `(0, 1)`.
#' @export
predict_cricket_tempered <- function(eta_diff,
                                     var_1 = 0,
                                     var_2 = 0,
                                     sigma_form = 0.0,
                                     ep_scale = 1.0) {
  v_tot <- (ep_scale^2) * pmax(0, var_1 + var_2) + sigma_form^2
  denom <- sqrt(1 + (pi^2 / 8) * v_tot)
  stats::plogis(eta_diff / denom)
}

#' Joint Opponent-Adjusted Batting/Bowling Poisson Ridge for Cricket
#'
#' Implements the strictly OOS-validated Joint Bat/Bowl/Venue/League Poisson
#' Ridge team rating model (`bat_runs`, `bowl_runs`, `bat_wkts`, `bowl_wkts`)
#' with:
#' \itemize{
#'   \item **Strict `positive = good` sign convention** across all four axes:
#'     `bat_runs > 0` (scores faster), `bowl_runs > 0` (concedes fewer runs),
#'     `bat_wkts > 0` (loses fewer wickets per ball), and `bowl_wkts > 0`
#'     (takes more wickets per ball).
#'   \item **Smooth continuous 2-parameter DLS resource curve** with zero hard
#'     thresholds (`cricket_dls_resource_used()`), handling all-out innings and
#'     early chases continuously.
#'   \item **Fast sparse-Cholesky Newton-IRLS** (`Matrix::crossprod(Xs)` on
#'     symmetric `dsCMatrix`) fitting both run-rate and wicket-rate GLMs with
#'     separate International vs Club L2 regularisation and exact
#'     diagonal-Hessian posterior variances (`var_bat_r`, `var_bowl_r`,
#'     `var_bat_w`, `var_bowl_w`) for epistemic tempering (`dr_t`, `dw_t`).
#' }
#'
#' @name joint-bat-bowl-ridge
NULL


# ============================================================================
# INTERNAL CONSTANTS & HELPERS
# ============================================================================

.JBB_FULL_MEMBERS <- c(
  "Afghanistan", "Australia", "Bangladesh", "England", "India",
  "Ireland", "New Zealand", "Pakistan", "South Africa",
  "Sri Lanka", "West Indies", "Zimbabwe"
)

# Smooth continuous 2-param DLS parameters fitted strictly on <= 2023 1st innings
.JBB_DLS_PARAMS <- list(
  t20 = list(o_max = 20.0, b_max = 120.0, gamma = 1.5735, b0 = 0.05567),
  odi = list(o_max = 50.0, b_max = 300.0, gamma = 1.3692, b0 = 0.04251)
)

.JBB_ALWAYS_COUNTRY_ALIASES <- c(
  "u.a.e."          = "United Arab Emirates",
  "uae"             = "United Arab Emirates",
  "u.s.a."          = "United States of America",
  "usa"             = "United States of America",
  "p.n.g."          = "Papua New Guinea",
  "png"             = "Papua New Guinea",
  "czech rep."      = "Czech Republic",
  "turks and c."    = "Turks and Caicos Island",
  "hong kong china" = "Hong Kong"
)

.JBB_WOMEN_PREFIX_ALIASES <- c(
  "afg" = "Afghanistan",
  "arg" = "Argentina",
  "aus" = "Australia",
  "aut" = "Austria",
  "ban" = "Bangladesh",
  "bel" = "Belgium",
  "bhr" = "Bahrain",
  "bot" = "Botswana",
  "bul" = "Bulgaria",
  "cam" = "Cambodia",
  "can" = "Canada",
  "cmr" = "Cameroon",
  "cok" = "Cook Islands",
  "cro" = "Croatia",
  "cze" = "Czech Republic",
  "dnk" = "Denmark",
  "eng" = "England",
  "est" = "Estonia",
  "fin" = "Finland",
  "ger" = "Germany",
  "gib" = "Gibraltar",
  "gue" = "Guernsey",
  "hk"  = "Hong Kong",
  "hkg" = "Hong Kong",
  "idn" = "Indonesia",
  "ind" = "India",
  "iom" = "Isle of Man",
  "ire" = "Ireland",
  "ita" = "Italy",
  "jpn" = "Japan",
  "ken" = "Kenya",
  "ksa" = "Saudi Arabia",
  "kuw" = "Kuwait",
  "les" = "Lesotho",
  "lux" = "Luxembourg",
  "mas" = "Malaysia",
  "mng" = "Mongolia",
  "moz" = "Mozambique",
  "mya" = "Myanmar",
  "nam" = "Namibia",
  "ned" = "Netherlands",
  "nep" = "Nepal",
  "nga" = "Nigeria",
  "nl"  = "Netherlands",
  "nz"  = "New Zealand",
  "oma" = "Oman",
  "pak" = "Pakistan",
  "phi" = "Philippines",
  "png" = "Papua New Guinea",
  "por" = "Portugal",
  "qat" = "Qatar",
  "rou" = "Romania",
  "rwa" = "Rwanda",
  "sa"  = "South Africa",
  "sco" = "Scotland",
  "sgp" = "Singapore",
  "sk"  = "South Korea",
  "sl"  = "Sri Lanka",
  "sle" = "Sierra Leone",
  "sui" = "Switzerland",
  "tan" = "Tanzania",
  "tha" = "Thailand",
  "uae" = "United Arab Emirates",
  "uga" = "Uganda",
  "usa" = "United States of America",
  "van" = "Vanuatu",
  "wi"  = "West Indies",
  "zim" = "Zimbabwe"
)

# Internal: strip trailing Women/Women's qualifier for gender-keyed JBB identities
.jbb_strip_women_suffix <- function(x) {
  s <- as.character(x)
  s <- trimws(sub("\\s+women('s)?$", "", s, ignore.case = TRUE))
  s <- trimws(sub("\\s*\\(women\\)$", "", s, ignore.case = TRUE))
  s
}


#' Normalize Cricinfo/Cricsheet Cricket Team Name Aliases
#'
#' Resolves Cricinfo abbreviation splits (such as `"SA Women"` ->
#' `"South Africa Women"`, `"ENG Women"` -> `"England Women"`, `"NL Women"` ->
#' `"Netherlands Women"`, `"U.A.E."` -> `"United Arab Emirates"`, and all 68
#' ICC country codes) to canonical full team names so joint team strength
#' models never fragment a single team's innings history across multiple keys.
#'
#' @param team_name Character vector of team names.
#' @return Character vector of canonicalized team names (preserving `NA`).
#' @export
normalize_cricket_team_alias <- function(team_name) {
  if (length(team_name) == 0L) return(character(0L))
  out <- as.character(team_name)
  valid <- !is.na(out)
  if (!any(valid)) return(out)

  u <- unique(out[valid])
  s <- trimws(gsub("\\s+", " ", u))
  has_women <- grepl("\\s+women('s)?$", s, ignore.case = TRUE)
  base_nm <- ifelse(has_women, trimws(sub("\\s+women('s)?$", "", s, ignore.case = TRUE)), s)
  base_low <- tolower(base_nm)

  hit_always <- base_low %in% names(.JBB_ALWAYS_COUNTRY_ALIASES)
  if (any(hit_always)) {
    base_nm[hit_always] <- unname(.JBB_ALWAYS_COUNTRY_ALIASES[base_low[hit_always]])
  }

  is_all_caps_code <- nzchar(base_nm) & (base_nm == toupper(base_nm)) & grepl("^[A-Z]{2,4}$", base_nm)
  hit_w <- (has_women | is_all_caps_code) & !hit_always & (base_low %in% names(.JBB_WOMEN_PREFIX_ALIASES))
  if (any(hit_w)) {
    base_nm[hit_w] <- unname(.JBB_WOMEN_PREFIX_ALIASES[base_low[hit_w]])
  }

  u_res <- ifelse(has_women, paste0(base_nm, " Women"), base_nm)
  out[valid] <- u_res[match(out[valid], u)]
  out
}


# Internal: ICC Full Member check
.jbb_is_full_member <- function(team_name) {
  tn <- normalize_cricket_team_alias(team_name)
  base_nm <- trimws(sub("\\s+women$", "", tn, ignore.case = TRUE))
  (!is.na(tn)) & ((tn %in% .JBB_FULL_MEMBERS) | (base_nm %in% .JBB_FULL_MEMBERS))
}


# Internal: normalize team_type to international vs club
.jbb_normalize_team_type <- function(team_type) {
  tt <- tolower(trimws(as.character(team_type)))
  ifelse(!is.na(tt) & tt == "international", "international", "club")
}


# Internal: clean league key
.jbb_clean_league_key <- function(gender, team_type, event_name) {
  g <- tolower(trimws(as.character(gender)))
  g[is.na(g) | !nzchar(g)] <- "male"
  tt <- .jbb_normalize_team_type(team_type)
  ev <- as.character(event_name)
  ev[is.na(ev)] <- ""
  u_ev <- unique(ev)
  # Strip season years like 2024, 2024/25, 2024-25 and gender qualifiers on unique strings only
  u_cl <- gsub("\\b(19|20)[0-9]{2}([/\\-][0-9]{2,4})?\\b", "", u_ev, perl = TRUE)
  u_cl <- gsub("\\b(men'?s?|women'?s?)\\b", "", u_cl, ignore.case = TRUE, perl = TRUE)
  u_cl <- gsub("\\s+", " ", u_cl)
  u_cl <- gsub("^[\\s\\-_,]+|[\\s\\-_,]+$", "", u_cl, perl = TRUE)
  u_cl[!nzchar(u_cl)] <- "other_club"
  u_cl <- tolower(u_cl)
  ev_clean <- u_cl[match(ev, u_ev)]
  ifelse(tt == "international", paste0(g, "|international"), paste0(g, "|club|", ev_clean))
}


# Internal: smooth DLS remaining resource fraction
.jbb_dls_remaining_frac <- function(u_overs, w_rem, params) {
  u <- pmax(0.0, as.numeric(u_overs))
  wr <- pmin(10.0, pmax(0.0, as.numeric(w_rem)))
  z <- (wr / 10.0)^params$gamma
  den <- 1.0 - exp(-params$b0 * params$o_max)
  out <- numeric(length(u))
  pos <- is.finite(u) & is.finite(wr) & (wr > 0.0) & (u > 0.0)
  if (any(pos)) {
    out[pos] <- z[pos] * (1.0 - exp(-params$b0 * u[pos] / pmax(z[pos], 1e-8))) / den
  }
  pmin(1.0, pmax(0.0, out))
}


#' Smooth Continuous 2-Parameter DLS Resource Used
#'
#' Computes the smooth, strictly monotonic Duckworth-Lewis-Stern (DLS) innings
#' resource fraction used in `[0, 1]` using a 2-parameter continuous curve
#' fitted strictly on `<= 2023` 1st innings (`T20: gamma = 1.5735, b0 = 0.05567`;
#' `ODI: gamma = 1.3692, b0 = 0.04251`) with zero hard thresholds:
#' \itemize{
#'   \item `balls = 0, wickets = 0` maps smoothly to `0.0`.
#'   \item All-out innings (`wickets >= 10`) consume the full starting resource
#'     (`1.0` for a full-length innings).
#'   \item Completed overs (`balls >= 6 * scheduled_overs`) consume the full
#'     starting resource (`1.0` for a full-length innings).
#'   \item Early chases (`wickets < 10`, `balls < max`) interpolate smoothly in
#'     both balls faced and wickets lost.
#' }
#'
#' @param balls Numeric vector of legal balls faced.
#' @param wickets Numeric vector of wickets lost (`0` to `10`).
#' @param format Character. Either `"t20"` or `"odi"`.
#' @param scheduled_overs Optional numeric vector of scheduled overs for the
#'   innings (e.g. rain-reduced `target_overs` or `overs_per_innings`). Defaults
#'   to the full format maximum (`20` for T20, `50` for ODI).
#' @return Numeric vector of smooth resource fractions used in `[0, 1]` (`NA`
#'   where `balls` or `wickets` is `NA`).
#' @export
cricket_dls_resource_used <- function(balls,
                                      wickets,
                                      format = c("t20", "odi"),
                                      scheduled_overs = NULL) {
  format <- match.arg(format)
  p <- .JBB_DLS_PARAMS[[format]]

  if (length(balls) == 0L || length(wickets) == 0L) {
    return(numeric(0L))
  }
  n <- max(length(balls), length(wickets), if (is.null(scheduled_overs)) 1L else length(scheduled_overs))
  b <- rep_len(as.numeric(balls), n)
  w <- rep_len(as.numeric(wickets), n)

  overs_faced <- pmax(0.0, b) / 6.0
  sched_ov <- rep(p$o_max, n)
  if (!is.null(scheduled_overs)) {
    so <- rep_len(as.numeric(scheduled_overs), n)
    ok_so <- is.finite(so) & (so > 0.0) & (so <= p$o_max)
    sched_ov[ok_so] <- so[ok_so]
  }
  sched_ov <- pmax(sched_ov, pmin(overs_faced, p$o_max))

  start_res <- .jbb_dls_remaining_frac(sched_ov, rep(10.0, n), p)
  u_rem <- pmax(0.0, sched_ov - overs_faced)
  w_rem <- pmax(0.0, 10.0 - pmax(0.0, w))
  end_res <- .jbb_dls_remaining_frac(u_rem, w_rem, p)

  res_used <- pmin(1.0, pmax(0.0, start_res - end_res))
  bad <- !is.finite(b) | !is.finite(w)
  if (any(bad)) res_used[bad] <- NA_real_
  res_used
}


# Internal: solve weighted Poisson Ridge GLM via sparse-Cholesky Newton-IRLS
# Minimizes sum_i w_i * (exp(off_i + X_i theta) - y_i * (off_i + X_i theta)) +
#   0.5 * sum_j lam_j * (theta_j - mu0_j)^2
# using exact symmetric dsCMatrix Hessians (H = Matrix::crossprod(Xs) + Diagonal(x = lam))
# solved via CHOLMOD sparse Cholesky, returning MAP theta and diagonal-Hessian
# posterior variances 1 / (diag(X^T W X) + lam).
.jbb_solve_poisson_ridge_cholesky <- function(X,
                                              y,
                                              offset,
                                              w,
                                              lam,
                                              mu0,
                                              max_iter = 10L,
                                              tol = 1e-6,
                                              theta_init = NULL) {
  n_p <- ncol(X)
  theta <- if (is.null(theta_init)) as.numeric(mu0) else as.numeric(theta_init)
  lam <- as.numeric(lam)
  mu0 <- as.numeric(mu0)
  y <- as.numeric(y)
  offset <- as.numeric(offset)
  w <- as.numeric(w)

  X_sq <- X
  X_sq@x <- X_sq@x * X_sq@x
  row_idx <- X@i + 1L

  # Pre-check fast diagonal update slot positions for dsCMatrix H = crossprod(Xs)
  ch <- NULL
  diag_slots <- NULL
  lam_diag <- NULL

  converged <- FALSE
  iter_used <- 0L
  for (iter in seq_len(as.integer(max_iter))) {
    iter_used <- iter
    eta <- pmin(12.0, pmax(-12.0, offset + as.numeric(X %*% theta)))
    mu <- exp(eta)
    W <- w * pmin(1e6, pmax(1e-5, mu))
    grad <- as.numeric(Matrix::crossprod(X, w * (y - mu))) - lam * (theta - mu0)

    sw <- sqrt(W)
    Xs <- X
    Xs@x <- Xs@x * sw[row_idx]
    H <- Matrix::crossprod(Xs)

    # Add diagonal penalty directly to dsCMatrix slots (avoids S4 '+' & forceSymmetric overhead)
    if (is.null(diag_slots)) {
      p_end <- H@p[-1L]
      has_all_diag <- identical(H@uplo, "U") &&
        all(p_end > H@p[seq_len(n_p)]) &&
        all(H@i[p_end] == (seq_len(n_p) - 1L))
      if (has_all_diag) {
        diag_slots <- p_end
      } else {
        diag_slots <- FALSE
        lam_diag <- Matrix::Diagonal(n = n_p, x = lam)
      }
    }
    if (!isFALSE(diag_slots)) {
      H@x[diag_slots] <- H@x[diag_slots] + lam
    } else {
      H <- H + lam_diag
    }

    step <- tryCatch({
      if (is.null(ch)) {
        ch <- Matrix::Cholesky(H, LDL = FALSE, perm = TRUE)
      } else {
        ch <- Matrix::update(ch, H)
      }
      as.numeric(Matrix::solve(ch, grad, system = "A"))
    }, error = function(e) {
      ch <<- NULL
      H_reg <- H + Matrix::Diagonal(n = n_p, x = 1e-6)
      as.numeric(Matrix::solve(H_reg, grad))
    })
    if (!all(is.finite(step))) break

    max_step <- max(abs(step))
    if (max_step > 2.0) {
      step <- step * (2.0 / max_step)
    }
    theta <- theta + step
    if (max_step < tol) {
      converged <- TRUE
      break
    }
  }

  eta <- pmin(12.0, pmax(-12.0, offset + as.numeric(X %*% theta)))
  mu <- exp(eta)
  W <- w * pmin(1e6, pmax(1e-5, mu))
  diag_H <- as.numeric(Matrix::crossprod(X_sq, W)) + lam
  diag_var <- 1.0 / pmax(diag_H, 1e-12)

  list(
    theta = theta,
    diag_var = diag_var,
    iterations = iter_used,
    converged = converged
  )
}


# Internal: extract first matching column from data.frame
.jbb_extract_col <- function(df, candidates, default = NULL) {
  nm <- names(df)
  for (cc in candidates) {
    if (cc %in% nm) return(df[[cc]])
  }
  default
}


# Internal: default tier prior
.jbb_default_prior_val <- function(team_name, team_type, val, use_tier_prior = TRUE) {
  if (!isTRUE(use_tier_prior)) return(rep(0.0, length(team_name)))
  tt <- .jbb_normalize_team_type(team_type)
  is_fm <- .jbb_is_full_member(team_name)
  ifelse(tt == "international", ifelse(is_fm, val, -val), 0.0)
}


# ============================================================================
# CORE FITTER
# ============================================================================

#' Fit Joint Opponent-Adjusted Batting/Bowling Poisson Ridge Ratings
#'
#' Fits simultaneous opponent-, venue-, and league-adjusted team run-rate and
#' wicket-rate Poisson Ridge GLMs strictly up to `as_of_date`
#' (`match_date <= as_of_date`) using sparse-Cholesky Newton-IRLS
#' (`Matrix::crossprod(Xs)`).
#'
#' Enforces strict **`positive = good`** sign convention across all four axes
#' (stamped `sign_convention = "positive_is_good"`):
#' \itemize{
#'   \item `bat_runs > 0`: team scores runs faster than par (`+bat_runs[bat]`).
#'   \item `bowl_runs > 0`: team concedes fewer runs than par (`-bowl_runs[bowl]`).
#'   \item `bat_wkts > 0`: team loses fewer wickets per ball (`-bat_wkts[bat]`).
#'   \item `bowl_wkts > 0`: team takes more wickets per ball (`+bowl_wkts[bowl]`).
#'   \item `net_runs = bat_runs + bowl_runs`, `net_wkts = bat_wkts + bowl_wkts`.
#' }
#'
#' Format defaults match the strictly OOS-validated (`2024-2026`, tuned
#' `<= 2023`) production configuration:
#' \itemize{
#'   \item **T20:** smooth continuous DLS resource offset
#'     (`cricket_dls_resource_used()`), continuous L2-shrunk `log(dls_res_used)`
#'     elasticity covariate, and `xruns_weight = 0.25` (blending `xruns` with
#'     actual runs, falling back to actual runs wherever `xruns` is missing).
#'   \item **ODI:** `log(legal_balls / 300)` exposure offset and
#'     `xruns_weight = 0.0`.
#' }
#'
#' @param innings Data frame / `data.table` of innings records with
#'   `match_date`, `batting_team`, `bowling_team`, `runs_total` (or `runs`),
#'   `legal_balls` (or `balls`), and `wickets` (or `wkts` / `wickets_fallen`).
#'   Optional columns: `innings` (`1`/`2`, default `1`), `gender` (default
#'   `"male"`), `team_type` (`"international"` / `"club"`, default
#'   `"international"`), `venue` / `canonical_venue`, `league` / `event_name`,
#'   `home_bat` (`-1`/`0`/`+1`, or derived from `home_side` + `team1`/`team2`),
#'   `overs_per_innings`, `target_overs`, and `xruns` / `sum_xruns_causal`.
#' @param as_of_date Strict cutoff date (`match_date <= as_of_date`). Defaults
#'   to `max(innings$match_date)`.
#' @param format Character. Either `"t20"` or `"odi"`.
#' @param hl_fast Fast two-horizon decay half-life in days (default `150`).
#' @param hl_slow Slow two-horizon decay half-life in days (default `600`).
#' @param w_fast Weight on fast decay kernel (default `0.45`).
#' @param lam_intl_runs L2 penalty on International team run-rate effects
#'   (default `15`).
#' @param lam_club_runs L2 penalty on Club/Franchise team run-rate effects
#'   (default `200`).
#' @param lam_intl_wkts L2 penalty on International team wicket-rate effects
#'   (default `5`).
#' @param lam_club_wkts L2 penalty on Club/Franchise team wicket-rate effects
#'   (default `40`).
#' @param xruns_weight Optional weight in `[0, 1]` blending `xruns` into the
#'   run-rate target (`w * xruns + (1 - w) * runs_total`, falling back to
#'   `runs_total` where `xruns` is `NA`). Defaults to `0.25` for T20 and `0.0`
#'   for ODI.
#' @param lam_venue_runs L2 penalty on venue run-rate effects (default `200`).
#' @param lam_league_runs L2 penalty on league run-rate effects (default `25`).
#' @param lam_venue_wkts L2 penalty on venue wicket-rate effects (default `40`).
#' @param lam_league_wkts L2 penalty on league wicket-rate effects (default `8`).
#' @param use_log_res_cov Optional logical. Include continuous L2-shrunk
#'   `log(dls_res_used)` elasticity in the run-rate GLM. Defaults to `TRUE` for
#'   T20 and `FALSE` for ODI.
#' @param use_tier_prior Logical. Shrink International Full Members toward
#'   `+0.06` / `+0.08` and Associates toward `-0.06` / `-0.08` (default `TRUE`).
#' @param window_days Lookback horizon in days (default `1825`, 5 years).
#' @param split_by_gender Logical. Fit `male` and `female` innings in separate
#'   Poisson Ridge GLMs so the global run-rate intercept never pulls women's
#'   teams down by `-0.28` log-runs (default `TRUE`).
#' @param prev_fit Optional previous `fit_cricket_joint_bat_bowl()` object used
#'   to warm-start sparse-Cholesky Newton-IRLS.
#' @param max_iter Maximum Newton-IRLS iterations (default `10L`).
#' @param tol Step-size convergence tolerance (default `1e-6`).
#' @param ... Unused (reserved for forward compatibility).
#' @return An S3 object of class `"cricket_joint_bat_bowl"` containing `teams`,
#'   `venues`, `leagues`, intercepts, fixed effects, `sign_convention =
#'   "positive_is_good"`, `format`, `as_of_date`, and `params`.
#' @export
fit_cricket_joint_bat_bowl <- function(innings,
                                       as_of_date = NULL,
                                       format = c("t20", "odi"),
                                       hl_fast = 150,
                                       hl_slow = 600,
                                       w_fast = 0.45,
                                       lam_intl_runs = 15,
                                       lam_club_runs = 200,
                                       lam_intl_wkts = 5,
                                       lam_club_wkts = 40,
                                       xruns_weight = NULL,
                                       lam_venue_runs = 200,
                                       lam_league_runs = 25,
                                       lam_venue_wkts = 40,
                                       lam_league_wkts = 8,
                                       use_log_res_cov = NULL,
                                       use_tier_prior = TRUE,
                                       window_days = 1825,
                                       split_by_gender = TRUE,
                                       prev_fit = NULL,
                                       max_iter = 10L,
                                       tol = 1e-6,
                                       ...) {
  format <- match.arg(format)
  p_fmt <- .JBB_DLS_PARAMS[[format]]
  if (is.null(xruns_weight)) xruns_weight <- if (format == "t20") 0.25 else 0.0
  if (is.null(use_log_res_cov)) use_log_res_cov <- (format == "t20")

  params <- list(
    hl_fast = hl_fast, hl_slow = hl_slow, w_fast = w_fast,
    lam_intl_runs = lam_intl_runs, lam_club_runs = lam_club_runs,
    lam_intl_wkts = lam_intl_wkts, lam_club_wkts = lam_club_wkts,
    lam_venue_runs = lam_venue_runs, lam_league_runs = lam_league_runs,
    lam_venue_wkts = lam_venue_wkts, lam_league_wkts = lam_league_wkts,
    xruns_weight = xruns_weight, use_log_res_cov = use_log_res_cov,
    use_tier_prior = use_tier_prior, window_days = window_days,
    split_by_gender = isTRUE(split_by_gender)
  )

  d <- as.data.frame(innings)
  if (nrow(d) == 0L) {
    return(.jbb_empty_fit(format, as.Date(NA_character_), params))
  }

  mdate <- as.Date(.jbb_extract_col(d, c("match_date")))
  bat_raw <- .jbb_extract_col(d, c("batting_team"))
  bwl_raw <- .jbb_extract_col(d, c("bowling_team"))
  runs_raw <- .jbb_extract_col(d, c("runs_total", "runs"))
  balls_raw <- .jbb_extract_col(d, c("legal_balls", "balls"))
  wkts_raw <- .jbb_extract_col(d, c("wickets", "wkts", "wickets_fallen"))

  if (is.null(mdate) || is.null(bat_raw) || is.null(bwl_raw) ||
      is.null(runs_raw) || is.null(balls_raw) || is.null(wkts_raw)) {
    stop(
      "`innings` must contain `match_date`, `batting_team`, `bowling_team`, ",
      "`runs_total` (or `runs`), `legal_balls` (or `balls`), and `wickets` (or `wkts`).",
      call. = FALSE
    )
  }

  if (is.null(as_of_date)) {
    as_of_date <- max(mdate, na.rm = TRUE)
  } else {
    as_of_date <- as.Date(as_of_date)
  }

  runs_num <- as.numeric(runs_raw)
  balls_num <- as.numeric(balls_raw)
  wkts_num <- as.numeric(wkts_raw)
  # Canonicalize ICC abbreviations AND strip trailing " Women" before building keys
  # (gender is already encoded in `paste(team, gender, team_type, sep = "|")`).
  bat_norm <- .jbb_strip_women_suffix(normalize_cricket_team_alias(bat_raw))
  bwl_norm <- .jbb_strip_women_suffix(normalize_cricket_team_alias(bwl_raw))

  keep <- !is.na(mdate) & (mdate <= as_of_date) &
    (mdate >= (as_of_date - as.numeric(window_days))) &
    !is.na(bat_norm) & nzchar(bat_norm) &
    !is.na(bwl_norm) & nzchar(bwl_norm) &
    (bat_norm != bwl_norm) &
    is.finite(runs_num) & (runs_num >= 0.0) &
    is.finite(balls_num) & (balls_num > 0.0) &
    is.finite(wkts_num) & (wkts_num >= 0.0)

  idx <- which(keep)
  n_obs <- length(idx)
  if (n_obs == 0L) {
    return(.jbb_empty_fit(format, as_of_date, params))
  }

  # Gender-split dispatch: fit male & female in completely separate GLMs so
  # female teams never suffer the -0.28 log-run global-intercept pull.
  g_raw_all <- .jbb_extract_col(d, c("gender"), default = rep("male", nrow(d)))
  g_keep <- tolower(trimws(as.character(g_raw_all[idx])))
  g_keep[is.na(g_keep) | !nzchar(g_keep)] <- "male"
  u_genders <- sort(unique(g_keep))
  if (isTRUE(split_by_gender) && length(u_genders) > 1L) {
    sub_fits <- vector("list", length(u_genders))
    names(sub_fits) <- u_genders
    for (gn in u_genders) {
      sub_idx <- idx[g_keep == gn]
      prev_g <- NULL
      if (!is.null(prev_fit) && inherits(prev_fit, "cricket_joint_bat_bowl")) {
        prev_g <- prev_fit
        if (!is.null(prev_fit$intercept_runs_by_gender) && (gn %in% names(prev_fit$intercept_runs_by_gender))) {
          prev_g$intercept_runs <- unname(prev_fit$intercept_runs_by_gender[[gn]])
        }
        if (!is.null(prev_fit$intercept_wkts_by_gender) && (gn %in% names(prev_fit$intercept_wkts_by_gender))) {
          prev_g$intercept_wkts <- unname(prev_fit$intercept_wkts_by_gender[[gn]])
        }
        if (!is.null(prev_fit$fixed_runs_by_gender) && (gn %in% names(prev_fit$fixed_runs_by_gender))) {
          prev_g$fixed_runs <- prev_fit$fixed_runs_by_gender[[gn]]
        }
        if (!is.null(prev_fit$fixed_wkts_by_gender) && (gn %in% names(prev_fit$fixed_wkts_by_gender))) {
          prev_g$fixed_wkts <- prev_fit$fixed_wkts_by_gender[[gn]]
        }
      }
      sub_fits[[gn]] <- fit_cricket_joint_bat_bowl(
        innings = d[sub_idx, , drop = FALSE],
        as_of_date = as_of_date,
        format = format,
        hl_fast = hl_fast,
        hl_slow = hl_slow,
        w_fast = w_fast,
        lam_intl_runs = lam_intl_runs,
        lam_club_runs = lam_club_runs,
        lam_intl_wkts = lam_intl_wkts,
        lam_club_wkts = lam_club_wkts,
        xruns_weight = xruns_weight,
        lam_venue_runs = lam_venue_runs,
        lam_league_runs = lam_league_runs,
        lam_venue_wkts = lam_venue_wkts,
        lam_league_wkts = lam_league_wkts,
        use_log_res_cov = use_log_res_cov,
        use_tier_prior = use_tier_prior,
        window_days = window_days,
        split_by_gender = FALSE,
        prev_fit = prev_g,
        max_iter = max_iter,
        tol = tol
      )
    }
    prim_g <- if ("male" %in% u_genders) "male" else u_genders[1L]
    teams_all <- do.call(rbind, lapply(sub_fits, `[[`, "teams"))
    venues_all <- do.call(rbind, lapply(sub_fits, `[[`, "venues"))
    leagues_all <- do.call(rbind, lapply(sub_fits, `[[`, "leagues"))
    rownames(teams_all) <- NULL
    rownames(venues_all) <- NULL
    rownames(leagues_all) <- NULL
    return(structure(
      list(
        teams = teams_all,
        venues = venues_all,
        leagues = leagues_all,
        intercept_runs = sub_fits[[prim_g]]$intercept_runs,
        intercept_wkts = sub_fits[[prim_g]]$intercept_wkts,
        fixed_runs = sub_fits[[prim_g]]$fixed_runs,
        fixed_wkts = sub_fits[[prim_g]]$fixed_wkts,
        intercept_runs_by_gender = vapply(sub_fits, `[[`, numeric(1L), "intercept_runs"),
        intercept_wkts_by_gender = vapply(sub_fits, `[[`, numeric(1L), "intercept_wkts"),
        fixed_runs_by_gender = lapply(sub_fits, `[[`, "fixed_runs"),
        fixed_wkts_by_gender = lapply(sub_fits, `[[`, "fixed_wkts"),
        format = format,
        as_of_date = as_of_date,
        n_innings = sum(vapply(sub_fits, `[[`, integer(1L), "n_innings")),
        converged_runs = all(vapply(sub_fits, `[[`, logical(1L), "converged_runs")),
        converged_wkts = all(vapply(sub_fits, `[[`, logical(1L), "converged_wkts")),
        iterations_runs = max(vapply(sub_fits, `[[`, integer(1L), "iterations_runs")),
        iterations_wkts = max(vapply(sub_fits, `[[`, integer(1L), "iterations_wkts")),
        sign_convention = "positive_is_good",
        split_by_gender = TRUE,
        params = params
      ),
      class = "cricket_joint_bat_bowl"
    ))
  }

  mdate <- mdate[idx]
  bat_norm <- bat_norm[idx]
  bwl_norm <- bwl_norm[idx]
  runs_num <- runs_num[idx]
  balls_num <- balls_num[idx]
  wkts_num <- pmin(10.0, pmax(0.0, wkts_num[idx]))

  inn_raw <- .jbb_extract_col(d, c("innings", "innings_number"), default = rep(1L, nrow(d)))
  inn_num <- as.integer(inn_raw[idx])
  inn_num[is.na(inn_num)] <- 1L
  is_inn2 <- as.numeric(inn_num == 2L)

  g_raw <- .jbb_extract_col(d, c("gender"), default = rep("male", nrow(d)))
  gender_v <- tolower(trimws(as.character(g_raw[idx])))
  gender_v[is.na(gender_v) | !nzchar(gender_v)] <- "male"

  tt_raw <- .jbb_extract_col(d, c("team_type"), default = rep("international", nrow(d)))
  tt_v <- .jbb_normalize_team_type(tt_raw[idx])

  ven_raw <- .jbb_extract_col(d, c("canonical_venue", "venue"), default = rep("", nrow(d)))
  ven_v <- trimws(as.character(ven_raw[idx]))
  ven_v[is.na(ven_v)] <- ""
  ven_key <- paste0(ven_v, "|", gender_v)

  lg_raw <- .jbb_extract_col(d, c("league"))
  if (!is.null(lg_raw)) {
    lg_chr <- trimws(as.character(lg_raw[idx]))
    lg_chr[is.na(lg_chr) | !nzchar(lg_chr)] <- paste0(gender_v[is.na(lg_chr) | !nzchar(lg_chr)], "|", tt_v[is.na(lg_chr) | !nzchar(lg_chr)])
    lg_key <- lg_chr
  } else {
    ev_raw <- .jbb_extract_col(d, c("event_name"), default = rep("", nrow(d)))
    lg_key <- .jbb_clean_league_key(gender_v, tt_v, ev_raw[idx])
  }

  hb_raw <- .jbb_extract_col(d, c("home_bat"))
  if (!is.null(hb_raw)) {
    home_bat <- as.numeric(hb_raw[idx])
    home_bat[!is.finite(home_bat)] <- 0.0
  } else {
    hs_raw <- .jbb_extract_col(d, c("causal_home_side", "home_side", "team1_is_home"))
    t1_raw <- .jbb_extract_col(d, c("team1"))
    t2_raw <- .jbb_extract_col(d, c("team2"))
    if (!is.null(hs_raw) && !is.null(t1_raw) && !is.null(t2_raw)) {
      hs_v <- as.numeric(hs_raw[idx])
      hs_v[!is.finite(hs_v)] <- 0.0
      t1_n <- .jbb_strip_women_suffix(normalize_cricket_team_alias(t1_raw[idx]))
      t2_n <- .jbb_strip_women_suffix(normalize_cricket_team_alias(t2_raw[idx]))
      home_bat <- ifelse(bat_norm == t1_n, hs_v, ifelse(bat_norm == t2_n, -hs_v, 0.0))
    } else {
      home_bat <- rep(0.0, n_obs)
    }
  }

  # Scheduled overs for smooth DLS resource curve (handles rain-reduced games)
  sched_ov <- rep(p_fmt$o_max, n_obs)
  opi_raw <- .jbb_extract_col(d, c("overs_per_innings"))
  if (!is.null(opi_raw)) {
    opi <- suppressWarnings(as.numeric(opi_raw[idx]))
    ok_o <- is.finite(opi) & (opi > 0.0) & (opi <= p_fmt$o_max)
    sched_ov[ok_o] <- opi[ok_o]
  }
  tov_raw <- .jbb_extract_col(d, c("target_overs"))
  if (!is.null(tov_raw)) {
    tov <- suppressWarnings(as.numeric(tov_raw[idx]))
    ok_t <- (inn_num == 2L) & is.finite(tov) & (tov > 0.0) & (tov <= p_fmt$o_max)
    sched_ov[ok_t] <- tov[ok_t]
  }

  dls_res <- cricket_dls_resource_used(balls_num, wkts_num, format = format, scheduled_overs = sched_ov)
  dls_res_clamped <- pmin(1.0, pmax(0.05, dls_res))
  balls_frac <- pmin(1.2, pmax(0.03, balls_num / p_fmt$b_max))

  off_run <- if (format == "t20") log(dls_res_clamped) else log(balls_frac)
  off_wkt <- log(balls_frac)
  z_log_res <- log(dls_res_clamped)

  # Run target with optional xRuns blend (falls back cleanly to actual runs)
  y_run <- runs_num
  if (is.finite(xruns_weight) && xruns_weight > 0.0) {
    xr_raw <- .jbb_extract_col(d, c("xruns", "sum_xruns_causal", "expected_runs"))
    if (!is.null(xr_raw)) {
      xr_num <- suppressWarnings(as.numeric(xr_raw[idx]))
      ok_xr <- is.finite(xr_num) & (xr_num > 0.0)
      if (any(ok_xr)) {
        y_run[ok_xr] <- xruns_weight * xr_num[ok_xr] + (1.0 - xruns_weight) * runs_num[ok_xr]
      }
    }
  }
  y_run <- pmax(0.0, y_run)
  y_wkt <- wkts_num

  # Two-horizon recency decay weights
  days_ago <- pmax(0.0, as.numeric(as_of_date - mdate))
  w_obs <- w_fast * (0.5^(days_ago / hl_fast)) + (1.0 - w_fast) * (0.5^(days_ago / hl_slow))

  bat_key <- paste(bat_norm, gender_v, tt_v, sep = "|")
  bwl_key <- paste(bwl_norm, gender_v, tt_v, sep = "|")

  teams <- sort(unique(c(bat_key, bwl_key)))
  venues <- sort(unique(ven_key))
  leagues <- sort(unique(lg_key))
  nt <- length(teams)
  nv <- length(venues)
  nl <- length(leagues)

  i_bat <- match(bat_key, teams)
  i_bwl <- match(bwl_key, teams)
  i_ven <- match(ven_key, venues)
  i_lg <- match(lg_key, leagues)
  rows <- seq_len(n_obs)

  # Column layout (1-indexed):
  # 1                 : intercept
  # 2 .. (1 + nl)     : league FE
  # (2+nl) .. (1+nl+nv): venue FE
  # c_bat .. (c_bat+nt-1): bat[team]
  # c_bwl .. (c_bwl+nt-1): bowl[team]
  # c_fix + 0         : is_inn2
  # c_fix + 1         : home_bat
  # (c_fix + 2        : z_log_res for run-rate GLM when use_log_res_cov = TRUE)
  c_lg <- 2L
  c_ven <- c_lg + nl
  c_bat <- c_ven + nv
  c_bwl <- c_bat + nt
  c_fix <- c_bwl + nt

  tm_parts <- strsplit(teams, "|", fixed = TRUE)
  tm_name <- vapply(tm_parts, `[[`, character(1L), 1L)
  tm_gender <- vapply(tm_parts, `[[`, character(1L), 2L)
  tm_tt <- vapply(tm_parts, `[[`, character(1L), 3L)

  # --- 1) RUN-RATE GLM: +bat_runs[bat] - bowl_runs[bowl] ---
  # Drop zero-valued fixed-effect entries before sparseMatrix() to minimize nnz & triplet sort cost
  n_fix_r <- if (isTRUE(use_log_res_cov)) 3L else 2L
  n_col_r <- c_fix + n_fix_r - 1L
  nz_inn2 <- which(is_inn2 != 0.0)
  nz_home <- which(home_bat != 0.0)
  r_i <- c(rows, rows, rows, rows, rows, nz_inn2, nz_home)
  r_j <- c(
    rep(1L, n_obs),
    (c_lg - 1L) + i_lg,
    (c_ven - 1L) + i_ven,
    (c_bat - 1L) + i_bat,
    (c_bwl - 1L) + i_bwl,
    rep(c_fix, length(nz_inn2)),
    rep(c_fix + 1L, length(nz_home))
  )
  r_x <- c(
    rep(1.0, n_obs),
    rep(1.0, n_obs),
    rep(1.0, n_obs),
    rep(1.0, n_obs),
    rep(-1.0, n_obs),  # -bowl_runs[d] => bowl_runs > 0 means FEWER runs conceded
    is_inn2[nz_inn2],
    home_bat[nz_home]
  )
  if (isTRUE(use_log_res_cov)) {
    nz_res <- which(z_log_res != 0.0)
    if (length(nz_res) > 0L) {
      r_i <- c(r_i, nz_res)
      r_j <- c(r_j, rep(c_fix + 2L, length(nz_res)))
      r_x <- c(r_x, z_log_res[nz_res])
    }
  }
  X_r <- Matrix::sparseMatrix(i = r_i, j = r_j, x = r_x, dims = c(n_obs, n_col_r))

  tm_lam_r <- ifelse(tm_tt == "international", lam_intl_runs, lam_club_runs)
  lam_r <- c(
    1e-3,
    rep(lam_league_runs, nl),
    rep(lam_venue_runs, nv),
    tm_lam_r,
    tm_lam_r,
    rep(5.0, n_fix_r)
  )
  mu0_r <- numeric(n_col_r)
  mu0_r[1L] <- log(max(10.0, mean(y_run / exp(off_run))))
  pr_r <- .jbb_default_prior_val(tm_name, tm_tt, 0.06, use_tier_prior = use_tier_prior)
  mu0_r[c_bat:(c_bat + nt - 1L)] <- pr_r
  mu0_r[c_bwl:(c_bwl + nt - 1L)] <- pr_r

  # --- 2) WICKET-RATE GLM: -bat_wkts[bat] + bowl_wkts[bowl] ---
  # Reuse X_r CSC structure directly and flip signs on bat & bowl columns (avoids second sparseMatrix build)
  n_col_w <- c_fix + 1L
  X_w <- X_r[, seq_len(n_col_w), drop = FALSE]
  bat_start <- X_w@p[c_bat] + 1L
  bwl_end <- X_w@p[c_fix]
  if (bwl_end >= bat_start) {
    X_w@x[bat_start:bwl_end] <- -X_w@x[bat_start:bwl_end]
  }

  tm_lam_w <- ifelse(tm_tt == "international", lam_intl_wkts, lam_club_wkts)
  lam_w <- c(
    1e-3,
    rep(lam_league_wkts, nl),
    rep(lam_venue_wkts, nv),
    tm_lam_w,
    tm_lam_w,
    rep(3.0, 2L)
  )
  mu0_w <- numeric(n_col_w)
  mu0_w[1L] <- log(max(1.0, mean(y_wkt / exp(off_wkt))))
  pr_w <- .jbb_default_prior_val(tm_name, tm_tt, 0.08, use_tier_prior = use_tier_prior)
  mu0_w[c_bat:(c_bat + nt - 1L)] <- pr_w
  mu0_w[c_bwl:(c_bwl + nt - 1L)] <- pr_w

  # Optional warm start from prev_fit
  th_r_init <- NULL
  th_w_init <- NULL
  if (!is.null(prev_fit) && inherits(prev_fit, "cricket_joint_bat_bowl") &&
      is.data.frame(prev_fit$teams) && nrow(prev_fit$teams) > 0L) {
    th_r_init <- mu0_r
    th_w_init <- mu0_w
    if (is.finite(prev_fit$intercept_runs)) th_r_init[1L] <- prev_fit$intercept_runs
    if (is.finite(prev_fit$intercept_wkts)) th_w_init[1L] <- prev_fit$intercept_wkts

    if (is.data.frame(prev_fit$leagues) && nrow(prev_fit$leagues) > 0L) {
      ml <- match(leagues, prev_fit$leagues$league_key)
      ok <- !is.na(ml)
      if (any(ok)) {
        th_r_init[c_lg - 1L + which(ok)] <- prev_fit$leagues$lg_runs[ml[ok]]
        th_w_init[c_lg - 1L + which(ok)] <- prev_fit$leagues$lg_wkts[ml[ok]]
      }
    }
    if (is.data.frame(prev_fit$venues) && nrow(prev_fit$venues) > 0L) {
      mv <- match(venues, prev_fit$venues$venue_key)
      ok <- !is.na(mv)
      if (any(ok)) {
        th_r_init[c_ven - 1L + which(ok)] <- prev_fit$venues$ven_runs[mv[ok]]
        th_w_init[c_ven - 1L + which(ok)] <- prev_fit$venues$ven_wkts[mv[ok]]
      }
    }
    mt <- match(teams, prev_fit$teams$team_key)
    ok_t <- !is.na(mt)
    if (any(ok_t)) {
      w_ok <- which(ok_t)
      th_r_init[c_bat - 1L + w_ok] <- prev_fit$teams$bat_runs[mt[ok_t]]
      th_r_init[c_bwl - 1L + w_ok] <- prev_fit$teams$bowl_runs[mt[ok_t]]
      th_w_init[c_bat - 1L + w_ok] <- prev_fit$teams$bat_wkts[mt[ok_t]]
      th_w_init[c_bwl - 1L + w_ok] <- prev_fit$teams$bowl_wkts[mt[ok_t]]
    }
    fix_r_nms <- if (isTRUE(use_log_res_cov)) c("is_inn2", "home_bat", "log_dls_res") else c("is_inn2", "home_bat")
    for (fi in seq_along(fix_r_nms)) {
      fn <- fix_r_nms[fi]
      if (!is.null(prev_fit$fixed_runs) && (fn %in% names(prev_fit$fixed_runs)) && is.finite(prev_fit$fixed_runs[[fn]])) {
        th_r_init[c_fix + fi - 1L] <- prev_fit$fixed_runs[[fn]]
      }
    }
    fix_w_nms <- c("is_inn2", "home_bat")
    for (fi in seq_along(fix_w_nms)) {
      fn <- fix_w_nms[fi]
      if (!is.null(prev_fit$fixed_wkts) && (fn %in% names(prev_fit$fixed_wkts)) && is.finite(prev_fit$fixed_wkts[[fn]])) {
        th_w_init[c_fix + fi - 1L] <- prev_fit$fixed_wkts[[fn]]
      }
    }
  }

  fit_r <- .jbb_solve_poisson_ridge_cholesky(
    X = X_r, y = y_run, offset = off_run, w = w_obs, lam = lam_r, mu0 = mu0_r,
    max_iter = if (is.null(th_r_init)) max_iter else min(as.integer(max_iter), 6L),
    tol = tol, theta_init = th_r_init
  )
  fit_w <- .jbb_solve_poisson_ridge_cholesky(
    X = X_w, y = y_wkt, offset = off_wkt, w = w_obs, lam = lam_w, mu0 = mu0_w,
    max_iter = if (is.null(th_w_init)) max_iter else min(as.integer(max_iter), 6L),
    tol = tol, theta_init = th_w_init
  )

  # Effective time-decayed innings per team
  eff_bat <- numeric(nt)
  eff_bwl <- numeric(nt)
  rs_bat <- rowsum(w_obs, i_bat, reorder = FALSE)
  eff_bat[as.integer(rownames(rs_bat))] <- as.numeric(rs_bat[, 1L])
  rs_bwl <- rowsum(w_obs, i_bwl, reorder = FALSE)
  eff_bwl[as.integer(rownames(rs_bwl))] <- as.numeric(rs_bwl[, 1L])
  eff_inn <- 0.5 * (eff_bat + eff_bwl)

  bat_idx <- c_bat:(c_bat + nt - 1L)
  bwl_idx <- c_bwl:(c_bwl + nt - 1L)
  ven_idx <- c_ven:(c_ven + nv - 1L)
  lg_idx <- c_lg:(c_lg + nl - 1L)

  bat_runs <- fit_r$theta[bat_idx]
  bowl_runs <- fit_r$theta[bwl_idx]
  bat_wkts <- fit_w$theta[bat_idx]
  bowl_wkts <- fit_w$theta[bwl_idx]

  teams_df <- data.frame(
    team_key = teams,
    team = tm_name,
    gender = tm_gender,
    team_type = tm_tt,
    bat_runs = bat_runs,
    bowl_runs = bowl_runs,
    net_runs = bat_runs + bowl_runs,
    bat_wkts = bat_wkts,
    bowl_wkts = bowl_wkts,
    net_wkts = bat_wkts + bowl_wkts,
    var_bat_r = fit_r$diag_var[bat_idx],
    var_bowl_r = fit_r$diag_var[bwl_idx],
    var_bat_w = fit_w$diag_var[bat_idx],
    var_bowl_w = fit_w$diag_var[bwl_idx],
    eff_inn = eff_inn,
    stringsAsFactors = FALSE
  )

  v_parts <- strsplit(venues, "|", fixed = TRUE)
  venues_df <- data.frame(
    venue_key = venues,
    venue = vapply(v_parts, function(x) if (length(x) >= 1L) x[1L] else "", character(1L)),
    gender = vapply(v_parts, function(x) if (length(x) >= 2L) x[2L] else "male", character(1L)),
    ven_runs = fit_r$theta[ven_idx],
    ven_wkts = fit_w$theta[ven_idx],
    var_ven_r = fit_r$diag_var[ven_idx],
    var_ven_w = fit_w$diag_var[ven_idx],
    stringsAsFactors = FALSE
  )

  leagues_df <- data.frame(
    league_key = leagues,
    lg_runs = fit_r$theta[lg_idx],
    lg_wkts = fit_w$theta[lg_idx],
    var_lg_r = fit_r$diag_var[lg_idx],
    var_lg_w = fit_w$diag_var[lg_idx],
    stringsAsFactors = FALSE
  )

  fix_r <- fit_r$theta[c_fix:n_col_r]
  names(fix_r) <- if (isTRUE(use_log_res_cov)) c("is_inn2", "home_bat", "log_dls_res") else c("is_inn2", "home_bat")
  fix_w <- fit_w$theta[c_fix:n_col_w]
  names(fix_w) <- c("is_inn2", "home_bat")

  single_g <- if (length(u_genders) == 1L) u_genders[1L] else "male"
  structure(
    list(
      teams = teams_df,
      venues = venues_df,
      leagues = leagues_df,
      intercept_runs = fit_r$theta[1L],
      intercept_wkts = fit_w$theta[1L],
      fixed_runs = fix_r,
      fixed_wkts = fix_w,
      intercept_runs_by_gender = stats::setNames(fit_r$theta[1L], single_g),
      intercept_wkts_by_gender = stats::setNames(fit_w$theta[1L], single_g),
      fixed_runs_by_gender = stats::setNames(list(fix_r), single_g),
      fixed_wkts_by_gender = stats::setNames(list(fix_w), single_g),
      format = format,
      as_of_date = as_of_date,
      n_innings = n_obs,
      converged_runs = fit_r$converged,
      converged_wkts = fit_w$converged,
      iterations_runs = fit_r$iterations,
      iterations_wkts = fit_w$iterations,
      sign_convention = "positive_is_good",
      split_by_gender = isTRUE(split_by_gender),
      params = params
    ),
    class = "cricket_joint_bat_bowl"
  )
}


# Internal: empty fit constructor
.jbb_empty_fit <- function(format, as_of_date, params) {
  par_r <- if (format == "t20") log(155.0) else log(245.0)
  par_w <- if (format == "t20") log(6.5) else log(7.5)
  structure(
    list(
      teams = data.frame(
        team_key = character(0L), team = character(0L), gender = character(0L),
        team_type = character(0L),
        bat_runs = numeric(0L), bowl_runs = numeric(0L), net_runs = numeric(0L),
        bat_wkts = numeric(0L), bowl_wkts = numeric(0L), net_wkts = numeric(0L),
        var_bat_r = numeric(0L), var_bowl_r = numeric(0L),
        var_bat_w = numeric(0L), var_bowl_w = numeric(0L),
        eff_inn = numeric(0L),
        stringsAsFactors = FALSE
      ),
      venues = data.frame(
        venue_key = character(0L), venue = character(0L), gender = character(0L),
        ven_runs = numeric(0L), ven_wkts = numeric(0L),
        var_ven_r = numeric(0L), var_ven_w = numeric(0L),
        stringsAsFactors = FALSE
      ),
      leagues = data.frame(
        league_key = character(0L), lg_runs = numeric(0L), lg_wkts = numeric(0L),
        var_lg_r = numeric(0L), var_lg_w = numeric(0L),
        stringsAsFactors = FALSE
      ),
      intercept_runs = par_r,
      intercept_wkts = par_w,
      fixed_runs = c(is_inn2 = 0.0, home_bat = 0.0),
      fixed_wkts = c(is_inn2 = 0.0, home_bat = 0.0),
      format = format,
      as_of_date = as_of_date,
      n_innings = 0L,
      converged_runs = TRUE,
      converged_wkts = TRUE,
      iterations_runs = 0L,
      iterations_wkts = 0L,
      sign_convention = "positive_is_good",
      params = params
    ),
    class = "cricket_joint_bat_bowl"
  )
}


# ============================================================================
# MATCH PREDICTION & EPISTEMIC TEMPERING
# ============================================================================

# Internal: vectorized team lookup with tier prior & variance fallback
.jbb_lookup_team <- function(fit, team_vec, gender_vec, tt_vec) {
  n <- length(team_vec)
  tm_tbl <- fit$teams
  p <- fit$params
  use_tp <- isTRUE(p$use_tier_prior)

  has_pipe <- grepl("|", team_vec, fixed = TRUE)
  team_clean <- ifelse(has_pipe, team_vec, .jbb_strip_women_suffix(team_vec))
  # Build composite keys where caller supplied plain team names
  keys <- ifelse(has_pipe, team_vec, paste(team_clean, gender_vec, tt_vec, sep = "|"))

  idx <- if (nrow(tm_tbl) > 0L) match(keys, tm_tbl$team_key) else rep(NA_integer_, n)

  # Graceful fallback when gender/team_type were inferred and team exists uniquely by name
  miss <- which(is.na(idx) & !has_pipe & !is.na(team_clean) & nzchar(team_clean))
  if (length(miss) > 0L && nrow(tm_tbl) > 0L) {
    # Prefer matching (team, gender) first, then unique team name
    tg_key_tbl <- paste(tm_tbl$team, tm_tbl$gender, sep = "|")
    tg_key_q <- paste(team_clean[miss], gender_vec[miss], sep = "|")
    m_tg <- match(tg_key_q, tg_key_tbl)
    hit_tg <- !is.na(m_tg)
    if (any(hit_tg)) {
      idx[miss[hit_tg]] <- m_tg[hit_tg]
    }
    still <- miss[!hit_tg]
    if (length(still) > 0L) {
      m_nm <- match(team_clean[still], tm_tbl$team)
      hit_nm <- !is.na(m_nm)
      if (any(hit_nm)) {
        idx[still[hit_nm]] <- m_nm[hit_nm]
      }
    }
  }

  # Extract team name and team_type for unseen prior / variance fallback
  base_nm <- ifelse(has_pipe, sub("\\|.*$", "", team_vec), team_clean)
  eff_tt <- ifelse(
    !is.na(idx),
    tm_tbl$team_type[idx],
    ifelse(has_pipe, .jbb_normalize_team_type(sub("^.*\\|", "", team_vec)), tt_vec)
  )

  def_r <- .jbb_default_prior_val(base_nm, eff_tt, 0.06, use_tier_prior = use_tp)
  def_w <- .jbb_default_prior_val(base_nm, eff_tt, 0.08, use_tier_prior = use_tp)
  def_vr <- 1.0 / ifelse(eff_tt == "international", p$lam_intl_runs, p$lam_club_runs)
  def_vw <- 1.0 / ifelse(eff_tt == "international", p$lam_intl_wkts, p$lam_club_wkts)

  found <- !is.na(idx)
  bat_r <- def_r; bwl_r <- def_r
  bat_w <- def_w; bwl_w <- def_w
  v_br <- def_vr; v_dr <- def_vr
  v_bw <- def_vw; v_dw <- def_vw

  if (any(found)) {
    fi <- idx[found]
    bat_r[found] <- tm_tbl$bat_runs[fi]
    bwl_r[found] <- tm_tbl$bowl_runs[fi]
    bat_w[found] <- tm_tbl$bat_wkts[fi]
    bwl_w[found] <- tm_tbl$bowl_wkts[fi]
    v_br[found] <- tm_tbl$var_bat_r[fi]
    v_dr[found] <- tm_tbl$var_bowl_r[fi]
    v_bw[found] <- tm_tbl$var_bat_w[fi]
    v_dw[found] <- tm_tbl$var_bowl_w[fi]
  }

  list(
    bat_runs = bat_r, bowl_runs = bwl_r,
    bat_wkts = bat_w, bowl_wkts = bwl_w,
    net_runs = bat_r + bwl_r, net_wkts = bat_w + bwl_w,
    var_bat_r = v_br, var_bowl_r = v_dr,
    var_bat_w = v_bw, var_bowl_w = v_dw
  )
}


#' Predict Match Differentials & 1st-Innings Totals from Joint Bat/Bowl Ridge
#'
#' Computes epistemic-variance-tempered run-rate (`dr_t`) and wicket-rate
#' (`dw_t`) differentials plus expected 1st-innings totals (`pred_runs_t1_inn1`,
#' `pred_runs_t2_inn1`) and per-team `bat_runs`, `bowl_runs`, `bat_wkts`,
#' `bowl_wkts`, and `net` components from a fitted `"cricket_joint_bat_bowl"`
#' model.
#'
#' Swapping `team1` and `team2` negates `dr_t`, `dw_t`, `delta_runs`, and
#' `delta_wkts` identically and swaps `pred_runs_t1_inn1 <-> pred_runs_t2_inn1`.
#'
#' @param fit Fitted `"cricket_joint_bat_bowl"` object from
#'   [fit_cricket_joint_bat_bowl()].
#' @param team1,team2 Character vectors of team names (or `team|gender|team_type`
#'   keys); automatically normalized via [normalize_cricket_team_alias()].
#' @param venue Optional character vector of venue names (or `venue|gender`
#'   keys). Defaults to neutral (`0` venue effect).
#' @param league Optional character vector of league keys or event names.
#' @param home_team Optional character vector naming the home side (matching
#'   `team1` -> `+1`, `team2` -> `-1`, otherwise `0`) OR a numeric vector in
#'   `{-1, 0, +1}` indicating Team 1 home advantage.
#' @param kappa_runs Epistemic variance tempering multiplier for `dr_t`
#'   (`delta_runs / sqrt(1 + kappa_runs * var_r)`, default `40`).
#' @param kappa_wkts Epistemic variance tempering multiplier for `dw_t`
#'   (`delta_wkts / sqrt(1 + kappa_wkts * var_w)`, default `10`).
#' @param gender Optional character vector (`"male"` / `"female"`). Inferred
#'   automatically when `NULL`.
#' @param team_type Optional character vector (`"international"` / `"club"`).
#'   Inferred automatically when `NULL`.
#' @return A `data.frame` with one row per matchup containing `dr_t`, `dw_t`,
#'   `delta_runs`, `delta_wkts`, `var_r`, `var_w`, `pred_runs_t1_inn1`,
#'   `pred_runs_t2_inn1`, `pred_wkts_t1_inn1`, `pred_wkts_t2_inn1`, and per-team
#'   `bat_runs`, `bowl_runs`, `bat_wkts`, `bowl_wkts`, `net_runs`, `net_wkts`.
#' @export
predict_cricket_joint_match <- function(fit,
                                        team1,
                                        team2,
                                        venue = NULL,
                                        league = NULL,
                                        home_team = NULL,
                                        kappa_runs = 40,
                                        kappa_wkts = 10,
                                        gender = NULL,
                                        team_type = NULL) {
  if (!inherits(fit, "cricket_joint_bat_bowl")) {
    stop("`fit` must be a 'cricket_joint_bat_bowl' object from fit_cricket_joint_bat_bowl().", call. = FALSE)
  }
  n <- max(length(team1), length(team2))
  if (n == 0L) {
    return(data.frame(
      team1 = character(0L), team2 = character(0L),
      dr_t = numeric(0L), dw_t = numeric(0L),
      delta_runs = numeric(0L), delta_wkts = numeric(0L),
      var_r = numeric(0L), var_w = numeric(0L),
      pred_runs_t1_inn1 = numeric(0L), pred_runs_t2_inn1 = numeric(0L),
      pred_wkts_t1_inn1 = numeric(0L), pred_wkts_t2_inn1 = numeric(0L),
      team1_bat_runs = numeric(0L), team1_bowl_runs = numeric(0L),
      team1_bat_wkts = numeric(0L), team1_bowl_wkts = numeric(0L),
      team1_net_runs = numeric(0L), team1_net_wkts = numeric(0L),
      team2_bat_runs = numeric(0L), team2_bowl_runs = numeric(0L),
      team2_bat_wkts = numeric(0L), team2_bowl_wkts = numeric(0L),
      team2_net_runs = numeric(0L), team2_net_wkts = numeric(0L),
      stringsAsFactors = FALSE
    ))
  }

  t1_raw <- rep_len(as.character(team1), n)
  t2_raw <- rep_len(as.character(team2), n)
  t1 <- ifelse(grepl("|", t1_raw, fixed = TRUE), t1_raw, normalize_cricket_team_alias(t1_raw))
  t2 <- ifelse(grepl("|", t2_raw, fixed = TRUE), t2_raw, normalize_cricket_team_alias(t2_raw))

  lg_in <- if (is.null(league)) rep(NA_character_, n) else rep_len(as.character(league), n)
  ven_in <- if (is.null(venue)) rep(NA_character_, n) else rep_len(as.character(venue), n)

  # Infer gender & team_type when not explicitly supplied
  if (is.null(gender)) {
    g_v <- ifelse(
      grepl("^female\\|", tolower(ifelse(is.na(lg_in), "", lg_in))) |
        grepl("\\s+women$", t1, ignore.case = TRUE) |
        grepl("\\s+women$", t2, ignore.case = TRUE),
      "female", "male"
    )
  } else {
    g_v <- tolower(trimws(rep_len(as.character(gender), n)))
    g_v[is.na(g_v) | !nzchar(g_v)] <- "male"
  }

  if (is.null(team_type)) {
    tt_v <- ifelse(
      grepl("\\|club\\|", tolower(ifelse(is.na(lg_in), "", lg_in))),
      "club", "international"
    )
  } else {
    tt_v <- .jbb_normalize_team_type(rep_len(as.character(team_type), n))
  }

  s1 <- .jbb_lookup_team(fit, t1, g_v, tt_v)
  s2 <- .jbb_lookup_team(fit, t2, g_v, tt_v)

  # Resolve home advantage indicator from Team 1 perspective
  if (is.null(home_team)) {
    home_t1 <- rep(0.0, n)
  } else if (is.numeric(home_team)) {
    home_t1 <- rep_len(as.numeric(home_team), n)
    home_t1[!is.finite(home_t1)] <- 0.0
  } else {
    ht <- .jbb_strip_women_suffix(normalize_cricket_team_alias(rep_len(as.character(home_team), n)))
    t1_nm <- ifelse(grepl("|", t1, fixed = TRUE), sub("\\|.*$", "", t1), .jbb_strip_women_suffix(t1))
    t2_nm <- ifelse(grepl("|", t2, fixed = TRUE), sub("\\|.*$", "", t2), .jbb_strip_women_suffix(t2))
    home_t1 <- ifelse(!is.na(ht) & ht == t1_nm, 1.0,
                      ifelse(!is.na(ht) & ht == t2_nm, -1.0, 0.0))
  }

  # Venue effect lookup
  ven_r <- rep(0.0, n)
  ven_w <- rep(0.0, n)
  if (!is.null(venue) && nrow(fit$venues) > 0L) {
    vk1 <- trimws(ven_in)
    vk2 <- paste0(vk1, "|", g_v)
    m_v <- match(vk1, fit$venues$venue_key)
    miss_v <- is.na(m_v)
    if (any(miss_v)) m_v[miss_v] <- match(vk2[miss_v], fit$venues$venue_key)
    hit_v <- !is.na(m_v)
    if (any(hit_v)) {
      ven_r[hit_v] <- fit$venues$ven_runs[m_v[hit_v]]
      ven_w[hit_v] <- fit$venues$ven_wkts[m_v[hit_v]]
    }
  }

  # League effect lookup
  lg_r <- rep(0.0, n)
  lg_w <- rep(0.0, n)
  if (nrow(fit$leagues) > 0L) {
    lk_direct <- ifelse(is.na(lg_in) | !nzchar(trimws(lg_in)), paste0(g_v, "|", tt_v), trimws(lg_in))
    m_l <- match(lk_direct, fit$leagues$league_key)
    miss_l <- is.na(m_l)
    if (any(miss_l)) {
      lk_clean <- .jbb_clean_league_key(g_v[miss_l], tt_v[miss_l], ifelse(is.na(lg_in[miss_l]), "", lg_in[miss_l]))
      m_l[miss_l] <- match(lk_clean, fit$leagues$league_key)
    }
    hit_l <- !is.na(m_l)
    if (any(hit_l)) {
      lg_r[hit_l] <- fit$leagues$lg_runs[m_l[hit_l]]
      lg_w[hit_l] <- fit$leagues$lg_wkts[m_l[hit_l]]
    }
  }

  # Per-gender intercept and home effect lookup (falls back cleanly for legacy fits)
  def_bh_r <- if ("home_bat" %in% names(fit$fixed_runs)) as.numeric(fit$fixed_runs[["home_bat"]]) else 0.0
  def_bh_w <- if ("home_bat" %in% names(fit$fixed_wkts)) as.numeric(fit$fixed_wkts[["home_bat"]]) else 0.0
  def_mu_r <- as.numeric(fit$intercept_runs)
  def_mu_w <- as.numeric(fit$intercept_wkts)

  mu0_r <- rep(def_mu_r, n)
  mu0_w <- rep(def_mu_w, n)
  b_home_r <- rep(def_bh_r, n)
  b_home_w <- rep(def_bh_w, n)
  if (!is.null(fit$intercept_runs_by_gender)) {
    mg <- match(g_v, names(fit$intercept_runs_by_gender))
    hit_g <- !is.na(mg)
    if (any(hit_g)) mu0_r[hit_g] <- as.numeric(fit$intercept_runs_by_gender[mg[hit_g]])
  }
  if (!is.null(fit$intercept_wkts_by_gender)) {
    mg <- match(g_v, names(fit$intercept_wkts_by_gender))
    hit_g <- !is.na(mg)
    if (any(hit_g)) mu0_w[hit_g] <- as.numeric(fit$intercept_wkts_by_gender[mg[hit_g]])
  }
  if (!is.null(fit$fixed_runs_by_gender)) {
    for (gn in unique(g_v)) {
      fr_g <- fit$fixed_runs_by_gender[[gn]]
      if (!is.null(fr_g) && ("home_bat" %in% names(fr_g))) {
        b_home_r[g_v == gn] <- as.numeric(fr_g[["home_bat"]])
      }
    }
  }
  if (!is.null(fit$fixed_wkts_by_gender)) {
    for (gn in unique(g_v)) {
      fw_g <- fit$fixed_wkts_by_gender[[gn]]
      if (!is.null(fw_g) && ("home_bat" %in% names(fw_g))) {
        b_home_w[g_v == gn] <- as.numeric(fw_g[["home_bat"]])
      }
    }
  }

  delta_runs <- s1$net_runs - s2$net_runs
  delta_wkts <- s1$net_wkts - s2$net_wkts
  var_r <- pmax(0.0, s1$var_bat_r + s1$var_bowl_r + s2$var_bat_r + s2$var_bowl_r)
  var_w <- pmax(0.0, s1$var_bat_w + s1$var_bowl_w + s2$var_bat_w + s2$var_bowl_w)
  dr_t <- delta_runs / sqrt(1.0 + as.numeric(kappa_runs) * var_r)
  dw_t <- delta_wkts / sqrt(1.0 + as.numeric(kappa_wkts) * var_w)

  eta_r1 <- mu0_r + lg_r + ven_r + s1$bat_runs - s2$bowl_runs + b_home_r * home_t1
  eta_r2 <- mu0_r + lg_r + ven_r + s2$bat_runs - s1$bowl_runs - b_home_r * home_t1
  eta_w1 <- mu0_w + lg_w + ven_w - s1$bat_wkts + s2$bowl_wkts + b_home_w * home_t1
  eta_w2 <- mu0_w + lg_w + ven_w - s2$bat_wkts + s1$bowl_wkts - b_home_w * home_t1

  pred_runs_t1 <- exp(pmin(7.0, pmax(0.0, eta_r1)))
  pred_runs_t2 <- exp(pmin(7.0, pmax(0.0, eta_r2)))
  pred_wkts_t1 <- exp(pmin(3.5, pmax(-2.0, eta_w1)))
  pred_wkts_t2 <- exp(pmin(3.5, pmax(-2.0, eta_w2)))

  data.frame(
    team1 = t1,
    team2 = t2,
    dr_t = dr_t,
    dw_t = dw_t,
    delta_runs = delta_runs,
    delta_wkts = delta_wkts,
    var_r = var_r,
    var_w = var_w,
    pred_runs_t1_inn1 = pred_runs_t1,
    pred_runs_t2_inn1 = pred_runs_t2,
    pred_wkts_t1_inn1 = pred_wkts_t1,
    pred_wkts_t2_inn1 = pred_wkts_t2,
    team1_bat_runs = s1$bat_runs,
    team1_bowl_runs = s1$bowl_runs,
    team1_bat_wkts = s1$bat_wkts,
    team1_bowl_wkts = s1$bowl_wkts,
    team1_net_runs = s1$net_runs,
    team1_net_wkts = s1$net_wkts,
    team2_bat_runs = s2$bat_runs,
    team2_bowl_runs = s2$bowl_runs,
    team2_bat_wkts = s2$bat_wkts,
    team2_bowl_wkts = s2$bowl_wkts,
    team2_net_runs = s2$net_runs,
    team2_net_wkts = s2$net_wkts,
    stringsAsFactors = FALSE
  )
}


# ============================================================================
# STRICTLY CAUSAL WALK-FORWARD ENGINE
# ============================================================================

#' Strictly Causal Warm-Started Walk-Forward Joint Bat/Bowl Predictions
#'
#' Generates strictly pre-match (`training match_date < cutoff <= fixture_date`,
#' zero lookahead) match predictions stepping forward every `step_days` days,
#' warm-starting each sparse-Cholesky Newton-IRLS snapshot from the prior
#' snapshot.
#'
#' Mutating any innings on or after date `T` leaves all predictions for matches
#' strictly before `T` bit-for-bit identical.
#'
#' @param innings Historical innings data frame passed to
#'   [fit_cricket_joint_bat_bowl()].
#' @param upcoming Optional data frame of matches to score (`match_date`,
#'   `team1`, `team2`, plus optional `match_id`, `venue` / `canonical_venue`,
#'   `league` / `event_name`, `home_team` / `home_side`, `gender`, `team_type`).
#'   When `NULL`, derives the match schedule from `innings` (one row per match).
#' @param step_days Integer refit cadence in days (default `14L`).
#' @param format Character. Either `"t20"` or `"odi"`.
#' @param eval_start Optional `Date` at which walk-forward evaluation begins.
#'   When `NULL`, defaults to `min(upcoming$match_date)` (if `upcoming` is
#'   provided) or the day after the `min_train_innings`-th chronological innings
#'   in `innings`.
#' @param min_train_innings Minimum strictly-prior innings required before
#'   fitting a snapshot (default `20L`).
#' @param kappa_runs,kappa_wkts Epistemic tempering constants forwarded to
#'   [predict_cricket_joint_match()] (defaults `40` and `10`).
#' @param ... Additional arguments forwarded to [fit_cricket_joint_bat_bowl()].
#' @return A `data.frame` aligned to `upcoming` (or chronological matches in
#'   `innings`) containing `match_id` (if present), `match_date`, `as_of_date`,
#'   and all columns returned by [predict_cricket_joint_match()].
#' @export
compute_cricket_joint_walkforward <- function(innings,
                                              upcoming = NULL,
                                              step_days = 14L,
                                              format = c("t20", "odi"),
                                              eval_start = NULL,
                                              min_train_innings = 20L,
                                              kappa_runs = 40,
                                              kappa_wkts = 10,
                                              ...) {
  format <- match.arg(format)
  step_days <- as.integer(step_days)
  if (!is.finite(step_days) || step_days < 1L) {
    stop("`step_days` must be a positive integer.", call. = FALSE)
  }

  inn_df <- as.data.frame(innings)
  if (!("match_date" %in% names(inn_df))) {
    stop("`innings` must contain a `match_date` column.", call. = FALSE)
  }
  inn_df$match_date <- as.Date(inn_df$match_date)

  # Build target match schedule
  if (!is.null(upcoming)) {
    sched <- as.data.frame(upcoming)
    if (!all(c("match_date", "team1", "team2") %in% names(sched))) {
      stop("`upcoming` must contain `match_date`, `team1`, and `team2`.", call. = FALSE)
    }
    sched$match_date <- as.Date(sched$match_date)
    n_sched <- nrow(sched)
    if (n_sched == 0L) {
      empty_p <- predict_cricket_joint_match(.jbb_empty_fit(format, as.Date(NA_character_), list()), character(0L), character(0L))
      return(cbind(data.frame(match_date = as.Date(character(0L)), as_of_date = as.Date(character(0L))), empty_p))
    }
    s_mid <- .jbb_extract_col(sched, c("match_id"))
    s_t1 <- as.character(sched$team1)
    s_t2 <- as.character(sched$team2)
    s_ven <- .jbb_extract_col(sched, c("canonical_venue", "venue"))
    s_lg <- .jbb_extract_col(sched, c("league", "event_name"))
    s_home <- .jbb_extract_col(sched, c("home_team", "causal_home_side", "home_side", "team1_is_home"))
    s_gen <- .jbb_extract_col(sched, c("gender"))
    s_tt <- .jbb_extract_col(sched, c("team_type"))
    s_date <- sched$match_date
  } else {
    if (nrow(inn_df) == 0L) {
      empty_p <- predict_cricket_joint_match(.jbb_empty_fit(format, as.Date(NA_character_), list()), character(0L), character(0L))
      return(cbind(data.frame(match_date = as.Date(character(0L)), as_of_date = as.Date(character(0L))), empty_p))
    }
    ord_i <- order(
      inn_df$match_date,
      if ("match_id" %in% names(inn_df)) as.character(inn_df$match_id) else seq_len(nrow(inn_df)),
      if ("innings" %in% names(inn_df)) as.integer(inn_df$innings) else rep(1L, nrow(inn_df))
    )
    inn_ord <- inn_df[ord_i, , drop = FALSE]
    if ("match_id" %in% names(inn_ord)) {
      keep_m <- !duplicated(inn_ord$match_id)
    } else {
      keep_m <- rep(TRUE, nrow(inn_ord))
    }
    sched <- inn_ord[keep_m, , drop = FALSE]
    n_sched <- nrow(sched)
    s_mid <- .jbb_extract_col(sched, c("match_id"))
    s_t1 <- as.character(.jbb_extract_col(sched, c("team1", "batting_team")))
    s_t2 <- as.character(.jbb_extract_col(sched, c("team2", "bowling_team")))
    s_ven <- .jbb_extract_col(sched, c("canonical_venue", "venue"))
    s_lg <- .jbb_extract_col(sched, c("league", "event_name"))
    s_home <- .jbb_extract_col(sched, c("home_team", "causal_home_side", "home_side", "team1_is_home", "home_bat"))
    s_gen <- .jbb_extract_col(sched, c("gender"))
    s_tt <- .jbb_extract_col(sched, c("team_type"))
    s_date <- sched$match_date
  }

  # Resolve walk-forward start date strictly without future dependence
  if (is.null(eval_start)) {
    if (!is.null(upcoming)) {
      eval_start <- min(s_date, na.rm = TRUE)
    } else {
      valid_d <- sort(inn_df$match_date[!is.na(inn_df$match_date)])
      if (length(valid_d) >= as.integer(min_train_innings)) {
        eval_start <- valid_d[as.integer(min_train_innings)] + 1L
      } else {
        eval_start <- min(s_date, na.rm = TRUE) + 1L
      }
    }
  } else {
    eval_start <- as.Date(eval_start)
  }

  max_d <- max(s_date, na.rm = TRUE)
  # Pre-allocate output frame
  out <- data.frame(
    match_date = s_date,
    as_of_date = rep(as.Date(NA_character_), n_sched),
    team1 = normalize_cricket_team_alias(s_t1),
    team2 = normalize_cricket_team_alias(s_t2),
    dr_t = rep(NA_real_, n_sched),
    dw_t = rep(NA_real_, n_sched),
    delta_runs = rep(NA_real_, n_sched),
    delta_wkts = rep(NA_real_, n_sched),
    var_r = rep(NA_real_, n_sched),
    var_w = rep(NA_real_, n_sched),
    pred_runs_t1_inn1 = rep(NA_real_, n_sched),
    pred_runs_t2_inn1 = rep(NA_real_, n_sched),
    pred_wkts_t1_inn1 = rep(NA_real_, n_sched),
    pred_wkts_t2_inn1 = rep(NA_real_, n_sched),
    team1_bat_runs = rep(NA_real_, n_sched),
    team1_bowl_runs = rep(NA_real_, n_sched),
    team1_bat_wkts = rep(NA_real_, n_sched),
    team1_bowl_wkts = rep(NA_real_, n_sched),
    team1_net_runs = rep(NA_real_, n_sched),
    team1_net_wkts = rep(NA_real_, n_sched),
    team2_bat_runs = rep(NA_real_, n_sched),
    team2_bowl_runs = rep(NA_real_, n_sched),
    team2_bat_wkts = rep(NA_real_, n_sched),
    team2_bowl_wkts = rep(NA_real_, n_sched),
    team2_net_runs = rep(NA_real_, n_sched),
    team2_net_wkts = rep(NA_real_, n_sched),
    stringsAsFactors = FALSE
  )
  if (!is.null(s_mid)) {
    out <- cbind(data.frame(match_id = s_mid, stringsAsFactors = FALSE), out)
  }

  if (!is.finite(as.numeric(eval_start)) || !is.finite(as.numeric(max_d)) || eval_start > max_d) {
    return(out)
  }

  cutoffs <- seq.Date(from = eval_start, to = max_d, by = step_days)
  pred_cols <- c(
    "dr_t", "dw_t", "delta_runs", "delta_wkts", "var_r", "var_w",
    "pred_runs_t1_inn1", "pred_runs_t2_inn1", "pred_wkts_t1_inn1", "pred_wkts_t2_inn1",
    "team1_bat_runs", "team1_bowl_runs", "team1_bat_wkts", "team1_bowl_wkts",
    "team1_net_runs", "team1_net_wkts",
    "team2_bat_runs", "team2_bowl_runs", "team2_bat_wkts", "team2_bowl_wkts",
    "team2_net_runs", "team2_net_wkts"
  )

  prev_fit <- NULL
  n_cut <- length(cutoffs)
  for (ci in seq_len(n_cut)) {
    cutoff <- cutoffs[ci]
    next_cut <- if (ci < n_cut) cutoffs[ci + 1L] else (max_d + 1L)
    pred_idx <- which(!is.na(s_date) & s_date >= cutoff & s_date < next_cut)
    if (length(pred_idx) == 0L) next

    # Strict causality: train ONLY on innings with match_date < cutoff
    tr_idx <- which(!is.na(inn_df$match_date) & inn_df$match_date < cutoff)
    if (length(tr_idx) < as.integer(min_train_innings)) next

    as_of <- cutoff - 1L
    fit <- fit_cricket_joint_bat_bowl(
      innings = inn_df[tr_idx, , drop = FALSE],
      as_of_date = as_of,
      format = format,
      prev_fit = prev_fit,
      ...
    )
    prev_fit <- fit

    pr <- predict_cricket_joint_match(
      fit = fit,
      team1 = s_t1[pred_idx],
      team2 = s_t2[pred_idx],
      venue = if (is.null(s_ven)) NULL else s_ven[pred_idx],
      league = if (is.null(s_lg)) NULL else s_lg[pred_idx],
      home_team = if (is.null(s_home)) NULL else s_home[pred_idx],
      kappa_runs = kappa_runs,
      kappa_wkts = kappa_wkts,
      gender = if (is.null(s_gen)) NULL else s_gen[pred_idx],
      team_type = if (is.null(s_tt)) NULL else s_tt[pred_idx]
    )

    out$as_of_date[pred_idx] <- as_of
    for (cc in pred_cols) {
      out[[cc]][pred_idx] <- pr[[cc]]
    }
  }

  out
}


#' Strictly Causal Gender-Split 6-Over Powerplay Joint Bat/Bowl Walk-Forward
#'
#' Computes strictly pre-match (`match_date < cutoff`) opponent-, venue-, and
#' league-adjusted 6-over T20 Powerplay (Overs 1-6) run-rate expectations and
#' batting/bowling strength ratings separately by gender (`male` vs `female`),
#' using warm-started sparse-Cholesky Poisson Ridge with canonicalized ICC
#' team identities and Full-Member / Associate tier priors (`+0.08` / `-0.08`).
#'
#' Swapping `team1` and `team2` negates `pp_dr_t` identically and swaps
#' `pp_jbb_mu_t1 <-> pp_jbb_mu_t2`. Mutating any powerplay innings on or after
#' date `T` leaves all predictions strictly before `T` bit-for-bit identical.
#'
#' @param pp_innings Data frame / `data.table` of 6-over powerplay innings
#'   records containing `match_date`, `batting_team`, `bowling_team`, `pp_runs`
#'   (or `runs_total` / `runs`), and `pp_balls` (or `legal_balls` / `balls`).
#'   Optional columns: `innings`, `gender`, `team_type`, `venue` /
#'   `canonical_venue`, `event_name` / `league`, `match_id`.
#' @param upcoming Optional data frame of matches to score (`match_date`,
#'   `team1`, `team2`, plus optional `match_id`, `gender`, `team_type`,
#'   `venue`, `event_name`). When `NULL`, derives the match schedule from
#'   `pp_innings` (one row per match).
#' @param step_days Integer refit cadence in days (default `28L`).
#' @param eval_start Optional `Date` at which walk-forward evaluation begins.
#' @param min_train_innings Minimum strictly-prior powerplay innings per gender
#'   required before fitting a snapshot (default `40L`).
#' @param hl_fast Fast decay half-life in days (default `180.0`).
#' @param hl_slow Slow decay half-life in days (default `730.0`).
#' @param w_fast Weight on fast decay kernel (default `0.55`).
#' @param lam_intl L2 penalty on International team powerplay effects
#'   (default `12.0`).
#' @param lam_club L2 penalty on Club team powerplay effects (default `22.0`).
#' @param lam_venue L2 penalty on venue powerplay effects (default `20.0`).
#' @param lam_league L2 penalty on league powerplay effects (default `15.0`).
#' @param use_tier_prior Logical. Shrink International Full Members toward
#'   `+0.08` and Associates toward `-0.08` (default `TRUE`).
#' @return A `data.frame` aligned to `upcoming` (or chronological matches in
#'   `pp_innings`) with `match_id` (if present), `match_date`, `as_of_date`,
#'   `team1`, `team2`, `pp_jbb_mu_t1`, `pp_jbb_mu_t2`, `pp_dr_t`, `pp_t1_bat`,
#'   `pp_t1_bwl`, `pp_t2_bat`, and `pp_t2_bwl`.
#' @export
fit_cricket_pp1_joint_walkforward <- function(pp_innings,
                                              upcoming = NULL,
                                              step_days = 28L,
                                              eval_start = NULL,
                                              min_train_innings = 40L,
                                              hl_fast = 180.0,
                                              hl_slow = 730.0,
                                              w_fast = 0.55,
                                              lam_intl = 12.0,
                                              lam_club = 22.0,
                                              lam_venue = 20.0,
                                              lam_league = 15.0,
                                              use_tier_prior = TRUE) {
  step_days <- as.integer(step_days)
  if (!is.finite(step_days) || step_days < 1L) {
    stop("`step_days` must be a positive integer.", call. = FALSE)
  }

  pp_df <- as.data.frame(pp_innings)
  mdate_pp <- as.Date(.jbb_extract_col(pp_df, c("match_date")))
  bat_raw <- .jbb_extract_col(pp_df, c("batting_team"))
  bwl_raw <- .jbb_extract_col(pp_df, c("bowling_team"))
  runs_raw <- .jbb_extract_col(pp_df, c("pp_runs", "runs_total", "runs"))
  balls_raw <- .jbb_extract_col(pp_df, c("pp_balls", "legal_balls", "balls"))
  if (is.null(mdate_pp) || is.null(bat_raw) || is.null(bwl_raw) ||
      is.null(runs_raw) || is.null(balls_raw)) {
    stop(
      "`pp_innings` must contain `match_date`, `batting_team`, `bowling_team`, ",
      "`pp_runs` (or `runs_total`), and `pp_balls` (or `legal_balls`).",
      call. = FALSE
    )
  }

  norm_ev <- function(x) {
    s <- tolower(trimws(as.character(x)))
    s[is.na(s)] <- "unk"
    s <- gsub("\\b(19|20)[0-9]{2}([/\\-][0-9]{2,4})?\\b", "", s, perl = TRUE)
    s <- gsub("\\s+", " ", trimws(s))
    ifelse(nzchar(s), s, "unk")
  }

  pp_clean <- data.frame(
    match_date = mdate_pp,
    bat_nm = .jbb_strip_women_suffix(normalize_cricket_team_alias(bat_raw)),
    bwl_nm = .jbb_strip_women_suffix(normalize_cricket_team_alias(bwl_raw)),
    pp_runs = as.numeric(runs_raw),
    pp_balls = as.numeric(balls_raw),
    is_i2 = as.numeric(as.integer(.jbb_extract_col(pp_df, c("innings", "innings_number"), default = rep(1L, nrow(pp_df)))) == 2L),
    gender = tolower(trimws(as.character(.jbb_extract_col(pp_df, c("gender"), default = rep("male", nrow(pp_df)))))),
    team_type = .jbb_normalize_team_type(.jbb_extract_col(pp_df, c("team_type"), default = rep("international", nrow(pp_df)))),
    ven_k = normalise_cricket_venue_key(as.character(.jbb_extract_col(pp_df, c("canonical_venue", "venue"), default = rep("", nrow(pp_df))))),
    ev_k = norm_ev(.jbb_extract_col(pp_df, c("league", "event_name"), default = rep("", nrow(pp_df)))),
    stringsAsFactors = FALSE
  )
  pp_clean$gender[is.na(pp_clean$gender) | !nzchar(pp_clean$gender)] <- "male"
  pp_clean$ven_k[is.na(pp_clean$ven_k) | !nzchar(pp_clean$ven_k)] <- "unk"
  pp_clean$is_i2[!is.finite(pp_clean$is_i2)] <- 0.0
  ok_pp <- !is.na(pp_clean$match_date) & nzchar(pp_clean$bat_nm) & nzchar(pp_clean$bwl_nm) &
    (pp_clean$bat_nm != pp_clean$bwl_nm) & is.finite(pp_clean$pp_runs) & (pp_clean$pp_runs >= 0.0) &
    is.finite(pp_clean$pp_balls) & (pp_clean$pp_balls > 0.0)
  pp_clean <- pp_clean[ok_pp, , drop = FALSE]
  pp_clean$bat_k <- paste(pp_clean$bat_nm, pp_clean$team_type, sep = "|")
  pp_clean$bwl_k <- paste(pp_clean$bwl_nm, pp_clean$team_type, sep = "|")
  pp_clean$lg_k  <- paste(pp_clean$ev_k, pp_clean$team_type, sep = "|")
  pp_clean$off_r <- log(pmin(1.05, pmax(0.45, pp_clean$pp_balls / 36.0)))

  if (!is.null(upcoming)) {
    sched <- as.data.frame(upcoming)
    if (!all(c("match_date", "team1", "team2") %in% names(sched))) {
      stop("`upcoming` must contain `match_date`, `team1`, and `team2`.", call. = FALSE)
    }
    sched$match_date <- as.Date(sched$match_date)
    s_mid <- .jbb_extract_col(sched, c("match_id"))
    s_t1_raw <- as.character(sched$team1)
    s_t2_raw <- as.character(sched$team2)
    s_date <- sched$match_date
    s_gen <- .jbb_extract_col(sched, c("gender"))
    s_tt <- .jbb_extract_col(sched, c("team_type"))
    s_ven <- .jbb_extract_col(sched, c("canonical_venue", "venue"), default = rep("", nrow(sched)))
    s_ev <- .jbb_extract_col(sched, c("league", "event_name"), default = rep("", nrow(sched)))
  } else {
    if (nrow(pp_df) == 0L) {
      return(data.frame(
        match_date = as.Date(character(0L)), as_of_date = as.Date(character(0L)),
        team1 = character(0L), team2 = character(0L),
        pp_jbb_mu_t1 = numeric(0L), pp_jbb_mu_t2 = numeric(0L), pp_dr_t = numeric(0L),
        pp_t1_bat = numeric(0L), pp_t1_bwl = numeric(0L),
        pp_t2_bat = numeric(0L), pp_t2_bwl = numeric(0L),
        stringsAsFactors = FALSE
      ))
    }
    ord_i <- order(
      mdate_pp,
      if ("match_id" %in% names(pp_df)) as.character(pp_df$match_id) else seq_len(nrow(pp_df)),
      if ("innings" %in% names(pp_df)) as.integer(pp_df$innings) else rep(1L, nrow(pp_df))
    )
    pp_ord <- pp_df[ord_i, , drop = FALSE]
    keep_m <- if ("match_id" %in% names(pp_ord)) !duplicated(pp_ord$match_id) else rep(TRUE, nrow(pp_ord))
    sched <- pp_ord[keep_m, , drop = FALSE]
    s_mid <- .jbb_extract_col(sched, c("match_id"))
    s_t1_raw <- as.character(.jbb_extract_col(sched, c("team1", "batting_team")))
    s_t2_raw <- as.character(.jbb_extract_col(sched, c("team2", "bowling_team")))
    s_date <- as.Date(sched$match_date)
    s_gen <- .jbb_extract_col(sched, c("gender"))
    s_tt <- .jbb_extract_col(sched, c("team_type"))
    s_ven <- .jbb_extract_col(sched, c("canonical_venue", "venue"), default = rep("", nrow(sched)))
    s_ev <- .jbb_extract_col(sched, c("league", "event_name"), default = rep("", nrow(sched)))
  }

  n_u <- length(s_date)
  s_t1_al <- normalize_cricket_team_alias(s_t1_raw)
  s_t2_al <- normalize_cricket_team_alias(s_t2_raw)
  s_t1 <- .jbb_strip_women_suffix(s_t1_al)
  s_t2 <- .jbb_strip_women_suffix(s_t2_al)
  if (is.null(s_gen)) {
    g_u <- ifelse(
      grepl("\\s+women('s)?$", s_t1_al, ignore.case = TRUE) |
        grepl("\\s+women('s)?$", s_t2_al, ignore.case = TRUE),
      "female", "male"
    )
  } else {
    g_u <- tolower(trimws(as.character(s_gen)))
    g_u[is.na(g_u) | !nzchar(g_u)] <- "male"
  }
  tt_u <- if (is.null(s_tt)) rep("international", n_u) else .jbb_normalize_team_type(s_tt)
  ven_u <- normalise_cricket_venue_key(as.character(s_ven))
  ven_u[is.na(ven_u) | !nzchar(ven_u)] <- "unk"
  lg_u <- paste(norm_ev(s_ev), tt_u, sep = "|")
  t1_k_u <- paste(s_t1, tt_u, sep = "|")
  t2_k_u <- paste(s_t2, tt_u, sep = "|")

  out <- data.frame(
    match_date = s_date,
    as_of_date = rep(as.Date(NA_character_), n_u),
    team1 = s_t1,
    team2 = s_t2,
    pp_jbb_mu_t1 = rep(NA_real_, n_u),
    pp_jbb_mu_t2 = rep(NA_real_, n_u),
    pp_dr_t = rep(NA_real_, n_u),
    pp_t1_bat = rep(NA_real_, n_u),
    pp_t1_bwl = rep(NA_real_, n_u),
    pp_t2_bat = rep(NA_real_, n_u),
    pp_t2_bwl = rep(NA_real_, n_u),
    stringsAsFactors = FALSE
  )
  if (!is.null(s_mid)) {
    out <- cbind(data.frame(match_id = s_mid, stringsAsFactors = FALSE), out)
  }
  if (n_u == 0L || nrow(pp_clean) == 0L) return(out)

  for (gn in unique(g_u)) {
    u_g_idx <- which(g_u == gn)
    tr_g <- pp_clean[pp_clean$gender == gn, , drop = FALSE]
    if (length(u_g_idx) == 0L || nrow(tr_g) < as.integer(min_train_innings)) next

    d_g <- s_date[u_g_idx]
    if (is.null(eval_start)) {
      if (!is.null(upcoming)) {
        ev_s <- min(d_g, na.rm = TRUE)
      } else {
        vd <- sort(tr_g$match_date)
        ev_s <- vd[min(length(vd), as.integer(min_train_innings))] + 1L
      }
    } else {
      ev_s <- as.Date(eval_start)
    }
    max_d <- max(d_g, na.rm = TRUE)
    if (!is.finite(as.numeric(ev_s)) || !is.finite(as.numeric(max_d)) || ev_s > max_d) next

    cutoffs <- seq.Date(from = ev_s, to = max_d, by = step_days)
    prev_th <- NULL
    prev_nms <- NULL
    n_cut <- length(cutoffs)

    for (ci in seq_len(n_cut)) {
      cut_d <- cutoffs[ci]
      next_d <- if (ci < n_cut) cutoffs[ci + 1L] else (max_d + 1L)
      local_p <- which(!is.na(d_g) & d_g >= cut_d & d_g < next_d)
      if (length(local_p) == 0L) next
      tr <- tr_g[tr_g$match_date < cut_d, , drop = FALSE]
      if (nrow(tr) < as.integer(min_train_innings)) next

      as_of <- cut_d - 1L
      days_ago <- pmax(0.0, as.numeric(as_of - tr$match_date))
      w_obs <- w_fast * (0.5^(days_ago / hl_fast)) + (1.0 - w_fast) * (0.5^(days_ago / hl_slow))

      teams <- sort(unique(c(tr$bat_k, tr$bwl_k)))
      vens  <- sort(unique(tr$ven_k))
      lgs   <- sort(unique(tr$lg_k))
      nt <- length(teams); nv <- length(vens); nl <- length(lgs)
      i_bat <- match(tr$bat_k, teams); i_bwl <- match(tr$bwl_k, teams)
      i_ven <- match(tr$ven_k, vens);  i_lg  <- match(tr$lg_k, lgs)
      nr <- nrow(tr); rr <- seq_len(nr)

      c_lg <- 2L; c_ven <- c_lg + nl; c_bat <- c_ven + nv; c_bwl <- c_bat + nt; c_i2 <- c_bwl + nt
      nz_i2 <- which(tr$is_i2 != 0.0)
      X <- Matrix::sparseMatrix(
        i = c(rr, rr, rr, rr, rr, nz_i2),
        j = c(rep(1L, nr), (c_lg - 1L) + i_lg, (c_ven - 1L) + i_ven, (c_bat - 1L) + i_bat,
              (c_bwl - 1L) + i_bwl, rep(c_i2, length(nz_i2))),
        x = c(rep(1.0, nr), rep(1.0, nr), rep(1.0, nr), rep(1.0, nr), rep(-1.0, nr), tr$is_i2[nz_i2]),
        dims = c(nr, c_i2)
      )
      tm_parts <- strsplit(teams, "|", fixed = TRUE)
      tm_nm <- vapply(tm_parts, `[[`, character(1L), 1L)
      tm_tt <- vapply(tm_parts, `[[`, character(1L), 2L)

      tm_lam <- ifelse(tm_tt == "international", lam_intl, lam_club)
      lam <- c(1e-3, rep(lam_league, nl), rep(lam_venue, nv), tm_lam, tm_lam, 5.0)
      mu0 <- numeric(c_i2)
      mu0[1L] <- log(max(15.0, mean(tr$pp_runs / exp(tr$off_r))))
      pr_tm <- .jbb_default_prior_val(tm_nm, tm_tt, 0.08, use_tier_prior = use_tier_prior)
      mu0[c_bat:(c_bat + nt - 1L)] <- pr_tm
      mu0[c_bwl:(c_bwl + nt - 1L)] <- pr_tm

      nms_cur <- c("int", paste0("lg:", lgs), paste0("ven:", vens),
                   paste0("bat:", teams), paste0("bwl:", teams), "i2")
      th_init <- NULL
      if (!is.null(prev_th)) {
        th_init <- mu0
        mm <- match(nms_cur, prev_nms)
        ok_m <- !is.na(mm)
        th_init[ok_m] <- prev_th[mm[ok_m]]
      }
      sol <- .jbb_solve_poisson_ridge_cholesky(
        X = X, y = tr$pp_runs, offset = tr$off_r, w = w_obs, lam = lam, mu0 = mu0,
        max_iter = if (is.null(th_init)) 15L else 5L, tol = 1e-5, theta_init = th_init
      )
      th <- sol$theta
      prev_th <- th
      prev_nms <- nms_cur

      b_int <- th[1L]
      v_lg  <- th[c_lg:(c_ven - 1L)]
      v_ven <- th[c_ven:(c_bat - 1L)]
      v_bat <- th[c_bat:(c_bwl - 1L)]
      v_bwl <- th[c_bwl:(c_i2 - 1L)]

      p_idx <- u_g_idx[local_p]
      il <- match(lg_u[p_idx], lgs);  lg_e  <- ifelse(is.na(il), 0.0, v_lg[il])
      iv <- match(ven_u[p_idx], vens); ven_e <- ifelse(is.na(iv), 0.0, v_ven[iv])
      i1 <- match(t1_k_u[p_idx], teams); i2 <- match(t2_k_u[p_idx], teams)
      pr1 <- .jbb_default_prior_val(s_t1[p_idx], tt_u[p_idx], 0.08, use_tier_prior = use_tier_prior)
      pr2 <- .jbb_default_prior_val(s_t2[p_idx], tt_u[p_idx], 0.08, use_tier_prior = use_tier_prior)
      b1 <- ifelse(is.na(i1), pr1, v_bat[i1]); w1 <- ifelse(is.na(i1), pr1, v_bwl[i1])
      b2 <- ifelse(is.na(i2), pr2, v_bat[i2]); w2 <- ifelse(is.na(i2), pr2, v_bwl[i2])

      out$as_of_date[p_idx]   <- as_of
      out$pp_jbb_mu_t1[p_idx] <- exp(pmin(6.0, pmax(0.0, b_int + lg_e + ven_e + b1 - w2)))
      out$pp_jbb_mu_t2[p_idx] <- exp(pmin(6.0, pmax(0.0, b_int + lg_e + ven_e + b2 - w1)))
      out$pp_dr_t[p_idx]      <- (b1 + w1) - (b2 + w2)
      out$pp_t1_bat[p_idx]    <- b1
      out$pp_t1_bwl[p_idx]    <- w1
      out$pp_t2_bat[p_idx]    <- b2
      out$pp_t2_bwl[p_idx]    <- w2
    }
  }

  out
}

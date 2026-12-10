# ==============================================================================
# eval_t15m_post_toss_xi_holdout.R
# Strictly Leak-Free Tune (<= 2024) vs Untouched Holdout (2025-2026) Benchmark:
# T-15m Post-Toss + Confirmed Playing-XI + Venue Pitch/Dew on T20 & ODI Cricket
# vs Betfair Exchange Closing (betfair_cricket_closing.parquet, 2% commission)
#
# Strict Anti-Leakage Guarantees:
#   1. T-15m match sheet (toss_winner, toss_decision, actual 22 players in
#      main.match_squads) is strictly known pre-ball-1 at T-15m (before Betfair
#      Closing). It is NEVER used in the True Pre-Toss (Arm 0) baseline.
#   2. ALL player ratings (pr2 snapshots + ODI unfloored backfill + cumulative
#      Bayesian-shrunk ball RAA + Phase-XI RAA + bowler spin probabilities),
#      team ratings (Elo, 28d Ridge BT, online layoff-adaptive Kalman EKF),
#      rolling prior XI (strict_prev_mid), rest days, and venue chase/scoring
#      statistics are computed STRICTLY < match_date (zero future data).
#   3. ALL learned model weights (Linear-Physics betas, 3-seed Mirrored XGBoost
#      trees, LP/XGB blend weights, humidity z-score center/scale, format chase
#      priors, L2 lambda selection, and T-15m post-toss/XI-delta/dew offset
#      coefficients) are fit STRICTLY on date < 2025-01-01, then evaluated
#      ONE-SHOT on untouched holdout date >= 2025-01-01 (2025-2026).
#   4. Exact team1/team2 orientation antisymmetry enforced in every arm.
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
  library(Matrix)
  library(xgboost)
  library(jsonlite)
})

pkg_root <- if (file.exists("DESCRIPTION")) "." else "C:/dev/bouncerverse/bouncer"
devtools::load_all(pkg_root, quiet = TRUE)

con <- DBI::dbConnect(duckdb::duckdb(), "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb", read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

t0_all <- proc.time()[[3]]
HOLD_DATE <- as.Date("2025-01-01")
TUNE_OOS_YEARS <- 2022:2024

cat("================================================================================\n")
cat("  CRICKET T-15m POST-TOSS + CONFIRMED-XI + VENUE PITCH/DEW HOLDOUT BENCHMARK\n")
cat("  Strict Split: Tune (< 2025-01-01) -> ONE-SHOT Untouched Holdout (2025-2026)\n")
cat("================================================================================\n")

# ------------------------------------------------------------------------------
# 1. Shared Math, Symmetry, Bootstrap & Betfair Helpers
# ------------------------------------------------------------------------------
clip_p <- function(p) pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p)))
lgt    <- function(p) stats::qlogis(clip_p(p))
llv    <- function(y, p) -(y * log(clip_p(p)) + (1.0 - y) * log(1.0 - clip_p(p)))

norm_team <- function(x, gender = NULL) {
  s <- tolower(trimws(as.character(x)))
  is_w <- grepl("\\b(women|woman|\\(w\\)|w\\b|wbbl|wpl|womens)\\b", s)
  if (!is.null(gender)) is_w <- is_w | (tolower(as.character(gender)) == "female")
  s <- gsub("\\b(women|woman|\\(w\\)|w|wbbl|wpl|womens|men|xi)\\b", " ", s)
  s <- trimws(gsub("\\s+", " ", gsub("[^a-z0-9]+", " ", s)))
  s <- ifelse(s == "royal challengers bangalore", "royal challengers bengaluru", s)
  s <- ifelse(s == "kings xi punjab", "punjab kings", s)
  s <- ifelse(s == "delhi daredevils", "delhi capitals", s)
  s <- ifelse(s == "rising pune supergiants", "rising pune supergiant", s)
  paste0(s, ifelse(is_w, " [w]", " [m]"))
}

mirror_d <- function(df) {
  out <- copy(df)
  nm <- names(out)
  for (c1 in grep("^(team1_|t1_)", nm, value = TRUE)) {
    c2 <- sub("^team1_", "team2_", sub("^t1_", "t2_", c1))
    if (c2 %in% nm) {
      tmp <- out[[c1]]
      out[[c1]] <- out[[c2]]
      out[[c2]] <- tmp
    }
  }
  anti_pat <- "(_diff$|_eta$|_shrunk$|_side$|^chase_x_|^toss_field_x_|^d_pr2_|^d_raa_|^d_ph_|^d_spin_|^d_xi_|^b2b_diff$|^home_x_)"
  for (dc in grep(anti_pat, nm, value = TRUE)) {
    if (is.numeric(out[[dc]])) out[[dc]] <- -out[[dc]]
  }
  if ("team1_h2h_win_pct" %in% nm) out[["team1_h2h_win_pct"]] <- 1.0 - out[["team1_h2h_win_pct"]]
  if ("team1_is_home" %in% nm) out[["team1_is_home"]] <- -out[["team1_is_home"]]
  out
}

# Antisymmetric L2-regularised logistic offset head:
#   logit(P) = offset_lgt + X %*% beta
# Exact zero-intercept mirror symmetry: (y, off, X) + (1 - y, -off, -X)
fit_offset_ridge <- function(y, off_lgt, X_mat, w = NULL, lambda = 100.0) {
  X <- as.matrix(as.data.frame(X_mat))
  storage.mode(X) <- "double"
  X[!is.finite(X)] <- 0.0
  n_obs <- nrow(X)
  p_dim <- ncol(X)
  if (is.null(w)) w <- rep(1.0, n_obs)

  # Standardize by SD over active (nonzero) entries so small-scale dense features
  # (like RAA/ball ~0.05) get proper unit scaling while sparse indicators (like
  # 5%-coverage chase_x_dew) are NOT blown up by 1/sqrt(0.05)!
  sdv <- apply(X, 2L, function(z) {
    nz <- z[is.finite(z) & abs(z) > 1e-9]
    s <- if (length(nz) >= 20L) stats::sd(nz) else stats::sd(z, na.rm = TRUE)
    if (!is.finite(s) || s < 1e-4) 1.0 else s
  })
  Xs <- sweep(X, 2L, sdv, "/")

  Xfit <- rbind(Xs, -Xs)
  ofit <- c(off_lgt, -off_lgt)
  yfit <- c(y, 1.0 - y)
  wfit <- rep(w, 2L)
  wsum <- sum(wfit)

  obj <- function(b) {
    eta <- pmin(20.0, pmax(-20.0, ofit + as.numeric(Xfit %*% b)))
    p <- stats::plogis(eta)
    -sum(wfit * (yfit * log(pmax(1e-7, p)) + (1.0 - yfit) * log(pmax(1e-7, 1.0 - p)))) / wsum +
      0.5 * (lambda / n_obs) * sum(b^2)
  }
  gr <- function(b) {
    eta <- pmin(20.0, pmax(-20.0, ofit + as.numeric(Xfit %*% b)))
    p <- stats::plogis(eta)
    as.numeric(crossprod(Xfit, wfit * (p - yfit))) / wsum + (lambda / n_obs) * b
  }
  opt <- stats::optim(rep(0.0, p_dim), obj, gr, method = "BFGS")
  beta_raw <- opt$par / sdv
  names(beta_raw) <- colnames(X)
  beta_std <- opt$par
  names(beta_std) <- colnames(X)
  list(beta_raw = beta_raw, beta_std = beta_std, sd = sdv, cols = colnames(X), lambda = lambda)
}

pred_offset_ridge <- function(fit_obj, off_lgt, X_mat) {
  X <- as.matrix(as.data.frame(X_mat)[, fit_obj$cols, drop = FALSE])
  storage.mode(X) <- "double"
  X[!is.finite(X)] <- 0.0
  shift <- as.numeric(X %*% fit_obj$beta_raw)
  list(p = stats::plogis(pmin(20.0, pmax(-20.0, off_lgt + shift))), shift = shift)
}

# Paired bootstrap 95% CI & two-sided p-value + net-2%-comm ROI
eval_arm <- function(dt, lbl, p_col, base0_col = NULL, v14_col = NULL, use_open = FALSE, n_boot = 5000L, seed = 20250101L) {
  g <- copy(dt)
  if (use_open) {
    g <- g[is.finite(bf_op1) & is.finite(bf_op2) & bf_op1 > 1.01 & bf_op2 > 1.01]
    g[, ov := 1.0 / bf_op1 + 1.0 / bf_op2]
    g <- g[ov >= 0.98 & ov <= 1.10]
    if (nrow(g) < 20L) return(NULL)
    pb <- (1.0 / g$bf_op1) / g$ov
    o1 <- g$bf_op1
    o2 <- g$bf_op2
  } else {
    pb <- g$bf_p1
    o1 <- g$bf_o1
    o2 <- g$bf_o2
  }
  n <- nrow(g)
  y <- g$team1_wins
  pm <- clip_p(g[[p_col]])
  lm <- llv(y, pm)
  lb <- llv(y, pb)
  diff_v <- lm - lb
  dll <- mean(diff_v)
  t_p <- if (stats::sd(diff_v) > 1e-12) stats::t.test(diff_v)$p.value else 1.0

  set.seed(seed)
  idx_mat <- matrix(sample.int(n, size = n * n_boot, replace = TRUE), nrow = n, ncol = n_boot)
  b_means <- colMeans(matrix(diff_v[idx_mat], nrow = n, ncol = n_boot))
  ci <- as.numeric(stats::quantile(b_means, probs = c(0.025, 0.975), names = FALSE))
  boot_p <- 2.0 * min(mean(b_means <= 0), mean(b_means >= 0))

  verdict <- if (ci[2] < 0) "BEATS MARKET" else if (ci[1] > 0) "MARKET BETTER" else "WITHIN NOISE"

  d_arm0 <- NA_real_; p_arm0 <- NA_real_
  if (!is.null(base0_col) && base0_col %in% names(g)) {
    l0 <- llv(y, g[[base0_col]])
    d_arm0 <- mean(lm - l0)
    p_arm0 <- if (stats::sd(lm - l0) > 1e-12) stats::t.test(lm - l0)$p.value else 1.0
  }
  d_v14 <- NA_real_; p_v14 <- NA_real_
  if (!is.null(v14_col) && v14_col %in% names(g)) {
    lv <- llv(y, g[[v14_col]])
    d_v14 <- mean(lm - lv)
    p_v14 <- if (stats::sd(lm - lv) > 1e-12) stats::t.test(lm - lv)$p.value else 1.0
  }

  roi_fn <- function(thr) {
    b1 <- (pm - pb >= thr) & is.finite(o1) & (o1 > 1.01) & (o1 <= 8.0)
    b2 <- ((1.0 - pm) - (1.0 - pb) >= thr) & is.finite(o2) & (o2 > 1.01) & (o2 <= 8.0)
    pnl <- c(
      ifelse(y[b1] == 1L, 0.98 * (o1[b1] - 1.0), -1.0),
      ifelse(y[b2] == 0L, 0.98 * (o2[b2] - 1.0), -1.0)
    )
    nb <- length(pnl)
    list(
      bets = nb,
      roi_pct = if (nb > 0L) 100.0 * mean(pnl) else NA_real_,
      pnl_u = if (nb > 0L) sum(pnl) else 0.0,
      p_gt0 = if (nb >= 10L && stats::sd(pnl) > 1e-12) stats::t.test(pnl, mu = 0, alternative = "greater")$p.value else NA_real_
    )
  }
  r3 <- roi_fn(0.03)
  r5 <- roi_fn(0.05)

  list(
    label = lbl, n = n,
    model_ll = mean(lm), market_ll = mean(lb), delta_ll = dll,
    ci_lo = ci[1], ci_hi = ci[2], p_t = t_p, p_boot = boot_p,
    verdict = verdict,
    d_arm0 = d_arm0, p_arm0 = p_arm0,
    d_v14 = d_v14, p_v14 = p_v14,
    r3 = r3, r5 = r5
  )
}

print_arm <- function(r) {
  if (is.null(r)) return(invisible(NULL))
  r3_s <- if (r$r3$bets > 0L) sprintf("%3db %+6.2f%% (%+6.1fu)", r$r3$bets, r$r3$roi_pct, r$r3$pnl_u) else "  0b    NA           "
  r5_s <- if (r$r5$bets > 0L) sprintf("%3db %+6.2f%% (%+6.1fu)", r$r5$bets, r$r5$roi_pct, r$r5$pnl_u) else "  0b    NA           "
  d0_s <- if (is.finite(r$d_arm0)) sprintf("dA0 %+.5f (p=%.4f)", r$d_arm0, r$p_arm0) else "                     "
  cat(sprintf(
    "  %-33s n=%4d | Mod %.5f vs BF %.5f | dLL %+.5f [%+.5f, %+.5f] p=%.4f %-13s | %s | >=3pp: %s | >=5pp: %s\n",
    r$label, r$n, r$model_ll, r$market_ll, r$delta_ll, r$ci_lo, r$ci_hi, r$p_t,
    paste0("[", r$verdict, "]"), d0_s, r3_s, r5_s
  ))
}

# ------------------------------------------------------------------------------
# 2. Load Shared Betfair 2-Way Closing/Opening Market Table + Global Metadata
# ------------------------------------------------------------------------------
bf_raw <- as.data.table(read_parquet("C:/dev/local_odds_cache/betfair/betfair_cricket_closing.parquet"))
mo <- bf_raw[market_type == "MATCH_ODDS" & is.finite(closing_fair_p) & closing_ltp > 1.0 &
             status %in% c("WINNER", "LOSER")]
mo[, n_r := .N, by = market_id]
mo2 <- mo[n_r == 2L]
mo2[, `:=`(
  bf_date = as.Date(substr(as.character(open_date), 1, 10)),
  ev_w = grepl("\\b(women|woman|\\(w\\)|wbbl|wpl|womens)\\b", tolower(event_name))
)]
mo2[, r_norm := norm_team(runner_name, ifelse(ev_w, "female", "male"))]
m_idx <- mo2[, .(
  r1 = r_norm[1], r2 = r_norm[2],
  p1 = closing_fair_p[1], p2 = closing_fair_p[2],
  o1 = closing_ltp[1], o2 = closing_ltp[2],
  op1 = opening_ltp[1], op2 = opening_ltp[2],
  s1 = status[1], s2 = status[2],
  bf_date = bf_date[1], bf_ev = event_name[1]
), by = market_id]
bf_pair <- rbind(
  m_idx[, .(market_id, bf_date, bf_ev, t1_k = r1, t2_k = r2, bf_p1 = p1, bf_o1 = o1, bf_o2 = o2,
            bf_op1 = op1, bf_op2 = op2, bf_s1 = s1, bf_s2 = s2)],
  m_idx[, .(market_id, bf_date, bf_ev, t1_k = r2, t2_k = r1, bf_p1 = p2, bf_o1 = o2, bf_o2 = o1,
            bf_op1 = op2, bf_op2 = op1, bf_s1 = s2, bf_s2 = s1)]
)

# Metadata + fixtures start_time + coords + weather + innings1/2 for venue chase stats + DOB
meta_all <- as.data.table(DBI::dbGetQuery(con, "
  SELECT m.match_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.match_type) AS match_type,
         LOWER(m.gender) AS gender, LOWER(m.team_type) AS team_type,
         m.venue AS v_m, m.team1 AS t1_m, m.team2 AS t2_m, m.event_name AS ev_m,
         m.toss_winner, LOWER(m.toss_decision) AS toss_decision, m.outcome_winner,
         f.start_time, vc.latitude, vc.longitude
  FROM cricsheet.matches m
  LEFT JOIN cricinfo.fixtures f ON CAST(m.match_id AS VARCHAR) = CAST(f.match_id AS VARCHAR)
  LEFT JOIN main.venue_coordinates vc ON m.venue = vc.venue
  WHERE LOWER(m.match_type) IN ('t20', 'it20', 'odi', 'odm')
    AND m.match_date IS NOT NULL
"))
meta_all[, `:=`(
  match_date = as.Date(match_date),
  match_year = as.integer(format(as.Date(match_date), "%Y")),
  fmt = fifelse(match_type %in% c("odi", "odm"), "odi", "t20"),
  vk  = normalise_cricket_venue_key(v_m)
)]

# Innings 1 & 2 for strictly-causal venue chase rate & 1st-innings run rate (< match_date)
inn_dt <- as.data.table(DBI::dbGetQuery(con, "
  SELECT match_id, innings, batting_team, total_runs
  FROM cricsheet.match_innings
  WHERE innings IN (1, 2) AND NOT COALESCE(is_super_over, FALSE)
"))
inn1 <- unique(inn_dt[innings == 1L, .(match_id, inn1_runs = as.numeric(total_runs))], by = "match_id")
inn2 <- unique(inn_dt[innings == 2L, .(match_id, chaser_team = batting_team)], by = "match_id")
meta_all <- merge(meta_all, inn1, by = "match_id", all.x = TRUE)
meta_all <- merge(meta_all, inn2, by = "match_id", all.x = TRUE)

# Daily weather
vw <- as.data.table(DBI::dbGetQuery(con, "
  SELECT venue, CAST(date AS DATE) AS d, humidity_mean, temp_min, temp_max, wind_max_kmh, cloud_cover
  FROM main.venue_weather_daily
"))
vw[, vk := normalise_cricket_venue_key(venue)]
vw_u <- vw[, .(
  humidity_mean = mean(humidity_mean, na.rm = TRUE),
  temp_min      = mean(temp_min, na.rm = TRUE),
  temp_max      = mean(temp_max, na.rm = TRUE),
  wind_max_kmh  = mean(wind_max_kmh, na.rm = TRUE),
  cloud_cover   = mean(cloud_cover, na.rm = TRUE)
), by = .(vk, d)]
meta_all <- merge(meta_all, vw_u, by.x = c("vk", "match_date"), by.y = c("vk", "d"), all.x = TRUE)

# Day/night indicator (strictly pre-match)
meta_all[, utc_hr := fifelse(
  !is.na(start_time) & nchar(start_time) >= 16L,
  suppressWarnings(as.numeric(substr(start_time, 12, 13)) + as.numeric(substr(start_time, 15, 16)) / 60.0),
  NA_real_
)]
meta_all[, local_hr := fifelse(is.finite(utc_hr) & is.finite(longitude), (utc_hr + longitude / 15.0) %% 24.0, NA_real_)]
meta_all[, is_night := fifelse(
  is.finite(local_hr),
  fifelse(fmt == "t20", as.numeric(local_hr >= 16.5 | local_hr < 4.0),
                        as.numeric(local_hr >= 12.0 | local_hr < 4.0)),
  NA_real_
)]
meta_all[, is_night_clean := fifelse(is.finite(is_night), is_night, 0.0)]

# Antisymmetric T-15m toss variables (+1 team1, -1 team2, 0 NA)
meta_all[, `:=`(
  toss_winner_side = fifelse(
    !is.na(toss_winner) & toss_winner == t1_m, 1.0,
    fifelse(!is.na(toss_winner) & toss_winner == t2_m, -1.0, 0.0)
  ),
  t1_bats_first = fifelse(
    !is.na(toss_winner) & !is.na(toss_decision) & toss_decision %in% c("bat", "field"),
    fifelse(toss_winner == t1_m, toss_decision == "bat", toss_decision == "field"),
    NA
  )
)]
meta_all[, `:=`(
  chasing_side    = fifelse(is.na(t1_bats_first), 0.0, fifelse(t1_bats_first, -1.0, 1.0)),
  toss_field_side = fifelse(!is.na(toss_winner) & toss_decision == "field",
                            fifelse(toss_winner == t1_m, 1.0, -1.0), 0.0),
  chaser_won      = fifelse(!is.na(outcome_winner) & !is.na(chaser_team), as.numeric(chaser_team == outcome_winner), NA_real_)
)]

# Player DOB lookup
dob_dt <- as.data.table(DBI::dbGetQuery(con, "SELECT player_id, CAST(dob AS DATE) AS dob FROM main.player_dob WHERE dob IS NOT NULL"))
dob_dt <- unique(dob_dt, by = "player_id")
setkey(dob_dt, player_id)

# Global bowler delivery stats by year for strictly-causal (< match_year) spin probability
b_yr_all <- as.data.table(DBI::dbGetQuery(con, "
  SELECT d.bowler_id, EXTRACT(YEAR FROM CAST(m.match_date AS DATE)) AS yr,
         COUNT(*) AS balls, SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wickets,
         SUM(CASE WHEN LOWER(d.wicket_kind) = 'stumped' THEN 1 ELSE 0 END) AS stumpings,
         SUM(CASE WHEN (LOWER(m.match_type) IN ('t20','it20') AND d.over <= 1) OR (LOWER(m.match_type) IN ('odi','odm') AND d.over <= 5) OR (LOWER(m.match_type) IN ('test','mdm') AND d.over <= 15) THEN 1 ELSE 0 END) AS open_over_balls,
         SUM(CASE WHEN (LOWER(m.match_type) IN ('t20','it20') AND d.over BETWEEN 6 AND 14) OR (LOWER(m.match_type) IN ('odi','odm') AND d.over BETWEEN 11 AND 39) OR (LOWER(m.match_type) IN ('test','mdm') AND d.over > 20) THEN 1 ELSE 0 END) AS mid_over_balls,
         SUM(CASE WHEN d.noballs > 0 THEN 1 ELSE 0 END) AS noballs,
         SUM(CASE WHEN d.wides > 0 THEN 1 ELSE 0 END) AS wides
  FROM cricsheet.deliveries d INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
  WHERE d.bowler_id IS NOT NULL AND m.match_date IS NOT NULL GROUP BY 1, 2
"))
sp_by_yr <- list()
for (yr_k in 2015:2026) {
  bp <- b_yr_all[yr < yr_k, .(
    balls = sum(balls), wickets = sum(wickets), stumpings = sum(stumpings),
    open_over_balls = sum(open_over_balls), mid_over_balls = sum(mid_over_balls),
    noballs = sum(noballs), wides = sum(wides)
  ), by = bowler_id]
  if (nrow(bp) > 0L) sp_by_yr[[as.character(yr_k)]] <- infer_bowler_spin_prob(bp)
}

# ------------------------------------------------------------------------------
# 3. Format Benchmark Runner (T20 & ODI)
# ------------------------------------------------------------------------------
run_format_holdout <- function(fmt_tag = c("t20", "odi")) {
  fmt_tag <- match.arg(fmt_tag)
  t_fmt0 <- proc.time()[[3]]
  cat(sprintf("\n================================================================================\n"))
  cat(sprintf("  FORMAT: %s | STRICT TUNE (< 2025-01-01) -> UNTOUCHED HOLDOUT (2025-2026)\n", toupper(fmt_tag)))
  cat(sprintf("================================================================================\n"))

  mt_sql <- if (fmt_tag == "t20") "'t20', 'it20'" else "'odi', 'odm'"
  m_sub <- copy(meta_all[fmt == fmt_tag])
  setorder(m_sub, match_date, match_id)

  # 3A. Strictly-causal (< match_date) Venue Chase Bias & 1st-Innings Score!
  # Aggregate per (vk, match_date) first so same-day matches NEVER see each other!
  v_day <- m_sub[!is.na(chaser_won), .(
    day_n        = .N,
    day_cw       = sum(chaser_won),
    day_night_n  = sum(is_night_clean > 0.5),
    day_night_cw = sum(chaser_won * (is_night_clean > 0.5)),
    day_r1_n     = sum(is.finite(inn1_runs)),
    day_r1_sum   = sum(fifelse(is.finite(inn1_runs), inn1_runs, 0.0))
  ), by = .(vk, match_date)]
  setorder(v_day, vk, match_date)
  v_day[, `:=`(
    v_prior_n        = shift(cumsum(day_n), 1L, fill = 0.0),
    v_prior_cw       = shift(cumsum(day_cw), 1L, fill = 0.0),
    v_prior_night_n  = shift(cumsum(day_night_n), 1L, fill = 0.0),
    v_prior_night_cw = shift(cumsum(day_night_cw), 1L, fill = 0.0),
    v_prior_r1_n     = shift(cumsum(day_r1_n), 1L, fill = 0.0),
    v_prior_r1_sum   = shift(cumsum(day_r1_sum), 1L, fill = 0.0)
  ), by = vk]
  v_day_lookup <- v_day[, .(vk, match_date, v_prior_n, v_prior_cw, v_prior_night_n, v_prior_night_cw, v_prior_r1_n, v_prior_r1_sum)]
  # Rolling join on match_date - 1L for exact < match_date causality even on venues without a match that day
  setkey(v_day_lookup, vk, match_date)
  # Use cumulative totals INCLUDING match_date for rolling join on (match_date - 1L)
  v_cum <- copy(v_day)
  v_cum[, `:=`(
    cum_n        = cumsum(day_n),
    cum_cw       = cumsum(day_cw),
    cum_night_n  = cumsum(day_night_n),
    cum_night_cw = cumsum(day_night_cw),
    cum_r1_n     = cumsum(day_r1_n),
    cum_r1_sum   = cumsum(day_r1_sum)
  ), by = vk]
  v_cum <- v_cum[, .(vk, match_date, cum_n, cum_cw, cum_night_n, cum_night_cw, cum_r1_n, cum_r1_sum)]
  setkey(v_cum, vk, match_date)

  m_sub[, join_date := match_date - 1L]
  j_vc <- v_cum[m_sub[, .(match_id, vk, join_date)], roll = TRUE, on = .(vk, match_date = join_date)]
  for (cc in c("cum_n", "cum_cw", "cum_night_n", "cum_night_cw", "cum_r1_n", "cum_r1_sum")) {
    j_vc[is.na(get(cc)), (cc) := 0.0]
  }
  m_sub <- merge(m_sub, j_vc[, .(match_id, v_prior_n = cum_n, v_prior_cw = cum_cw,
                                 v_prior_night_n = cum_night_n, v_prior_night_cw = cum_night_cw,
                                 v_prior_r1_n = cum_r1_n, v_prior_r1_sum = cum_r1_sum)],
                 by = "match_id", all.x = TRUE)

  # Format baseline chase rates & 1st-innings run stats fit STRICTLY on Tune (< 2025-01-01)
  p0_chase       <- mean(m_sub[match_date < HOLD_DATE]$chaser_won, na.rm = TRUE)
  p0_chase_night <- mean(m_sub[match_date < HOLD_DATE & is_night_clean > 0.5]$chaser_won, na.rm = TRUE)
  r1_mu          <- mean(m_sub[match_date < HOLD_DATE]$inn1_runs, na.rm = TRUE)
  r1_sd          <- stats::sd(m_sub[match_date < HOLD_DATE]$inn1_runs, na.rm = TRUE)
  if (!is.finite(p0_chase_night)) p0_chase_night <- p0_chase
  if (!is.finite(r1_sd) || r1_sd < 5.0) r1_sd <- 30.0

  m_sub[, `:=`(
    v_chase_rate_eb       = (v_prior_cw + 20.0 * p0_chase) / (v_prior_n + 20.0),
    v_night_chase_rate_eb = (v_prior_night_cw + 15.0 * p0_chase_night) / (v_prior_night_n + 15.0),
    v_r1_eb               = (v_prior_r1_sum + 10.0 * r1_mu) / (v_prior_r1_n + 10.0)
  )]
  m_sub[, `:=`(
    v_chase_logit_bias       = stats::qlogis(pmin(0.85, pmax(0.15, v_chase_rate_eb))) - stats::qlogis(p0_chase),
    v_night_chase_logit_bias = stats::qlogis(pmin(0.85, pmax(0.15, v_night_chase_rate_eb))) - stats::qlogis(p0_chase_night),
    z_venue_r1               = (v_r1_eb - r1_mu) / r1_sd
  )]

  # 3B. Build Confirmed XI (T-15m main.match_squads) AND Strictly-Prior Rolling XI (< match_date)
  sq_conf <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT s.match_id, s.team, s.player_id,
           CAST(m.match_date AS DATE) AS match_date,
           LOWER(m.gender) AS gender
    FROM main.match_squads s
    INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
    WHERE LOWER(m.match_type) IN (%s) AND m.match_date >= DATE '2014-01-01'
  ", mt_sql)))
  sq_conf[, `:=`(
    match_date = as.Date(match_date),
    join_date  = as.Date(match_date) - 1L,
    yr         = as.integer(format(as.Date(match_date), "%Y")),
    tm_key     = paste(team, gender, sep = "__")
  )]

  # Team-match schedule from ALL format matches (not just match_squads) for strictly-prior match lookup & rest days
  tm_sched <- rbind(
    m_sub[, .(match_id, match_date, team = t1_m, gender, tm_key = paste(t1_m, gender, sep = "__"))],
    m_sub[, .(match_id, match_date, team = t2_m, gender, tm_key = paste(t2_m, gender, sep = "__"))]
  )
  # Track which team-matches actually have Confirmed XI in main.match_squads
  sq_has <- unique(sq_conf[, .(match_id, tm_key, has_sq = TRUE)])
  tm_sched <- merge(tm_sched, sq_has, by = c("match_id", "tm_key"), all.x = TRUE)
  tm_sched[is.na(has_sq), has_sq := FALSE]

  # Strictly prior match date (rest_days) from ALL matches of tm_key
  tm_day_all <- tm_sched[, .(any_m = 1L), by = .(tm_key, match_date)]
  setorder(tm_day_all, tm_key, match_date)
  tm_day_all[, prev_any_date := shift(match_date, 1L), by = tm_key]
  tm_sched <- merge(tm_sched, tm_day_all[, .(tm_key, match_date, prev_any_date)], by = c("tm_key", "match_date"), all.x = TRUE)
  tm_sched[, rest_days := as.numeric(match_date - prev_any_date)]

  # Strictly prior match WITH squad (< match_date) for Rolling Predicted XI!
  sq_day <- unique(sq_conf[, .(tm_key, match_date, match_id)])
  setorder(sq_day, tm_key, match_date, match_id)
  sq_day_last <- sq_day[, .(last_sq_mid = match_id[.N]), by = .(tm_key, match_date)]
  setkey(sq_day_last, tm_key, match_date)

  tm_sched[, join_date := match_date - 1L]
  j_prev_sq <- sq_day_last[tm_sched[, .(match_id, tm_key, join_date)], roll = TRUE, on = .(tm_key, match_date = join_date)]
  tm_sched <- merge(tm_sched, j_prev_sq[, .(match_id, tm_key, prev_sq_mid = last_sq_mid)], by = c("match_id", "tm_key"), all.x = TRUE)

  # Expand rolling XI table: (match_id, team, match_date, gender, join_date, yr, player_id from prev_sq_mid)
  sq_by_mid <- unique(sq_conf[, .(prev_sq_mid = match_id, tm_key, player_id)])
  sq_roll <- merge(
    tm_sched[!is.na(prev_sq_mid) & match_date >= as.Date("2015-01-01"),
             .(match_id, team, gender, tm_key, match_date, join_date, yr = as.integer(format(match_date, "%Y")), prev_sq_mid)],
    sq_by_mid,
    by = c("prev_sq_mid", "tm_key"),
    allow.cartesian = TRUE
  )

  # Compute exact n_changes (Confirmed XI players NOT in Rolling XI)
  conf_k <- unique(sq_conf[, .(match_id, tm_key, player_id, in_conf = 1L)])
  roll_k <- unique(sq_roll[, .(match_id, tm_key, player_id, in_roll = 1L)])
  ov_m <- merge(conf_k, roll_k, by = c("match_id", "tm_key", "player_id"), all.x = TRUE)
  xi_chg <- ov_m[, .(
    n_conf = .N,
    n_ov   = sum(!is.na(in_roll)),
    n_chg  = sum(is.na(in_roll))
  ), by = .(match_id, tm_key)]
  # Only trust n_chg when team actually had a prior rolling XI
  has_roll_k <- unique(sq_roll[, .(match_id, tm_key, has_roll = TRUE)])
  xi_chg <- merge(xi_chg, has_roll_k, by = c("match_id", "tm_key"), all.x = TRUE)
  xi_chg[is.na(has_roll), n_chg := 0L]

  # 3C. Strictly-Causal Player Ratings (< match_date): pr2 + Cumulative RAA + Phase RAA + Spin + DOB
  snaps_db <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT player_id, LOWER(gender) AS gender, LOWER(role) AS role,
           CAST(as_at AS DATE) AS snap_date, CAST(rating AS DOUBLE) AS rating
    FROM main.player_rating_v2_snapshots
    WHERE LOWER(format) = '%s' AND as_at >= DATE '2014-01-01'
  ", fmt_tag)))
  snaps_db[, snap_date := as.Date(snap_date)]
  if (fmt_tag == "odi" && file.exists("C:/dev/bouncerverse/bouncerdata/models/odi_pr2_unfloored_backfill_2016_2022.parquet")) {
    bf_odi <- as.data.table(read_parquet("C:/dev/bouncerverse/bouncerdata/models/odi_pr2_unfloored_backfill_2016_2022.parquet"))
    bf_odi[, snap_date := as.Date(snap_date)]
    snaps <- rbindlist(list(bf_odi[snap_date < as.Date("2023-01-01")], snaps_db), use.names = TRUE)
  } else {
    snaps <- snaps_db
  }
  sw_pr2 <- dcast(snaps, player_id + gender + snap_date ~ role, value.var = "rating", fun.aggregate = mean)
  b_c <- intersect(c("batting", "batter", "bat"), names(sw_pr2))[1]
  w_c <- intersect(c("bowling", "bowler", "bowl"), names(sw_pr2))[1]
  setnames(sw_pr2, c(b_c, w_c), c("bat_r", "bwl_r"))
  setkey(sw_pr2, player_id, gender, snap_date)

  # Cumulative Bayesian-shrunk player RAA (overall + phase) strictly < match_date for BOTH T20 and ODI
  ph_case <- if (fmt_tag == "t20") {
    "CASE WHEN over_number <= 5 THEN 'pp' WHEN over_number <= 14 THEN 'mid' ELSE 'dth' END"
  } else {
    "CASE WHEN over_number <= 9 THEN 'pp' WHEN over_number <= 39 THEN 'mid' ELSE 'dth' END"
  }
  bat_ph <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT batter_id AS player_id, CAST(match_date AS DATE) AS match_date,
           %s AS phase, COUNT(*) AS balls, SUM(raa) AS sum_raa
    FROM main.cricsheet_ball_raa
    WHERE LOWER(format) = '%s' AND batter_id IS NOT NULL AND raa IS NOT NULL
    GROUP BY 1, 2, 3
  ", ph_case, fmt_tag)))
  bwl_ph <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT bowler_id AS player_id, CAST(match_date AS DATE) AS match_date,
           %s AS phase, COUNT(*) AS balls, SUM(-raa) AS sum_raa
    FROM main.cricsheet_ball_raa
    WHERE LOWER(format) = '%s' AND bowler_id IS NOT NULL AND raa IS NOT NULL
    GROUP BY 1, 2, 3
  ", ph_case, fmt_tag)))

  # Overall cumulative RAA/ball
  mk_cum_all <- function(dt_p, pseudo = 120.0) {
    a <- dt_p[, .(balls = sum(as.numeric(balls)), sum_raa = sum(as.numeric(sum_raa))), by = .(player_id, match_date)]
    setorder(a, player_id, match_date)
    a[, `:=`(cb = cumsum(balls), cr = cumsum(sum_raa)), by = player_id]
    a[, rate := cr / (cb + pseudo)]
    setkey(a, player_id, match_date)
    a[, .(player_id, match_date, rate)]
  }
  mk_cum_ph <- function(dt_p, pseudo = 80.0) {
    setorder(dt_p, player_id, phase, match_date)
    dt_p[, `:=`(cb = cumsum(as.numeric(balls)), cr = cumsum(as.numeric(sum_raa))), by = .(player_id, phase)]
    dt_p[, rate := cr / (cb + pseudo)]
    dt_p[, .(player_id, phase, match_date, rate)]
  }
  bat_all_c <- mk_cum_all(bat_ph, 120.0)
  bwl_all_c <- mk_cum_all(bwl_ph, 120.0)
  bat_ph_c  <- mk_cum_ph(bat_ph, 80.0)
  bwl_ph_c  <- mk_cum_ph(bwl_ph, 80.0)

  # Venue spin advantage strictly < match_year
  v_bwl <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT m.venue, d.bowler_id, EXTRACT(YEAR FROM CAST(m.match_date AS DATE)) AS yr,
           COUNT(*) AS balls, SUM(d.runs_total) AS runs, SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wickets
    FROM cricsheet.deliveries d INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
    WHERE LOWER(m.match_type) IN (%s) AND d.bowler_id IS NOT NULL AND m.venue IS NOT NULL
    GROUP BY 1, 2, 3
  ", mt_sql)))
  v_sp_l <- list()
  for (yr_k in 2015:2026) {
    sp <- sp_by_yr[[as.character(yr_k)]]
    if (is.null(sp)) next
    vb <- merge(v_bwl[yr < yr_k], sp[, .(bowler_id, spin_prob)], by = "bowler_id", all.x = TRUE)
    vb[is.na(spin_prob), spin_prob := 0.38]
    va <- vb[, .(
      sb = sum(balls * spin_prob), sr = sum(runs * spin_prob), sw = sum(wickets * spin_prob),
      pb = sum(balls * (1 - spin_prob)), pr = sum(runs * (1 - spin_prob)), pw = sum(wickets * (1 - spin_prob))
    ), by = venue]
    va[, venue_spin_adv := (((pr + 300 * 1.32) / (pb + 300) - (sr + 300 * 1.25) / (sb + 300)) - 0.07) +
                           12.0 * (((sw + 300 * 0.045) / (sb + 300) - (pw + 300 * 0.050) / (pb + 300)) + 0.005)]
    va[, yr := yr_k]
    v_sp_l[[as.character(yr_k)]] <- va[, .(venue, yr, venue_spin_adv)]
  }
  v_spin <- rbindlist(v_sp_l)

  # Helper: Aggregate all player-level XI features for a squad table (sq_roll or sq_conf)
  aggregate_xi_features <- function(sq_dt) {
    sq_use <- sq_dt[match_date >= as.Date("2015-01-01")]
    # 1. pr2
    j_pr2 <- sw_pr2[sq_use, roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
    f_pr2 <- j_pr2[, .(
      pr2_bat6  = if (any(is.finite(bat_r))) mean(head(sort(bat_r[is.finite(bat_r)], decreasing = TRUE), 6L)) else NA_real_,
      pr2_bwl5  = if (any(is.finite(bwl_r))) mean(head(sort(bwl_r[is.finite(bwl_r)], decreasing = TRUE), 5L)) else NA_real_,
      pr2_star1_bat = if (any(is.finite(bat_r))) max(bat_r[is.finite(bat_r)]) else NA_real_,
      pr2_star1_bwl = if (any(is.finite(bwl_r))) max(bwl_r[is.finite(bwl_r)]) else NA_real_,
      pr2_cov   = mean(is.finite(bat_r) | is.finite(bwl_r))
    ), by = .(match_id, team)]

    # 2. Overall cumulative RAA
    jb_all <- bat_all_c[sq_use, roll = TRUE, on = .(player_id, match_date = join_date)]
    jb_all[is.na(rate), rate := 0.0]
    jw_all <- bwl_all_c[sq_use, roll = TRUE, on = .(player_id, match_date = join_date)]
    jw_all[is.na(rate), rate := 0.0]
    f_raa_b <- jb_all[, .(
      raa_bat6      = mean(head(sort(rate, decreasing = TRUE), 6L)),
      raa_star1_bat = max(rate)
    ), by = .(match_id, team)]
    f_raa_w <- jw_all[, .(
      raa_bwl5      = mean(head(sort(rate, decreasing = TRUE), 5L)),
      raa_star1_bwl = max(rate)
    ), by = .(match_id, team)]

    # 3. Phase-XI RAA
    agg_ph <- function(cum_dt, pref) {
      pts <- lapply(c("pp", "mid", "dth"), function(ph) {
        cs <- cum_dt[phase == ph, .(player_id, match_date, rate)]
        setkey(cs, player_id, match_date)
        jj <- cs[sq_use, roll = TRUE, on = .(player_id, match_date = join_date)]
        jj[is.na(rate), rate := 0.0]
        aa <- jj[, .(top5 = mean(head(sort(rate, decreasing = TRUE), 5L))), by = .(match_id, team)]
        setnames(aa, "top5", paste0(pref, "_", ph))
        aa
      })
      Reduce(function(a, b) merge(a, b, by = c("match_id", "team"), all = TRUE), pts)
    }
    f_ph <- merge(agg_ph(bat_ph_c, "ph_bat"), agg_ph(bwl_ph_c, "ph_bwl"), by = c("match_id", "team"), all = TRUE)

    # 4. Spin share strictly < yr
    sp_parts <- lapply(2015:2026, function(yr_k) {
      sp <- sp_by_yr[[as.character(yr_k)]]
      sub_s <- sq_use[yr == yr_k]
      if (is.null(sp) || nrow(sub_s) == 0L) return(NULL)
      mm <- merge(sub_s, sp[, .(player_id = bowler_id, spin_prob, b_balls = balls)], by = "player_id", all.x = TRUE)
      mm[is.na(b_balls), b_balls := 0]; mm[is.na(spin_prob), spin_prob := 0.38]; mm[, bw := sqrt(pmax(0, b_balls))]
      mm[, .(xi_spin_sh = if (sum(bw) > 0) sum(bw * spin_prob) / sum(bw) else 0.38), by = .(match_id, team)]
    })
    f_spin <- rbindlist(sp_parts)

    # 5. Mean XI Age (DOB strictly fixed at birth)
    j_dob <- dob_dt[sq_use, on = "player_id"]
    j_dob[, age_y := as.numeric(match_date - dob) / 365.25]
    f_age <- j_dob[, .(
      xi_age = if (sum(is.finite(age_y)) >= 5L) mean(age_y[is.finite(age_y)]) else NA_real_
    ), by = .(match_id, team)]

    out <- Reduce(function(a, b) merge(a, b, by = c("match_id", "team"), all = TRUE),
                  list(f_pr2, f_raa_b, f_raa_w, f_ph, f_spin, f_age))
    out
  }

  cat(sprintf("  Aggregating Rolling-XI (< match_date) & Confirmed-XI (T-15m) features...\n"))
  xi_roll <- aggregate_xi_features(sq_roll)
  xi_conf <- aggregate_xi_features(sq_conf)

  # 3D. Assemble Master Dataset from RDS + Metadata + Ridge BT + Kalman EKF
  rds_path <- sprintf("C:/dev/bouncerverse/bouncerdata/models/%s_prediction_features.rds", fmt_tag)
  obj <- readRDS(rds_path)
  d <- unique(as.data.table(obj$all), by = "match_id")
  d[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]

  d <- merge(d, m_sub[, .(match_id, gender, team_type, v_m, t1_m, t2_m, ev_m,
                          is_night, is_night_clean, humidity_mean, wind_max_kmh, cloud_cover,
                          toss_winner_side, chasing_side, toss_field_side,
                          v_prior_n, v_prior_cw, v_chase_rate_eb, v_chase_logit_bias,
                          v_night_chase_logit_bias, z_venue_r1)],
             by = "match_id", all.x = TRUE)
  d <- merge(d, v_spin, by.x = c("v_m", "match_year"), by.y = c("venue", "yr"), all.x = TRUE)
  d[is.na(venue_spin_adv), venue_spin_adv := 0.0]

  # Attach rest days & confirmed-XI flags + n_changes
  tm_r1 <- tm_sched[, .(match_id, t1_m = team, gender, t1_rest = rest_days, t1_has_sq = has_sq)]
  tm_r2 <- tm_sched[, .(match_id, t2_m = team, gender, t2_rest = rest_days, t2_has_sq = has_sq)]
  d <- merge(d, unique(tm_r1, by = c("match_id", "t1_m", "gender")), by = c("match_id", "t1_m", "gender"), all.x = TRUE)
  d <- merge(d, unique(tm_r2, by = c("match_id", "t2_m", "gender")), by = c("match_id", "t2_m", "gender"), all.x = TRUE)
  d[, has_conf_xi := isTRUE(FALSE) | (fifelse(is.na(t1_has_sq), FALSE, t1_has_sq) & fifelse(is.na(t2_has_sq), FALSE, t2_has_sq))]
  d[, b2b_diff := fifelse(is.finite(t1_rest) & is.finite(t2_rest),
                          as.numeric(t1_rest <= 2) - as.numeric(t2_rest <= 2), 0.0)]

  xi_chg_m <- merge(xi_chg, unique(tm_sched[, .(match_id, tm_key, team)]), by = c("match_id", "tm_key"), all.x = TRUE)
  d <- merge(d, unique(xi_chg_m[, .(match_id, t1_m = team, t1_n_chg = as.numeric(n_chg))], by = c("match_id", "t1_m")),
             by = c("match_id", "t1_m"), all.x = TRUE)
  d <- merge(d, unique(xi_chg_m[, .(match_id, t2_m = team, t2_n_chg = as.numeric(n_chg))], by = c("match_id", "t2_m")),
             by = c("match_id", "t2_m"), all.x = TRUE)
  d[, xi_n_changes_diff := fifelse(is.finite(t1_n_chg), t1_n_chg, 0.0) - fifelse(is.finite(t2_n_chg), t2_n_chg, 0.0)]

  # Helper to attach an XI aggregate table (rolling or confirmed) with prefix "r_" or "c_"
  attach_xi <- function(dt_base, xi_tbl, tag_p) {
    cols_x <- setdiff(names(xi_tbl), c("match_id", "team"))
    dt_base <- merge(dt_base, xi_tbl, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE)
    setnames(dt_base, cols_x, paste0("t1_", tag_p, "_", cols_x))
    dt_base <- merge(dt_base, xi_tbl, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE)
    setnames(dt_base, cols_x, paste0("t2_", tag_p, "_", cols_x))
    dt_base
  }
  d <- attach_xi(d, xi_roll, "r")
  d <- attach_xi(d, xi_conf, "c")

  # Graceful fallback: when Confirmed XI is missing (e.g., post-Aug-2026 unpopulated match_squads),
  # fill c_ with r_ so confirmed arm never degrades to NA while delta = 0!
  xi_cols <- setdiff(names(xi_conf), c("match_id", "team"))
  for (side in c("t1", "t2")) {
    for (xc in xi_cols) {
      cc <- paste0(side, "_c_", xc)
      rc <- paste0(side, "_r_", xc)
      d[!is.finite(get(cc)) & is.finite(get(rc)), (cc) := get(rc)]
    }
  }

  # Compute exact antisymmetric differentials for Rolling (r_), Confirmed (c_), and Missing-Star Delta (c - r)!
  safe0 <- function(x) fifelse(is.finite(x), as.numeric(x), 0.0)
  for (xc in xi_cols) {
    d[, paste0("r_", xc, "_diff") := get(paste0("t1_r_", xc)) - get(paste0("t2_r_", xc))]
    d[, paste0("c_", xc, "_diff") := get(paste0("t1_c_", xc)) - get(paste0("t2_c_", xc))]
  }
  d[, `:=`(
    r_pr2_comp_diff = 0.55 * safe0(r_pr2_bat6_diff) + 0.45 * safe0(r_pr2_bwl5_diff),
    c_pr2_comp_diff = 0.55 * safe0(c_pr2_bat6_diff) + 0.45 * safe0(c_pr2_bwl5_diff),
    r_spin_x_venue_diff = safe0(r_xi_spin_sh_diff) * venue_spin_adv,
    c_spin_x_venue_diff = safe0(c_xi_spin_sh_diff) * venue_spin_adv,
    # Explicit missing_star_delta (Confirmed XI MINUS Rolling XI, antisymmetric!)
    d_pr2_bat6      = safe0(c_pr2_bat6_diff)      - safe0(r_pr2_bat6_diff),
    d_pr2_bwl5      = safe0(c_pr2_bwl5_diff)      - safe0(r_pr2_bwl5_diff),
    d_pr2_star1_bat = safe0(c_pr2_star1_bat_diff) - safe0(r_pr2_star1_bat_diff),
    d_pr2_star1_bwl = safe0(c_pr2_star1_bwl_diff) - safe0(r_pr2_star1_bwl_diff),
    d_raa_bat6      = safe0(c_raa_bat6_diff)      - safe0(r_raa_bat6_diff),
    d_raa_bwl5      = safe0(c_raa_bwl5_diff)      - safe0(r_raa_bwl5_diff),
    d_raa_star1_bat = safe0(c_raa_star1_bat_diff) - safe0(r_raa_star1_bat_diff),
    d_raa_star1_bwl = safe0(c_raa_star1_bwl_diff) - safe0(r_raa_star1_bwl_diff),
    d_ph_bat        = ((safe0(c_ph_bat_pp_diff) + safe0(c_ph_bat_mid_diff) + safe0(c_ph_bat_dth_diff)) -
                       (safe0(r_ph_bat_pp_diff) + safe0(r_ph_bat_mid_diff) + safe0(r_ph_bat_dth_diff))) / 3.0,
    d_ph_bwl        = ((safe0(c_ph_bwl_pp_diff) + safe0(c_ph_bwl_mid_diff) + safe0(c_ph_bwl_dth_diff)) -
                       (safe0(r_ph_bwl_pp_diff) + safe0(r_ph_bwl_mid_diff) + safe0(r_ph_bwl_dth_diff))) / 3.0,
    d_spin_sh       = safe0(c_xi_spin_sh_diff) - safe0(r_xi_spin_sh_diff),
    d_spin_x_venue  = (safe0(c_xi_spin_sh_diff) - safe0(r_xi_spin_sh_diff)) * venue_spin_adv,
    d_xi_age        = safe0(c_xi_age_diff) - safe0(r_xi_age_diff)
  )]
  # Only allow missing_star_delta when both teams had a rolling XI & confirmed XI
  d[has_conf_xi == FALSE, `:=`(
    d_pr2_bat6 = 0, d_pr2_bwl5 = 0, d_pr2_star1_bat = 0, d_pr2_star1_bwl = 0,
    d_raa_bat6 = 0, d_raa_bwl5 = 0, d_raa_star1_bat = 0, d_raa_star1_bwl = 0,
    d_ph_bat = 0, d_ph_bwl = 0, d_spin_sh = 0, d_spin_x_venue = 0, d_xi_age = 0, xi_n_changes_diff = 0
  )]

  d <- as.data.table(prepare_prediction_features(as.data.frame(d)))
  d <- d[!is.na(team1_wins)]
  d[, `:=`(
    is_club   = as.numeric(tolower(as.character(team_type)) == "club"),
    is_female = as.numeric(tolower(as.character(gender)) == "female"),
    team1_id  = paste(t1_m, tolower(gender), tolower(team_type), sep = "__"),
    team2_id  = paste(t2_m, tolower(gender), tolower(team_type), sep = "__"),
    home_side = fifelse(is.finite(team1_is_home), as.numeric(team1_is_home), 0.0)
  )]
  setorder(d, match_date, match_id)
  d <- add_cricket_roster_first_features(d)

  # Tier-Informed Ridge BT (strictly 28-day causal < d0)
  FM <- tolower(c("Australia","England","India","New Zealand","Pakistan","South Africa",
                  "Sri Lanka","West Indies","Bangladesh","Zimbabwe","Ireland","Afghanistan"))
  atids <- unique(rbind(d[, .(team_id = team1_id, tn = tolower(t1_m), tt = tolower(team_type))],
                        d[, .(team_id = team2_id, tn = tolower(t2_m), tt = tolower(team_type))]), by = "team_id")
  tp <- stats::setNames(fifelse(atids$tt == "club", 0.0, fifelse(atids$tn %in% FM, 0.55, -0.45)), atids$team_id)
  cutoffs <- seq(min(d[match_year >= 2015L]$match_date), max(d$match_date), by = "28 days")
  r_l <- vector("list", length(cutoffs)); prev <- NULL
  for (i in seq_along(cutoffs)) {
    d0 <- cutoffs[i]; d1 <- if (i < length(cutoffs)) cutoffs[i + 1L] else max(d$match_date) + 1L
    sub <- d[match_date >= d0 & match_date < d1]
    if (nrow(sub) == 0L) next
    fit <- fit_cricket_ridge_bt(d, as_of_date = d0 - 1L, lambda = 5.0, tier_priors = tp, prev_fit = prev)
    if (nrow(fit$ratings) == 0L) next
    prev <- fit; rt <- fit$ratings
    m1 <- match(sub$team1_id, rt$team_id); m2 <- match(sub$team2_id, rt$team_id)
    pr1 <- fifelse(is.na(tp[sub$team1_id]), 0, unname(tp[sub$team1_id]))
    pr2 <- fifelse(is.na(tp[sub$team2_id]), 0, unname(tp[sub$team2_id]))
    th1 <- ifelse(is.na(m1), pr1, rt$bt_theta[m1]); th2 <- ifelse(is.na(m2), pr2, rt$bt_theta[m2])
    v1  <- ifelse(is.na(m1), 1 / fit$lambda, rt$bt_var[m1]); v2 <- ifelse(is.na(m2), 1 / fit$lambda, rt$bt_var[m2])
    eta <- (th1 - th2) + fit$home_adv * sub$home_side
    r_l[[i]] <- data.table(match_id = sub$match_id, rt_diff = th1 - th2, rt_eta = eta, rt_vsum = v1 + v2)
  }
  d <- merge(d, rbindlist(r_l), by = "match_id", all.x = TRUE)
  setorder(d, match_date, match_id)

  # Online Layoff-Adaptive Dual Kalman EKF (strictly chronological after each match)
  d <- add_cricket_adaptive_kalman_features(d)

  # Humidity z-score fit STRICTLY on Tune (< 2025-01-01)
  h_mu <- mean(d[match_date < HOLD_DATE]$humidity_mean, na.rm = TRUE)
  h_sd <- stats::sd(d[match_date < HOLD_DATE]$humidity_mean, na.rm = TRUE)
  if (!is.finite(h_sd) || h_sd < 1e-3) h_sd <- 15.0
  d[, z_hum := fifelse(is.finite(humidity_mean), (humidity_mean - h_mu) / h_sd, 0.0)]

  # Antisymmetric T-15m Toss x Venue Chase Bias x Pitch/Dew interaction features
  d[, `:=`(
    chase_x_venue_bias       = chasing_side * v_chase_logit_bias,
    chase_x_night            = chasing_side * is_night_clean,
    chase_x_venue_night_bias = chasing_side * is_night_clean * v_night_chase_logit_bias,
    chase_x_dew              = chasing_side * is_night_clean * z_hum,
    chase_x_pitch_score      = chasing_side * z_venue_r1,
    chase_x_club             = chasing_side * is_club,
    toss_field_x_night       = toss_field_side * is_night_clean,
    toss_field_x_venue_bias  = toss_field_side * v_chase_logit_bias
  )]

  # 3E. Define Clean Feature Sets for Every Arm (Zero Leakage!)
  # Base RDS numeric columns (strictly pre-toss, rolling past matches only)
  rds_pre_cols <- intersect(c(
    "elo_diff_result", "elo_diff_roster", "elo_diff_shrunk",
    "team1_elo_scaled", "team2_elo_scaled", "match_quality",
    "form_diff", "team1_form", "team2_form", "h2h_advantage", "h2h_matches",
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "overall_bat_advantage", "overall_bowl_advantage",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "venue_avg_score", "venue_chase_success_rate", "venue_high_scoring",
    "venue_run_skill", "venue_wicket_skill", "venue_boundary", "venue_dot",
    "elo_form_interaction", "bat_advantage_high_scoring", "total_advantage",
    "is_knockout", "team1_is_home", "is_club", "is_female",
    "rt_diff", "rt_eta", "rt_vsum",
    "kal_diff", "kal_eta", "kal_vsum", "kal_burst_diff", "kal_fast_eta"
  ), names(d))

  # Rolling-XI features (STRICTLY PRE-TOSS, < match_date!)
  roll_xi_cols <- intersect(c(
    "r_pr2_bat6_diff", "r_pr2_bwl5_diff", "r_pr2_comp_diff", "r_pr2_cov_diff",
    "r_raa_bat6_diff", "r_raa_bwl5_diff", "r_raa_star1_bat_diff", "r_raa_star1_bwl_diff",
    "r_ph_bat_pp_diff", "r_ph_bat_mid_diff", "r_ph_bat_dth_diff",
    "r_ph_bwl_pp_diff", "r_ph_bwl_mid_diff", "r_ph_bwl_dth_diff",
    "r_xi_spin_sh_diff", "r_spin_x_venue_diff", "r_xi_age_diff"
  ), names(d))

  # Confirmed-XI features (T-15m named 22 players, < match_date ratings!)
  conf_xi_cols <- intersect(c(
    "c_pr2_bat6_diff", "c_pr2_bwl5_diff", "c_pr2_comp_diff", "c_pr2_cov_diff",
    "c_raa_bat6_diff", "c_raa_bwl5_diff", "c_raa_star1_bat_diff", "c_raa_star1_bwl_diff",
    "c_ph_bat_pp_diff", "c_ph_bat_mid_diff", "c_ph_bat_dth_diff",
    "c_ph_bwl_pp_diff", "c_ph_bwl_mid_diff", "c_ph_bwl_dth_diff",
    "c_xi_spin_sh_diff", "c_spin_x_venue_diff", "c_xi_age_diff"
  ), names(d))

  # v14-exact Confirmed-XI cols (what eval_v14_cricket_kalman_dew_oos.R already used)
  v14_xi_cols <- if (fmt_tag == "t20") {
    intersect(c("c_pr2_bat6_diff", "c_pr2_bwl5_diff", "c_pr2_comp_diff", "c_pr2_cov_diff",
                "c_ph_bat_pp_diff", "c_ph_bat_mid_diff", "c_ph_bat_dth_diff",
                "c_ph_bwl_pp_diff", "c_ph_bwl_mid_diff", "c_ph_bwl_dth_diff"), names(d))
  } else {
    intersect(c("c_pr2_bat6_diff", "c_pr2_bwl5_diff", "c_pr2_comp_diff", "c_pr2_cov_diff"), names(d))
  }

  # Explicit missing_star_delta + XI context features (T-15m)
  delta_xi_cols <- c(
    "d_pr2_bat6", "d_pr2_bwl5", "d_pr2_star1_bat", "d_pr2_star1_bwl",
    "d_raa_bat6", "d_raa_bwl5", "d_raa_star1_bat", "d_raa_star1_bwl",
    "d_ph_bat", "d_ph_bwl", "d_spin_sh", "d_spin_x_venue", "d_xi_age", "xi_n_changes_diff"
  )

  # Post-Toss + Venue Pitch/Dew features (T-15m)
  toss_dew_cols <- c(
    "toss_winner_side", "chasing_side", "toss_field_side",
    "chase_x_venue_bias", "chase_x_night", "chase_x_venue_night_bias",
    "chase_x_dew", "chase_x_pitch_score", "chase_x_club",
    "toss_field_x_night", "toss_field_x_venue_bias"
  )

  # Linear-Physics feature specs per arm (Intl vs Club)
  lp_intl_core <- intersect(c("elo_diff_result", "elo_diff_roster", "rt_eta", "rt_diff",
                              "kal_eta", "kal_diff", "kal_burst_diff",
                              "team1_is_home", "bat_scoring_diff", "bowl_economy_diff"), names(d))
  lp_club_core <- intersect(c("elo_diff_shrunk", "kal_eta", "kal_fast_eta", "kal_burst_diff",
                              "team1_is_home", "bat_scoring_diff", "bowl_economy_diff"), names(d))

  # Helper: Fit & predict Split Linear-Physics + 3-seed Mirrored XGBoost
  lam_c <- if (fmt_tag == "t20") 25.0 else 20.0
  fit_pred_pair <- function(tr_dt, te_dt, lp_i_cols, lp_c_cols, xgb_cols, ref_yr) {
    di <- tr_dt[is_club <= 0.5]; dc <- tr_dt[is_club > 0.5]
    fi <- if (nrow(di) >= 20L) fit_cricket_linear_physics(di, lp_i_cols, segment_col = "is_female", lambda = 8.0, halflife_years = 5.0) else NULL
    fc <- if (nrow(dc) >= 20L) fit_cricket_linear_physics(dc, lp_c_cols, segment_col = "is_female", lambda = lam_c, halflife_years = 3.5) else NULL
    p_lin <- rep(0.5, nrow(te_dt))
    ii <- which(te_dt$is_club <= 0.5); ci <- which(te_dt$is_club > 0.5)
    if (length(ii) > 0L && !is.null(fi)) p_lin[ii] <- predict_cricket_linear_physics(fi, te_dt[ii])
    if (length(ci) > 0L && !is.null(fc)) p_lin[ci] <- predict_cricket_linear_physics(fc, te_dt[ci])

    tr_m <- rbind(tr_dt, copy(mirror_d(tr_dt))[, team1_wins := 1 - team1_wins])
    w_tr <- 0.5^(pmax(0, ref_yr - 1 - tr_m$match_year) / 4.5)
    dtr  <- xgb.DMatrix(as.matrix(tr_m[, ..xgb_cols]), label = tr_m$team1_wins, weight = w_tr)
    dte1 <- xgb.DMatrix(as.matrix(te_dt[, ..xgb_cols]))
    dte2 <- xgb.DMatrix(as.matrix(mirror_d(te_dt)[, ..xgb_cols]))
    p_xgb <- numeric(nrow(te_dt))
    for (sd_i in c(42L, 101L, 777L)) {
      m <- xgb.train(list(objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
                          eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
                          min_child_weight = 25, lambda = 8.0, nthread = 8L, seed = sd_i),
                     dtr, nrounds = 220L, verbose = 0L)
      p_xgb <- p_xgb + 0.5 * (predict(m, dte1) + (1.0 - predict(m, dte2))) / 3.0
    }
    list(p_lin = p_lin, p_xgb = p_xgb)
  }

  # Feature sets for the 4 trained base architectures:
  #   Arm 0: True Pre-Toss (Rolling-XI only, no match_squads, no toss)
  #   Arm 1: v14 Baseline (eval_v14 exact feature set: Confirmed-XI pr2/phase + Kalman, no toss/delta)
  #   Arm 3: Confirmed-XI + missing_star_delta + b2b (NO toss/dew)
  #   Arm 5: Full Joint T-15m (Confirmed-XI + missing_star_delta + Toss + Venue Chase/Dew + b2b)
  arm_specs <- list(
    a0_pre  = list(lp_i = unique(c(lp_intl_core, roll_xi_cols)),
                   lp_c = unique(c(lp_club_core, roll_xi_cols)),
                   xgb  = unique(c(rds_pre_cols, roll_xi_cols))),
    a1_v14  = list(lp_i = unique(c(lp_intl_core, v14_xi_cols)),
                   lp_c = unique(c(lp_club_core, v14_xi_cols)),
                   xgb  = unique(c(rds_pre_cols, v14_xi_cols))),
    a3_xi   = list(lp_i = unique(c(lp_intl_core, conf_xi_cols, delta_xi_cols, "b2b_diff")),
                   lp_c = unique(c(lp_club_core, conf_xi_cols, delta_xi_cols, "b2b_diff")),
                   xgb  = unique(c(rds_pre_cols, conf_xi_cols, delta_xi_cols, "b2b_diff"))),
    a5_full = list(lp_i = unique(c(lp_intl_core, conf_xi_cols, delta_xi_cols, setdiff(toss_dew_cols, "chase_x_dew"), "b2b_diff")),
                   lp_c = unique(c(lp_club_core, conf_xi_cols, delta_xi_cols, setdiff(toss_dew_cols, "chase_x_dew"), "b2b_diff")),
                   xgb  = unique(c(rds_pre_cols, conf_xi_cols, delta_xi_cols, toss_dew_cols, "b2b_diff")))
  )

  # ----------------------------------------------------------------------------
  # 3F. PHASE 1: STRICT TUNE VALIDATION OOS (2022-2024, ALL < 2025-01-01)
  # ----------------------------------------------------------------------------
  cat("  Phase 1: Running strictly expanding Tune OOS (2022-2024, all < 2025-01-01)...\n")
  tune_oos_l <- list()
  for (yr in TUNE_OOS_YEARS) {
    tr <- d[match_year < yr]
    te <- d[match_year == yr]
    if (nrow(te) == 0L || nrow(tr) < 200L) next
    row_dt <- data.table(match_id = te$match_id)
    for (anm in names(arm_specs)) {
      sp <- arm_specs[[anm]]
      pr <- fit_pred_pair(tr, te, sp$lp_i, sp$lp_c, sp$xgb, yr)
      row_dt[, paste0(anm, "_lin") := pr$p_lin]
      row_dt[, paste0(anm, "_xgb") := pr$p_xgb]
    }
    tune_oos_l[[as.character(yr)]] <- row_dt
  }
  tune_oos <- merge(d[match_year %in% TUNE_OOS_YEARS], rbindlist(tune_oos_l), by = "match_id")

  # Tune optimal LP vs XGB blend weights (w_lin_intl, w_lin_club) STRICTLY on Tune OOS (2022-2024)
  tune_w <- list()
  for (anm in names(arm_specs)) {
    w_seg <- numeric(2L); names(w_seg) <- c("intl", "club")
    for (ic in c(0, 1)) {
      sub <- tune_oos[is_club == ic]
      k <- if (ic == 0) "intl" else "club"
      pl <- sub[[paste0(anm, "_lin")]]; px <- sub[[paste0(anm, "_xgb")]]; yy <- sub$team1_wins
      w_seg[k] <- if (nrow(sub) >= 100L) {
        stats::optimize(function(w) mean(llv(yy, stats::plogis(w * lgt(pl) + (1 - w) * lgt(px)))), c(0.0, 1.0))$minimum
      } else {
        if (ic == 0) 0.70 else 0.50
      }
    }
    tune_w[[anm]] <- w_seg
    w_vec <- fifelse(tune_oos$is_club > 0.5, w_seg["club"], w_seg["intl"])
    tune_oos[, paste0("p_", anm) := stats::plogis(w_vec * lgt(get(paste0(anm, "_lin"))) + (1 - w_vec) * lgt(get(paste0(anm, "_xgb"))))]
  }
  cat("  Tune-selected LP weights (Intl / Club):\n")
  for (anm in names(tune_w)) {
    cat(sprintf("    %-8s: w_intl = %.3f | w_club = %.3f\n", anm, tune_w[[anm]]["intl"], tune_w[[anm]]["club"]))
  }

  # Tune Additive T-15m Re-Pricer Offset Heads strictly on Tune OOS (2022-2024) via yearly CV!
  # Heads:
  #   h_toss : Toss + Venue Chase Bias + Pitch/Dew ONLY (Arm 2)
  #   h_xi   : Confirmed-XI missing_star_delta + xi_age + b2b ONLY (Arm 3-add)
  #   h_full : Full T-15m Toss + Venue Chase/Dew + Confirmed-XI Delta + xi_age + b2b (Arm 4)
  head_specs <- list(
    h_toss = toss_dew_cols,
    h_xi   = c(delta_xi_cols, "c_xi_age_diff", "b2b_diff"),
    h_full = c(toss_dew_cols, delta_xi_cols, "c_xi_age_diff", "b2b_diff")
  )
  lam_grid <- c(25, 60, 120, 250, 500, 1000)
  tuned_heads <- list()

  for (hnm in names(head_specs)) {
    hcols <- head_specs[[hnm]]
    best_lam <- 120; best_cv_ll <- Inf
    for (lam_try in lam_grid) {
      cv_p <- rep(NA_real_, nrow(tune_oos))
      for (yr_val in TUNE_OOS_YEARS) {
        i_tr <- which(tune_oos$match_year != yr_val)
        i_va <- which(tune_oos$match_year == yr_val)
        f_cv <- fit_offset_ridge(
          y       = tune_oos$team1_wins[i_tr],
          off_lgt = lgt(tune_oos$p_a0_pre[i_tr]),
          X_mat   = tune_oos[i_tr, ..hcols],
          lambda  = lam_try
        )
        cv_p[i_va] <- pred_offset_ridge(f_cv, lgt(tune_oos$p_a0_pre[i_va]), tune_oos[i_va, ..hcols])$p
      }
      cv_ll <- mean(llv(tune_oos$team1_wins, cv_p))
      if (cv_ll < best_cv_ll) { best_cv_ll <- cv_ll; best_lam <- lam_try }
    }
    # Store strictly CV OOS predictions on Tune for unbiased Tune ensemble weighting
    cv_p_best <- rep(NA_real_, nrow(tune_oos))
    for (yr_val in TUNE_OOS_YEARS) {
      i_tr <- which(tune_oos$match_year != yr_val)
      i_va <- which(tune_oos$match_year == yr_val)
      f_cv <- fit_offset_ridge(tune_oos$team1_wins[i_tr], lgt(tune_oos$p_a0_pre[i_tr]), tune_oos[i_tr, ..hcols], lambda = best_lam)
      cv_p_best[i_va] <- pred_offset_ridge(f_cv, lgt(tune_oos$p_a0_pre[i_va]), tune_oos[i_va, ..hcols])$p
    }
    tune_oos[, paste0("p_", hnm) := cv_p_best]

    # Fit FINAL frozen head on ALL Tune OOS (2022-2024, strictly < 2025-01-01) with best_lam
    w_rec <- 0.5^(pmax(0, 2024 - tune_oos$match_year) / 3.0)
    tuned_heads[[hnm]] <- fit_offset_ridge(
      y       = tune_oos$team1_wins,
      off_lgt = lgt(tune_oos$p_a0_pre),
      X_mat   = tune_oos[, ..hcols],
      w       = w_rec,
      lambda  = best_lam
    )
    cat(sprintf("    Head %-6s | CV best_lam=%4d (Tune CV LL=%.5f vs Arm0 %.5f, d=%+.5f)\n",
                hnm, best_lam, best_cv_ll, mean(llv(tune_oos$team1_wins, tune_oos$p_a0_pre)),
                best_cv_ll - mean(llv(tune_oos$team1_wins, tune_oos$p_a0_pre))))
  }

  # Print top learned T-15m full-head betas (strictly fit on <= 2024!)
  b_full <- tuned_heads$h_full$beta_std
  ord_b <- order(abs(b_full), decreasing = TRUE)
  cat("  Top learned standardized T-15m offset betas (strictly <= 2024):\n")
  for (j in head(ord_b, 10L)) {
    nm_j <- names(b_full)[j]
    cat(sprintf("    %-26s: std_beta=%+.4f (raw_beta=%+.4f)\n", nm_j, b_full[j], tuned_heads$h_full$beta_raw[nm_j]))
  }

  # Tune optimal blend weight between Arm 4 (Additive T-15m Re-Pricer) and Arm 5 (Joint T-15m) strictly on Tune OOS!
  w_ens_t15 <- stats::optimize(
    function(w) mean(llv(tune_oos$team1_wins, stats::plogis(w * lgt(tune_oos$p_a5_full) + (1 - w) * lgt(tune_oos$p_h_full)))),
    c(0.0, 1.0)
  )$minimum
  tune_oos[, p_a6_ens := stats::plogis(w_ens_t15 * lgt(p_a5_full) + (1 - w_ens_t15) * lgt(p_h_full))]
  cat(sprintf("  Tune-selected T-15m Ensemble weight: %.3f * Joint(Arm5) + %.3f * Additive(Arm4)\n", w_ens_t15, 1 - w_ens_t15))

  # ----------------------------------------------------------------------------
  # 3G. PHASE 2: ONE-SHOT UNTOUCHED HOLDOUT (2025-2026) WITH FROZEN <=2024 WEIGHTS!
  # ----------------------------------------------------------------------------
  cat("  Phase 2: Training FINAL base models strictly on date < 2025-01-01 & predicting 2025-2026 ONE-SHOT...\n")
  tr_final <- d[match_date < HOLD_DATE]
  te_hold  <- copy(d[match_date >= HOLD_DATE])

  for (anm in names(arm_specs)) {
    sp <- arm_specs[[anm]]
    pr <- fit_pred_pair(tr_final, te_hold, sp$lp_i, sp$lp_c, sp$xgb, ref_yr = 2025L)
    w_vec <- fifelse(te_hold$is_club > 0.5, tune_w[[anm]]["club"], tune_w[[anm]]["intl"])
    te_hold[, paste0("p_", anm) := stats::plogis(w_vec * lgt(pr$p_lin) + (1 - w_vec) * lgt(pr$p_xgb))]
  }

  # Apply FROZEN T-15m additive heads (learned strictly on <= 2024)
  for (hnm in names(head_specs)) {
    hcols <- head_specs[[hnm]]
    pred_h <- pred_offset_ridge(tuned_heads[[hnm]], lgt(te_hold$p_a0_pre), te_hold[, ..hcols])
    te_hold[, paste0("p_", hnm) := pred_h$p]
    te_hold[, paste0("sh_", hnm) := pred_h$shift]
  }
  te_hold[, p_a6_ens := stats::plogis(w_ens_t15 * lgt(p_a5_full) + (1 - w_ens_t15) * lgt(p_h_full))]

  # Bonus Diagnostic: Current hand-set R/post_toss_pricing.R constants applied to Arm 0 Pre-Toss!
  # Uses reprice_cricket_post_toss() defaults: prior_matches=20, dew_beta=0.10/0.08, xi_bat/bowl_beta=0.35, xi_age_beta=-0.045, b2b_beta=-0.095
  hand_p <- numeric(nrow(te_hold))
  for (i in seq_len(nrow(te_hold))) {
    tw_i <- if (te_hold$toss_winner_side[i] > 0.5) "team1" else if (te_hold$toss_winner_side[i] < -0.5) "team2" else NA_character_
    td_i <- if (te_hold$chasing_side[i] == 0) NA_character_ else {
      t1_chase <- te_hold$chasing_side[i] > 0
      if (identical(tw_i, "team1")) (if (t1_chase) "field" else "bat") else (if (t1_chase) "bat" else "field")
    }
    dew_i <- max(0.0, te_hold$is_night_clean[i] * te_hold$z_hum[i])
    v_raw_cr <- if (is.finite(te_hold$v_prior_n[i]) && te_hold$v_prior_n[i] > 0) {
      te_hold$v_prior_cw[i] / te_hold$v_prior_n[i]
    } else 0.50
    rp_i <- reprice_cricket_post_toss(
      p_team1_pre       = te_hold$p_a0_pre[i],
      toss_winner       = tw_i,
      toss_decision     = td_i,
      venue_chase_rate  = v_raw_cr,
      venue_matches     = te_hold$v_prior_n[i],
      dew_index         = dew_i,
      swing_index       = 0.0,
      xi_delta_team1_bat  = te_hold$d_raa_bat6[i],
      xi_delta_team1_bowl = te_hold$d_raa_bwl5[i],
      xi_delta_team2_bat  = 0.0,
      xi_delta_team2_bowl = 0.0,
      xi_age_diff       = if (is.finite(te_hold$c_xi_age_diff[i])) te_hold$c_xi_age_diff[i] else 0.0,
      b2b_diff          = te_hold$b2b_diff[i],
      format            = fmt_tag
    )
    hand_p[i] <- rp_i$p_team1
  }
  te_hold[, p_hand_rpkg := hand_p]

  # ----------------------------------------------------------------------------
  # 3H. Join Tune OOS & Untouched Holdout onto Betfair Closing/Opening
  # ----------------------------------------------------------------------------
  join_bf <- function(dt_in) {
    x <- copy(dt_in)
    x[, `:=`(t1_k = norm_team(t1_m, gender), t2_k = norm_team(t2_m, gender))]
    jb <- merge(x, bf_pair, by = c("t1_k", "t2_k"), allow.cartesian = TRUE)
    jb[, dgap := abs(as.integer(match_date - bf_date))]
    jb <- unique(unique(jb[dgap <= 2L][order(dgap)], by = "match_id"), by = "market_id")
    jb <- jb[(team1_wins == 1L & bf_s1 == "WINNER") | (team1_wins == 0L & bf_s2 == "WINNER")]
    jb
  }
  jb_tune <- join_bf(tune_oos)
  jb_hold <- join_bf(te_hold)

  # Print FULL ALL-MATCH OOS (not just Betfair) on Holdout 2025-2026
  cat(sprintf("\n--- %s FULL UNTOUCHED HOLDOUT ALL MATCHES (2025-2026, n=%d | has_conf_xi=%.1f%%) ---\n",
              toupper(fmt_tag), nrow(te_hold), 100 * mean(te_hold$has_conf_xi)))
  l_a0_all <- llv(te_hold$team1_wins, te_hold$p_a0_pre)
  for (row_i in list(
    c("Arm 0: True Pre-Toss (Rolling-XI)",    "p_a0_pre"),
    c("Arm 1: v14 Baseline (Conf-XI, noToss)","p_a1_v14"),
    c("Arm 2: Pre-Toss + Toss/Venue/Dew",     "p_h_toss"),
    c("Arm 3a: Pre-Toss + XI-Delta (Add)",    "p_h_xi"),
    c("Arm 3b: Conf-XI + Delta (Joint)",      "p_a3_xi"),
    c("Arm 4: Full T-15m Additive Re-Pricer", "p_h_full"),
    c("Arm 5: Full T-15m Joint Model",        "p_a5_full"),
    c("Arm 6: Full T-15m Ensemble (A4+A5)",   "p_a6_ens"),
    c("Diag : Hand-Set R/post_toss_pricing",  "p_hand_rpkg")
  )) {
    lm_i <- llv(te_hold$team1_wins, te_hold[[row_i[2]]])
    pv_i <- if (row_i[2] == "p_a0_pre") NA_real_ else stats::t.test(lm_i - l_a0_all)$p.value
    cat(sprintf("  %-38s | LL = %.5f | vs Arm0 %+.5f (p=%s)\n",
                row_i[1], mean(lm_i), mean(lm_i - l_a0_all),
                if (is.na(pv_i)) "  ----" else sprintf("%.4f", pv_i)))
  }

  # Print TUNE OOS (2022-2024) vs Betfair Closing (reference)
  cat(sprintf("\n--- %s TUNE OOS (2022-2024, n=%d verified vs Betfair Closing) ---\n",
              toupper(fmt_tag), nrow(jb_tune)))
  for (row_i in list(
    c("Arm 0: True Pre-Toss (Rolling-XI)",    "p_a0_pre"),
    c("Arm 1: v14 Baseline (Conf-XI, noToss)","p_a1_v14"),
    c("Arm 2: Pre-Toss + Toss/Venue/Dew",     "p_h_toss"),
    c("Arm 3b: Conf-XI + Delta (Joint)",      "p_a3_xi"),
    c("Arm 4: Full T-15m Additive",           "p_h_full"),
    c("Arm 5: Full T-15m Joint",              "p_a5_full"),
    c("Arm 6: Full T-15m Ensemble",           "p_a6_ens")
  )) {
    print_arm(eval_arm(jb_tune, row_i[1], row_i[2], base0_col = "p_a0_pre", v14_col = "p_a1_v14", use_open = FALSE))
  }

  # Print PRIMARY UNTOUCHED HOLDOUT (2025-2026) vs Betfair BALANCED OPEN (Pre-Toss Check)
  cat(sprintf("\n--- %s UNTOUCHED HOLDOUT (2025-2026) vs BETFAIR BALANCED OPEN (0.98<=ov<=1.10, PRE-TOSS) ---\n",
              toupper(fmt_tag)))
  r_open_a0 <- eval_arm(jb_hold, "Arm 0: True Pre-Toss vs OPEN", "p_a0_pre", use_open = TRUE)
  print_arm(r_open_a0)

  # Print PRIMARY UNTOUCHED HOLDOUT (2025-2026) vs BETFAIR CLOSING (ALL MATCHED)
  cat(sprintf("\n=== %s PRIMARY UNTOUCHED HOLDOUT (2025-2026, n=%d | Intl=%d, Club=%d) vs BETFAIR CLOSING ===\n",
              toupper(fmt_tag), nrow(jb_hold), sum(jb_hold$is_club == 0), sum(jb_hold$is_club == 1)))
  hold_arms <- list(
    c("Arm 0: True Pre-Toss (Rolling-XI)",    "p_a0_pre"),
    c("Arm 1: v14 Baseline (Conf-XI, noToss)","p_a1_v14"),
    c("Arm 2: Pre-Toss + Toss/Venue/Dew",     "p_h_toss"),
    c("Arm 3a: Pre-Toss + XI-Delta (Add)",    "p_h_xi"),
    c("Arm 3b: Conf-XI + Delta (Joint)",      "p_a3_xi"),
    c("Arm 4: Full T-15m Additive Re-Pricer", "p_h_full"),
    c("Arm 5: Full T-15m Joint Model",        "p_a5_full"),
    c("Arm 6: Full T-15m Ensemble (A4+A5)",   "p_a6_ens"),
    c("Diag : Hand-Set R/post_toss_pricing",  "p_hand_rpkg")
  )
  hold_res <- list()
  for (row_i in hold_arms) {
    rr <- eval_arm(jb_hold, row_i[1], row_i[2], base0_col = "p_a0_pre", v14_col = "p_a1_v14", use_open = FALSE)
    hold_res[[row_i[2]]] <- rr
    print_arm(rr)
  }

  # Quantify exact % of Close gap closed!
  g_a0  <- hold_res$p_a0_pre$delta_ll
  g_v14 <- hold_res$p_a1_v14$delta_ll
  g_ens <- hold_res$p_a6_ens$delta_ll
  g_add <- hold_res$p_h_full$delta_ll
  g_jnt <- hold_res$p_a5_full$delta_ll
  cat(sprintf("\n  [GAP CLOSURE SUMMARY — %s 2025-2026 Untouched Holdout vs Betfair Close]:\n", toupper(fmt_tag)))
  cat(sprintf("    True Pre-Toss (Arm 0) gap: %+.5f LL -> Best T-15m Ensemble (Arm 6): %+.5f LL (change %+.5f LL | %.1f%% of Arm0 gap closed)\n",
              g_a0, g_ens, g_ens - g_a0, if (g_a0 > 0) 100 * (g_a0 - g_ens) / g_a0 else NA_real_))
  cat(sprintf("    v14 Baseline  (Arm 1) gap: %+.5f LL -> Best T-15m Ensemble (Arm 6): %+.5f LL (change %+.5f LL | %.1f%% of v14 gap closed)\n",
              g_v14, g_ens, g_ens - g_v14, if (g_v14 > 0) 100 * (g_v14 - g_ens) / g_v14 else NA_real_))
  cat(sprintf("    Decomposition from Arm 0 (%+.5f): +Toss/Venue/Dew = %+.5f | +Conf-XI/Delta(Joint) = %+.5f | +Full Additive = %+.5f | +Full Joint = %+.5f\n",
              g_a0, hold_res$p_h_toss$d_arm0, hold_res$p_a3_xi$d_arm0, hold_res$p_h_full$d_arm0, hold_res$p_a5_full$d_arm0))

  # Confirmed-XI Covered Holdout Subset (excluding post-Aug-2026 matches without match_squads)
  jb_sq <- jb_hold[has_conf_xi == TRUE]
  cat(sprintf("\n--- %s CONFIRMED-XI COVERED HOLDOUT SUBSET (2025-2026, n=%d where has_conf_xi=TRUE) vs CLOSE ---\n",
              toupper(fmt_tag), nrow(jb_sq)))
  for (row_i in hold_arms[c(1, 2, 3, 5, 6, 7, 8)]) {
    print_arm(eval_arm(jb_sq, row_i[1], row_i[2], base0_col = "p_a0_pre", v14_col = "p_a1_v14", use_open = FALSE))
  }

  # Segment breakdown: International vs Franchise Club on Untouched Holdout (2025-2026)
  for (seg_nm in c("International", "Club")) {
    js <- if (seg_nm == "International") jb_hold[is_club == 0] else jb_hold[is_club == 1]
    if (nrow(js) >= 30L) {
      cat(sprintf("\n--- %s %s HOLDOUT (2025-2026, n=%d) vs BETFAIR CLOSING ---\n",
                  toupper(fmt_tag), toupper(seg_nm), nrow(js)))
      for (row_i in hold_arms[c(1, 2, 3, 5, 6, 7, 8)]) {
        print_arm(eval_arm(js, row_i[1], row_i[2], base0_col = "p_a0_pre", v14_col = "p_a1_v14", use_open = FALSE))
      }
    }
  }

  cat(sprintf("\n  [%s completed in %.1fs]\n", toupper(fmt_tag), proc.time()[[3]] - t_fmt0))
  invisible(list(
    fmt = fmt_tag,
    tune_w = tune_w,
    w_ens = w_ens_t15,
    heads = tuned_heads,
    hold_open = r_open_a0,
    hold_close = hold_res,
    n_hold = nrow(jb_hold),
    n_hold_sq = nrow(jb_sq),
    n_tune = nrow(jb_tune)
  ))
}

res_t20 <- run_format_holdout("t20")
res_odi <- run_format_holdout("odi")

cat(sprintf("\n================================================================================\n"))
cat(sprintf("  TOTAL BENCHMARK RUNTIME: %.1fs\n", proc.time()[[3]] - t0_all))
cat(sprintf("================================================================================\n"))

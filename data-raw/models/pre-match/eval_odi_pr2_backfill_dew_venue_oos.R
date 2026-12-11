# ==============================================================================
# eval_odi_pr2_backfill_dew_venue_oos.R
# Strict Untouched-Holdout OOS Benchmark:
#   1. Pre-2023 ODI `pr2` Unfloored Backfill (2003-2022 -> ~90%+ historical cov)
#      vs DuckDB 2023+ only (~27.5% cov) vs 2016-2022 semi-annual backfill.
#   2. Venue Day-Night / Regional Dew-Belt Toss Interaction + Expanding Venue
#      Day/Night Split Chase Bias + RPO-Normalized Par Score & Boundary Profile
#      on BOTH ODI and T20.
#
# Strict Anti-Leakage Discipline:
#   - ALL player ratings (pr2 snapshots + cumulative RAA/phase), team ratings
#     (Elo, 28d Ridge BT, Online Adaptive Kalman), Rolling Prior XI, and venue
#     chase/par/boundary statistics are strictly < match_date (same-day matches
#     at the same venue are aggregated by date first, then joined on date - 1).
#   - ALL tuning (LP/XGB blend weights, post-toss Ridge lambda, post-toss
#     dew/venue slopes, format baseline priors, z-score means/SDs) is fit
#     STRICTLY on Tune (<= 2023, match_date < 2024-01-01).
#   - Evaluated ONE-SHOT on Untouched Time-Forward Holdout (2024-2026) with
#     expanding yearly base refits (< yr) and FROZEN <= 2023 hyperparams/heads.
#   - Strict Pre-Toss vs Post-Toss separation:
#       * Betfair Balanced Opening (0.98 <= ov <= 1.10): True Pre-Toss arms ONLY
#         (Rolling Prior XI, zero match_squads, zero toss!).
#       * Betfair Closing: Pre-Toss arms AND Post-Toss T-15m arms (Confirmed XI
#         with < match_date ratings + Toss + Day-Night/Dew + Venue Profile).
#   - Reports exact Delta LL, paired t-test & 5000x bootstrap 95% CI, Flat ROI,
#     and 1/4 Kelly ROI (net 2% Betfair commission, odds cap <= 8.0).
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
  library(Matrix)
  library(xgboost)
})

pkg_root <- if (file.exists("DESCRIPTION")) "." else "C:/dev/bouncerverse/bouncer"
devtools::load_all(pkg_root, quiet = TRUE)

bdata <- find_bouncerdata_dir(create = FALSE)
if (is.null(bdata) || !dir.exists(bdata)) {
  bdata <- normalizePath(file.path(pkg_root, "..", "bouncerdata"), mustWork = TRUE)
}
con <- DBI::dbConnect(duckdb::duckdb(), file.path(bdata, "bouncer.duckdb"), read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

t0_all <- proc.time()[[3]]
HOLD_DATE <- as.Date("2024-01-01")
TUNE_OOS_YEARS <- 2019:2023
HOLD_YEARS <- 2024:2026

cat("================================================================================\n")
cat("  CRICKET ODI PRE-2023 pr2 BACKFILL & DAY-NIGHT DEW/VENUE OOS BENCHMARK\n")
cat("  Strict Split: Tune (< 2024-01-01) -> Untouched Holdout (2024-2026)\n")
cat("================================================================================\n")

# ------------------------------------------------------------------------------
# 1. Shared Math, Orientation Symmetry, Evaluation & 1/4 Kelly Helpers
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
  anti_pat <- paste0(
    "(_diff$|_eta$|_shrunk$|_side$|^chase_x_|^toss_field_x_|",
    "^home_x_|^elo_x_|^bwl_x_|^bat_x_|^d_pr2_|^d_raa_|^b2b_diff$)"
  )
  for (dc in grep(anti_pat, nm, value = TRUE)) {
    if (is.numeric(out[[dc]])) out[[dc]] <- -out[[dc]]
  }
  if ("team1_h2h_win_pct" %in% nm) out[["team1_h2h_win_pct"]] <- 1.0 - out[["team1_h2h_win_pct"]]
  if ("team1_is_home" %in% nm) out[["team1_is_home"]] <- -out[["team1_is_home"]]
  out
}

fit_offset_ridge <- function(y, off_lgt, X_mat, w = NULL, lambda = 120.0) {
  X <- as.matrix(as.data.frame(X_mat))
  storage.mode(X) <- "double"
  X[!is.finite(X)] <- 0.0
  n_obs <- nrow(X)
  p_dim <- ncol(X)
  if (is.null(w)) w <- rep(1.0, n_obs)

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

eval_arm <- function(dt, lbl, p_col, ref_col = NULL, use_open = FALSE,
                     odds_cap = 8.0, comm = 0.02, n_boot = 5000L, seed = 20240101L) {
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
  setorder(g, match_date, match_id)
  if (use_open) {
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

  verdict <- if (ci[2] < 0) "BEATS MARKET" else if (ci[1] > 0) "MARKET BETTER" else "WITHIN NOISE"

  d_ref <- NA_real_; p_ref <- NA_real_
  if (!is.null(ref_col) && ref_col %in% names(g)) {
    lr <- llv(y, g[[ref_col]])
    d_ref <- mean(lm - lr)
    p_ref <- if (stats::sd(lm - lr) > 1e-12) stats::t.test(lm - lr)$p.value else 1.0
  }

  # Flat ROI + 1/4 Kelly ROI (net of 2% Betfair commission, odds <= odds_cap)
  bet_metrics <- function(thr) {
    b1 <- (pm - pb >= thr) & is.finite(o1) & (o1 > 1.01) & (o1 <= odds_cap)
    b2 <- ((1.0 - pm) - (1.0 - pb) >= thr) & is.finite(o2) & (o2 > 1.01) & (o2 <= odds_cap)
    net_m <- 1.0 - comm
    pnl_flat <- c(
      ifelse(y[b1] == 1L, net_m * (o1[b1] - 1.0), -1.0),
      ifelse(y[b2] == 0L, net_m * (o2[b2] - 1.0), -1.0)
    )
    nb <- length(pnl_flat)

    # Quarter Kelly chronological simulation (stake = min(0.05, 0.25 * f_star) of current bankroll)
    # Also compute stake-weighted QK ROI (sum(pnl_k) / sum(stake_k))
    qk_stakes <- numeric(0L)
    qk_pnls <- numeric(0L)
    bank <- 1.0
    for (i in seq_len(n)) {
      if (b1[i]) {
        b_net <- net_m * (o1[i] - 1.0)
        f_star <- (pm[i] * b_net - (1.0 - pm[i])) / b_net
        if (is.finite(f_star) && f_star > 0) {
          frac <- min(0.05, 0.25 * f_star)
          st <- bank * frac
          pl <- if (y[i] == 1L) st * b_net else -st
          bank <- max(1e-6, bank + pl)
          qk_stakes <- c(qk_stakes, frac)
          qk_pnls <- c(qk_pnls, if (y[i] == 1L) frac * b_net else -frac)
        }
      } else if (b2[i]) {
        p2 <- 1.0 - pm[i]
        b_net <- net_m * (o2[i] - 1.0)
        f_star <- (p2 * b_net - (1.0 - p2)) / b_net
        if (is.finite(f_star) && f_star > 0) {
          frac <- min(0.05, 0.25 * f_star)
          st <- bank * frac
          pl <- if (y[i] == 0L) st * b_net else -st
          bank <- max(1e-6, bank + pl)
          qk_stakes <- c(qk_stakes, frac)
          qk_pnls <- c(qk_pnls, if (y[i] == 0L) frac * b_net else -frac)
        }
      }
    }
    qk_roi <- if (sum(qk_stakes) > 0) 100.0 * sum(qk_pnls) / sum(qk_stakes) else NA_real_
    qk_growth <- 100.0 * (bank - 1.0)

    list(
      bets = nb,
      flat_roi = if (nb > 0L) 100.0 * mean(pnl_flat) else NA_real_,
      flat_u = if (nb > 0L) sum(pnl_flat) else 0.0,
      p_gt0 = if (nb >= 10L && stats::sd(pnl_flat) > 1e-12) stats::t.test(pnl_flat, mu = 0, alternative = "greater")$p.value else NA_real_,
      qk_bets = length(qk_stakes),
      qk_roi = qk_roi,
      qk_growth = qk_growth
    )
  }

  r3 <- bet_metrics(0.03)
  r5 <- bet_metrics(0.05)

  list(
    label = lbl, n = n,
    model_ll = mean(lm), market_ll = mean(lb), delta_ll = dll,
    ci_lo = ci[1], ci_hi = ci[2], p_t = t_p, verdict = verdict,
    d_ref = d_ref, p_ref = p_ref, r3 = r3, r5 = r5
  )
}

print_arm <- function(r) {
  if (is.null(r)) return(invisible(NULL))
  d_s <- if (is.finite(r$d_ref)) sprintf("dRef %+.5f (p=%.4f)", r$d_ref, r$p_ref) else "                      "
  f3 <- if (r$r3$bets > 0L) sprintf("%3db Flat %+6.2f%% (%+5.1fu) QK %+6.2f%% (gr %+6.1f%%)",
                                    r$r3$bets, r$r3$flat_roi, r$r3$flat_u, r$r3$qk_roi, r$r3$qk_growth) else "  0b NA"
  f5 <- if (r$r5$bets > 0L) sprintf("%3db Flat %+6.2f%% QK %+6.2f%%",
                                    r$r5$bets, r$r5$flat_roi, r$r5$qk_roi) else "  0b NA"
  cat(sprintf(
    "  %-32s n=%4d | Mod %.5f vs BF %.5f | dLL %+.5f [%+.5f,%+.5f] p=%.4f %-13s | %s | >=3pp: %s | >=5pp: %s\n",
    r$label, r$n, r$model_ll, r$market_ll, r$delta_ll, r$ci_lo, r$ci_hi, r$p_t,
    paste0("[", r$verdict, "]"), d_s, f3, f5
  ))
}

# ------------------------------------------------------------------------------
# 2. Load Shared Betfair 2-Way Market Table + Metadata + Venue/Weather/Deliveries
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
  bf_date = bf_date[1]
), by = market_id]
bf_pair <- rbind(
  m_idx[, .(market_id, bf_date, t1_k = r1, t2_k = r2, bf_p1 = p1, bf_o1 = o1, bf_o2 = o2,
            bf_op1 = op1, bf_op2 = op2, bf_s1 = s1, bf_s2 = s2)],
  m_idx[, .(market_id, bf_date, t1_k = r2, t2_k = r1, bf_p1 = p2, bf_o1 = o2, bf_o2 = o1,
            bf_op1 = op2, bf_op2 = op1, bf_s1 = s2, bf_s2 = s1)]
)

# Venue lookups
vcm <- get_venue_country_map()
vcm_dt <- data.table(venue = names(vcm), vcm_country = unlist(vcm, use.names = FALSE))
vcm_dt[, vk := normalise_cricket_venue_key(venue)]
vcm_u <- vcm_dt[, .(vcm_country = vcm_country[1]), by = vk]

vc <- as.data.table(DBI::dbGetQuery(con, "SELECT venue, latitude, longitude FROM main.venue_coordinates"))
vc[, vk := normalise_cricket_venue_key(venue)]
vc_u <- vc[!is.na(longitude), .(latitude = mean(latitude), longitude = mean(longitude)), by = vk]

va <- as.data.table(DBI::dbGetQuery(con, "SELECT alias, country AS va_country FROM main.venue_aliases"))
va[, vk := normalise_cricket_venue_key(alias)]
va_u <- va[!is.na(va_country) & nzchar(va_country), .(va_country = va_country[1]), by = vk]

vw <- as.data.table(DBI::dbGetQuery(con, "
  SELECT venue, CAST(date AS DATE) AS d, humidity_mean, temp_min, temp_max, temp_mean
  FROM main.venue_weather_daily
"))
vw[, vk := normalise_cricket_venue_key(venue)]
vw_u <- vw[, .(
  humidity_mean = mean(humidity_mean, na.rm = TRUE),
  temp_min      = mean(temp_min, na.rm = TRUE),
  temp_mean     = mean(temp_mean, na.rm = TRUE)
), by = .(vk, d)]

# Per-match delivery boundary/six/wicket/runs totals (aggregated by match_id, used ONLY strictly < match_date!)
del_m <- as.data.table(DBI::dbGetQuery(con, "
  SELECT d.match_id,
         SUM(CASE WHEN d.wides = 0 AND d.noballs = 0 THEN 1 ELSE 0 END) AS legal_balls,
         SUM(d.runs_total) AS runs_tot,
         SUM(CASE WHEN d.is_four THEN 1 ELSE 0 END) AS fours,
         SUM(CASE WHEN d.is_six THEN 1 ELSE 0 END) AS sixes,
         SUM(CASE WHEN d.is_boundary THEN 1 ELSE 0 END) AS boundaries,
         SUM(CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wickets
  FROM cricsheet.deliveries d
  INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
  WHERE LOWER(m.match_type) IN ('odi','odm','t20','it20')
  GROUP BY 1
"))

inn_m <- as.data.table(DBI::dbGetQuery(con, "
  SELECT mi.match_id, mi.innings, mi.batting_team, mi.total_runs, mi.total_overs, mi.total_wickets
  FROM cricsheet.match_innings mi
  INNER JOIN cricsheet.matches m ON mi.match_id = m.match_id
  WHERE LOWER(m.match_type) IN ('odi','odm','t20','it20')
    AND mi.innings IN (1, 2) AND NOT COALESCE(mi.is_super_over, FALSE)
"))
inn1 <- unique(inn_m[innings == 1L, .(match_id, inn1_runs = as.numeric(total_runs),
                                      inn1_overs = as.numeric(total_overs),
                                      inn1_wkts = as.numeric(total_wickets))], by = "match_id")
inn2 <- unique(inn_m[innings == 2L, .(match_id, chaser_team = batting_team)], by = "match_id")

meta_all <- as.data.table(DBI::dbGetQuery(con, "
  SELECT m.match_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.match_type) AS match_type,
         LOWER(m.gender) AS gender, LOWER(m.team_type) AS team_type,
         m.venue AS v_m, m.team1 AS t1_m, m.team2 AS t2_m,
         m.toss_winner, LOWER(m.toss_decision) AS toss_decision, m.outcome_winner,
         COALESCE(f.start_time, cm.start_time) AS start_time,
         COALESCE(f.country, cm.country_name) AS ci_country
  FROM cricsheet.matches m
  LEFT JOIN cricinfo.fixtures f ON CAST(m.match_id AS VARCHAR) = CAST(f.match_id AS VARCHAR)
  LEFT JOIN cricinfo.matches cm ON CAST(m.match_id AS VARCHAR) = CAST(cm.match_id AS VARCHAR)
  WHERE LOWER(m.match_type) IN ('t20', 'it20', 'odi', 'odm')
    AND m.match_date IS NOT NULL
"))
meta_all[, `:=`(
  match_date = as.Date(match_date),
  match_year = as.integer(format(as.Date(match_date), "%Y")),
  fmt = fifelse(match_type %in% c("odi", "odm"), "odi", "t20"),
  vk = normalise_cricket_venue_key(v_m)
)]
meta_all <- merge(meta_all, vc_u, by = "vk", all.x = TRUE)
meta_all <- merge(meta_all, vcm_u, by = "vk", all.x = TRUE)
meta_all <- merge(meta_all, va_u, by = "vk", all.x = TRUE)
meta_all <- merge(meta_all, vw_u, by.x = c("vk", "match_date"), by.y = c("vk", "d"), all.x = TRUE)
meta_all <- merge(meta_all, inn1, by = "match_id", all.x = TRUE)
meta_all <- merge(meta_all, inn2, by = "match_id", all.x = TRUE)
meta_all <- merge(meta_all, del_m, by = "match_id", all.x = TRUE)

meta_all[, country := tolower(trimws(fifelse(
  !is.na(ci_country) & nzchar(ci_country), ci_country,
  fifelse(!is.na(vcm_country) & nzchar(vcm_country), vcm_country, va_country)
)))]
dew_countries <- c("india", "united arab emirates", "uae", "sri lanka", "bangladesh", "pakistan", "australia")
meta_all[, is_dew_belt := as.numeric(country %in% dew_countries)]

meta_all[, utc_hr := fifelse(
  !is.na(start_time) & nchar(start_time) >= 16L,
  suppressWarnings(as.numeric(substr(start_time, 12, 13)) + as.numeric(substr(start_time, 15, 16)) / 60.0),
  NA_real_
)]
meta_all[, local_hr := fifelse(is.finite(utc_hr) & is.finite(longitude), (utc_hr + longitude / 15.0) %% 24.0, NA_real_)]
meta_all[, is_night := fifelse(
  is.finite(local_hr),
  fifelse(fmt == "t20", as.numeric(local_hr >= 16.5 | local_hr < 4.0),
                        as.numeric(local_hr >= 11.5 | local_hr < 4.0)),
  NA_real_
)]
meta_all[, is_night_clean := fifelse(is.finite(is_night), is_night, 0.0)]
meta_all[, has_start_time := as.numeric(is.finite(is_night))]

meta_all[, `:=`(
  t1_bats_first = fifelse(
    !is.na(toss_winner) & !is.na(toss_decision) & toss_decision %in% c("bat", "field"),
    fifelse(toss_winner == t1_m, toss_decision == "bat", toss_decision == "field"),
    NA
  ),
  chaser_won = fifelse(!is.na(outcome_winner) & !is.na(chaser_team), as.numeric(chaser_team == outcome_winner), NA_real_)
)]
meta_all[, `:=`(
  chasing_side = fifelse(is.na(t1_bats_first), 0.0, fifelse(t1_bats_first, -1.0, 1.0)),
  toss_field_side = fifelse(!is.na(toss_winner) & toss_decision == "field",
                            fifelse(toss_winner == t1_m, 1.0, -1.0), 0.0)
)]
meta_all[, par_runs := fifelse(
  fmt == "odi",
  fifelse(is.finite(inn1_runs) & is.finite(inn1_overs) & inn1_overs >= 20,
          fifelse(inn1_wkts >= 10 | inn1_overs >= 45, inn1_runs, inn1_runs * (50.0 / inn1_overs)^0.85),
          NA_real_),
  fifelse(is.finite(inn1_runs) & is.finite(inn1_overs) & inn1_overs >= 10,
          fifelse(inn1_wkts >= 10 | inn1_overs >= 18, inn1_runs, inn1_runs * (20.0 / inn1_overs)^0.85),
          NA_real_)
)]

# ------------------------------------------------------------------------------
# 3. Helper: Build Strictly-Causal (< match_date) Venue Day/Night & Boundary Profile
# ------------------------------------------------------------------------------
attach_causal_venue_profile <- function(m_sub, fmt_tag, hold_date) {
  s <- copy(m_sub)
  setorder(s, match_date, match_id)
  s[, is_n := is_night]

  vd <- s[, .(
    n_c    = sum(!is.na(chaser_won)),
    cw     = sum(chaser_won, na.rm = TRUE),
    n_day  = sum(!is.na(chaser_won) & !is.na(is_n) & is_n == 0),
    cw_day = sum(fifelse(!is.na(chaser_won) & !is.na(is_n) & is_n == 0, chaser_won, 0.0)),
    n_ngt  = sum(!is.na(chaser_won) & !is.na(is_n) & is_n == 1),
    cw_ngt = sum(fifelse(!is.na(chaser_won) & !is.na(is_n) & is_n == 1, chaser_won, 0.0)),
    n_par  = sum(is.finite(par_runs)),
    s_par  = sum(fifelse(is.finite(par_runs), par_runs, 0.0)),
    lb     = sum(fifelse(is.finite(legal_balls), as.numeric(legal_balls), 0.0)),
    bnd    = sum(fifelse(is.finite(boundaries), as.numeric(boundaries), 0.0)),
    s6     = sum(fifelse(is.finite(sixes), as.numeric(sixes), 0.0)),
    wk     = sum(fifelse(is.finite(wickets), as.numeric(wickets), 0.0)),
    rt     = sum(fifelse(is.finite(runs_tot), as.numeric(runs_tot), 0.0))
  ), by = .(vk, match_date)]
  setorder(vd, vk, match_date)
  num_c <- setdiff(names(vd), c("vk", "match_date"))
  for (cc in num_c) vd[, (cc) := cumsum(get(cc)), by = vk]
  setkey(vd, vk, match_date)

  s[, join_date := match_date - 1L]
  jv <- vd[s[, .(match_id, vk, join_date)], roll = TRUE, on = .(vk, match_date = join_date)]
  for (cc in num_c) jv[is.na(get(cc)), (cc) := 0.0]
  s <- merge(s, jv[, c("match_id", num_c), with = FALSE], by = "match_id", all.x = TRUE)

  # All baseline priors & scaling fit STRICTLY on Tune (< hold_date)
  st <- s[match_date < hold_date]
  p0_all <- mean(st$chaser_won, na.rm = TRUE)
  p0_day <- mean(st[is_n == 0]$chaser_won, na.rm = TRUE)
  p0_ngt <- mean(st[is_n == 1]$chaser_won, na.rm = TRUE)
  par0   <- mean(st$par_runs, na.rm = TRUE)
  bnd0   <- sum(st$boundaries, na.rm = TRUE) / pmax(1.0, sum(st$legal_balls, na.rm = TRUE))
  six0   <- sum(st$sixes, na.rm = TRUE) / pmax(1.0, sum(st$legal_balls, na.rm = TRUE))
  h_mu   <- mean(st$humidity_mean, na.rm = TRUE)
  h_sd   <- stats::sd(st$humidity_mean, na.rm = TRUE)
  if (!is.finite(h_sd) || h_sd < 1e-3) h_sd <- 15.0

  pb_balls <- if (fmt_tag == "odi") 2500.0 else 1200.0
  s[, `:=`(
    v_cr_eb     = (cw + 20.0 * p0_all) / (n_c + 20.0),
    v_day_cr_eb = (cw_day + 15.0 * p0_day) / (n_day + 15.0),
    v_ngt_cr_eb = (cw_ngt + 15.0 * p0_ngt) / (n_ngt + 15.0),
    v_par_eb    = (s_par + 10.0 * par0) / (n_par + 10.0),
    v_bnd_eb    = (bnd + pb_balls * bnd0) / (lb + pb_balls),
    v_six_eb    = (s6  + pb_balls * six0) / (lb + pb_balls)
  )]

  # Z-score parameters fit STRICTLY on Tune (< hold_date)
  st2 <- s[match_date < hold_date]
  par_m <- mean(st2$v_par_eb, na.rm = TRUE); par_s <- stats::sd(st2$v_par_eb, na.rm = TRUE)
  bnd_m <- mean(st2$v_bnd_eb, na.rm = TRUE); bnd_s <- stats::sd(st2$v_bnd_eb, na.rm = TRUE)
  six_m <- mean(st2$v_six_eb, na.rm = TRUE); six_s <- stats::sd(st2$v_six_eb, na.rm = TRUE)

  s[, `:=`(
    v_cr_lgt    = stats::qlogis(pmin(0.85, pmax(0.15, v_cr_eb))) - stats::qlogis(p0_all),
    v_dn_cr_lgt = fifelse(
      is.na(is_n),
      stats::qlogis(pmin(0.85, pmax(0.15, v_cr_eb))) - stats::qlogis(p0_all),
      fifelse(is_n == 1,
              stats::qlogis(pmin(0.85, pmax(0.15, v_ngt_cr_eb))) - stats::qlogis(p0_ngt),
              stats::qlogis(pmin(0.85, pmax(0.15, v_day_cr_eb))) - stats::qlogis(p0_day))
    ),
    z_v_par = (v_par_eb - par_m) / pmax(1e-4, par_s),
    z_v_bnd = (v_bnd_eb - bnd_m) / pmax(1e-4, bnd_s),
    z_v_six = (v_six_eb - six_m) / pmax(1e-4, six_s),
    z_hum   = fifelse(is.finite(humidity_mean), (humidity_mean - h_mu) / h_sd, 0.0),
    dp_dep  = fifelse(is.finite(humidity_mean) & is.finite(temp_min) & is.finite(temp_mean),
                      temp_min - (temp_mean - (100.0 - humidity_mean) / 5.0), NA_real_)
  )]
  s[, `:=`(
    dew_wx_idx = is_night_clean * z_hum,
    dew_cond   = fifelse(is.finite(dp_dep) & is_night_clean > 0.5, pmax(0.0, 6.0 - dp_dep) / 3.0, 0.0)
  )]
  s
}

# ------------------------------------------------------------------------------
# 4. Helper: Build Strictly-Causal (< match_date) Squad pr2 (Confirmed & Rolling)
# ------------------------------------------------------------------------------
build_pr2_features <- function(m_sub, sq_conf, sq_roll, snaps_dt, prefix_conf = "c_", prefix_roll = "r_") {
  sw <- dcast(snaps_dt, player_id + gender + snap_date ~ role, value.var = "rating", fun.aggregate = mean)
  b_c <- intersect(c("batting", "batter", "bat"), names(sw))[1]
  w_c <- intersect(c("bowling", "bowler", "bowl"), names(sw))[1]
  setnames(sw, c(b_c, w_c), c("bat_r", "bwl_r"))
  setkey(sw, player_id, gender, snap_date)

  agg_sq <- function(sq_dt, pfx) {
    j <- sw[sq_dt, roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
    # Zero-leakage check: every matched snapshot must satisfy snap_date < match_date
    # (data.table rolling join puts join_date into snap_date; verify via original snap_date check separately)
    tm <- j[, .(
      pr2_bat6 = if (any(is.finite(bat_r))) mean(head(sort(bat_r[is.finite(bat_r)], decreasing = TRUE), 6L)) else NA_real_,
      pr2_bwl5 = if (any(is.finite(bwl_r))) mean(head(sort(bwl_r[is.finite(bwl_r)], decreasing = TRUE), 5L)) else NA_real_,
      pr2_cov  = mean(is.finite(bat_r) | is.finite(bwl_r))
    ), by = .(match_id, team)]
    pm <- merge(
      merge(m_sub[, .(match_id, t1_m, t2_m)], tm, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE),
      tm, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE, suffixes = c("_1", "_2")
    )
    pm[, `:=`(
      bat6_diff = pr2_bat6_1 - pr2_bat6_2,
      bwl5_diff = pr2_bwl5_1 - pr2_bwl5_2,
      cov_diff  = pr2_cov_1 - pr2_cov_2,
      mean_cov  = 0.5 * (fifelse(is.finite(pr2_cov_1), pr2_cov_1, 0) + fifelse(is.finite(pr2_cov_2), pr2_cov_2, 0))
    )]
    pm[, comp_diff := 0.55 * fifelse(is.finite(bat6_diff), bat6_diff, 0.0) +
                      0.45 * fifelse(is.finite(bwl5_diff), bwl5_diff, 0.0)]
    out <- pm[, .(match_id, bat6_diff, bwl5_diff, comp_diff, cov_diff, mean_cov)]
    setnames(out, c("bat6_diff", "bwl5_diff", "comp_diff", "cov_diff", "mean_cov"),
             paste0(pfx, c("pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff", "pr2_mean_cov")))
    out
  }

  merge(agg_sq(sq_conf, prefix_conf), agg_sq(sq_roll, prefix_roll), by = "match_id", all = TRUE)
}

# ------------------------------------------------------------------------------
# 5. Format Experiment Runner (ODI with pr2 Backfill + Dew/Venue; T20 with Dew/Venue)
# ------------------------------------------------------------------------------
run_benchmark <- function(fmt_tag = c("odi", "t20")) {
  fmt_tag <- match.arg(fmt_tag)
  t_f0 <- proc.time()[[3]]
  cat(sprintf("\n================================================================================\n"))
  cat(sprintf("  FORMAT: %s | STRICT TUNE (< 2024-01-01) -> UNTOUCHED HOLDOUT (2024-2026)\n", toupper(fmt_tag)))
  cat(sprintf("================================================================================\n"))

  mt_sql <- if (fmt_tag == "t20") "'t20', 'it20'" else "'odi', 'odm'"
  m_sub <- attach_causal_venue_profile(meta_all[fmt == fmt_tag], fmt_tag, HOLD_DATE)

  # Load ALL match squads (back to 2002!)
  sq_conf <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT s.match_id, s.team, s.player_id,
           CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender
    FROM main.match_squads s
    INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
    WHERE LOWER(m.match_type) IN (%s) AND m.match_date IS NOT NULL
  ", mt_sql)))
  sq_conf[, `:=`(
    match_date = as.Date(match_date),
    join_date  = as.Date(match_date) - 1L,
    tm_key     = paste(team, gender, sep = "__")
  )]

  # Strictly-prior Rolling XI (< match_date) for TRUE PRE-TOSS Betfair Opening eval!
  tm_sched <- rbind(
    m_sub[, .(match_id, match_date, team = t1_m, gender, tm_key = paste(t1_m, gender, sep = "__"))],
    m_sub[, .(match_id, match_date, team = t2_m, gender, tm_key = paste(t2_m, gender, sep = "__"))]
  )
  sq_day <- unique(sq_conf[, .(tm_key, match_date, match_id)])
  setorder(sq_day, tm_key, match_date, match_id)
  sq_day_last <- sq_day[, .(last_sq_mid = match_id[.N]), by = .(tm_key, match_date)]
  setkey(sq_day_last, tm_key, match_date)
  tm_sched[, join_date := match_date - 1L]
  j_prev <- sq_day_last[tm_sched[, .(match_id, tm_key, join_date)], roll = TRUE, on = .(tm_key, match_date = join_date)]
  tm_sched <- merge(tm_sched, j_prev[, .(match_id, tm_key, prev_sq_mid = last_sq_mid)], by = c("match_id", "tm_key"), all.x = TRUE)
  sq_by_mid <- unique(sq_conf[, .(prev_sq_mid = match_id, tm_key, player_id)])
  sq_roll <- merge(
    tm_sched[!is.na(prev_sq_mid), .(match_id, team, gender, tm_key, match_date, join_date, prev_sq_mid)],
    sq_by_mid, by = c("prev_sq_mid", "tm_key"), allow.cartesian = TRUE
  )

  # Load pr2 snapshots:
  snaps_db <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT player_id, LOWER(gender) AS gender, LOWER(role) AS role,
           CAST(as_at AS DATE) AS snap_date, CAST(rating AS DOUBLE) AS rating
    FROM main.player_rating_v2_snapshots
    WHERE LOWER(format) = '%s'
  ", fmt_tag)))
  snaps_db[, snap_date := as.Date(snap_date)]

  # Build pr2 regimes
  pr2_base <- build_pr2_features(m_sub, sq_conf, sq_roll, snaps_db, "cb_", "rb_")
  pr2_full <- NULL
  if (fmt_tag == "odi") {
    bf_path <- file.path(bdata, "models", "odi_pr2_unfloored_backfill_2003_2022.parquet")
    if (!file.exists(bf_path)) stop("Missing full ODI backfill parquet: ", bf_path)
    bf_dt <- as.data.table(read_parquet(bf_path))
    bf_dt[, snap_date := as.Date(snap_date)]
    snaps_full <- rbindlist(list(bf_dt[snap_date < as.Date("2023-01-01")], snaps_db), use.names = TRUE)
    pr2_full <- build_pr2_features(m_sub, sq_conf, sq_roll, snaps_full, "cf_", "rf_")

    # Print exact historical coverage table!
    cov_m <- merge(m_sub[, .(match_id, match_year, match_date)], pr2_base, by = "match_id", all.x = TRUE)
    cov_m <- merge(cov_m, pr2_full, by = "match_id", all.x = TRUE)
    cat("\n=== ODI pr2 HISTORICAL COVERAGE DIAGNOSTIC ===\n")
    for (win_l in list(
      list("All History (2002-2026)", cov_m),
      list("Pre-2020   (2002-2019)",  cov_m[match_year <= 2019L]),
      list("Tune       (2002-2023)",  cov_m[match_year <= 2023L]),
      list("Holdout    (2024-2026)",  cov_m[match_year >= 2024L])
    )) {
      z <- win_l[[2]]
      cat(sprintf("  %-24s (n=%4d) | DuckDB 2023+ only: Conf=%5.1f%% Roll=%5.1f%% | Full 2003-26 Backfill: Conf=%5.1f%% (pl %4.1f%%) Roll=%5.1f%% (pl %4.1f%%)\n",
                  win_l[[1]], nrow(z),
                  100 * mean(is.finite(z$cb_pr2_bat6_diff)),
                  100 * mean(is.finite(z$rb_pr2_bat6_diff)),
                  100 * mean(is.finite(z$cf_pr2_bat6_diff)),
                  100 * mean(z$cf_pr2_mean_cov, na.rm = TRUE),
                  100 * mean(is.finite(z$rf_pr2_bat6_diff)),
                  100 * mean(z$rf_pr2_mean_cov, na.rm = TRUE)))
    }
  }

  # Load RDS base features
  rds_path <- file.path(bdata, "models", sprintf("%s_prediction_features.rds", fmt_tag))
  obj <- readRDS(rds_path)
  d <- unique(rbindlist(list(as.data.table(obj$train), as.data.table(obj$test)), use.names = TRUE, fill = TRUE), by = "match_id")
  d[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]

  d <- merge(d, m_sub[, .(match_id, gender, team_type, v_m, t1_m, t2_m,
                          is_night, is_night_clean, has_start_time, is_dew_belt,
                          chasing_side, toss_field_side,
                          v_cr_lgt, v_dn_cr_lgt, z_v_par, z_v_bnd, z_v_six,
                          dew_wx_idx, dew_cond)],
             by = "match_id", all.x = TRUE)
  d <- merge(d, pr2_base, by = "match_id", all.x = TRUE)
  if (!is.null(pr2_full)) d <- merge(d, pr2_full, by = "match_id", all.x = TRUE)

  # For T20, attach strictly causal Phase-XI RAA (matching v12/v14 stack)
  if (fmt_tag == "t20") {
    bat_ph <- as.data.table(DBI::dbGetQuery(con, "
      SELECT batter_id AS player_id, CAST(match_date AS DATE) AS match_date,
             CASE WHEN over_number <= 5 THEN 'pp' WHEN over_number <= 14 THEN 'mid' ELSE 'dth' END AS phase,
             COUNT(*) AS balls, SUM(raa) AS sum_raa
      FROM main.cricsheet_ball_raa WHERE LOWER(format) = 't20' AND batter_id IS NOT NULL AND raa IS NOT NULL
      GROUP BY 1, 2, 3
    "))
    bwl_ph <- as.data.table(DBI::dbGetQuery(con, "
      SELECT bowler_id AS player_id, CAST(match_date AS DATE) AS match_date,
             CASE WHEN over_number <= 5 THEN 'pp' WHEN over_number <= 14 THEN 'mid' ELSE 'dth' END AS phase,
             COUNT(*) AS balls, SUM(-raa) AS sum_raa
      FROM main.cricsheet_ball_raa WHERE LOWER(format) = 't20' AND bowler_id IS NOT NULL AND raa IS NOT NULL
      GROUP BY 1, 2, 3
    "))
    shrink_cum <- function(dt_p, pseudo = 80.0) {
      setorder(dt_p, player_id, phase, match_date)
      dt_p[, `:=`(cb = cumsum(as.numeric(balls)), cr = cumsum(as.numeric(sum_raa))), by = .(player_id, phase)]
      dt_p[, rate := cr / (cb + pseudo)]
      dt_p[, .(player_id, phase, match_date, rate)]
    }
    bat_c <- shrink_cum(bat_ph); bwl_c <- shrink_cum(bwl_ph)
    agg_ph_sq <- function(sq_dt, pfx) {
      agg_one <- function(cum_dt, r_lbl) {
        parts <- lapply(c("pp", "mid", "dth"), function(ph) {
          cs <- cum_dt[phase == ph, .(player_id, match_date, rate)]
          setkey(cs, player_id, match_date)
          jj <- cs[sq_dt, roll = TRUE, on = .(player_id, match_date = join_date)]
          jj[is.na(rate), rate := 0.0]
          a <- jj[, .(top5 = mean(head(sort(rate, decreasing = TRUE), 5L))), by = .(match_id, team)]
          setnames(a, "top5", paste0(r_lbl, "_", ph))
          a
        })
        Reduce(function(a, b) merge(a, b, by = c("match_id", "team"), all = TRUE), parts)
      }
      xi <- merge(agg_one(bat_c, "ph_bat"), agg_one(bwl_c, "ph_bwl"), by = c("match_id", "team"), all = TRUE)
      pm <- merge(
        merge(m_sub[, .(match_id, t1_m, t2_m)], xi, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE),
        xi, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE, suffixes = c("_1", "_2")
      )
      out <- pm[, .(
        match_id,
        pp_bat_diff  = ph_bat_pp_1  - ph_bat_pp_2,
        mid_bat_diff = ph_bat_mid_1 - ph_bat_mid_2,
        dth_bat_diff = ph_bat_dth_1 - ph_bat_dth_2,
        pp_bwl_diff  = ph_bwl_pp_1  - ph_bwl_pp_2,
        mid_bwl_diff = ph_bwl_mid_1 - ph_bwl_mid_2,
        dth_bwl_diff = ph_bwl_dth_1 - ph_bwl_dth_2
      )]
      setnames(out, setdiff(names(out), "match_id"), paste0(pfx, setdiff(names(out), "match_id")))
      out
    }
    d <- merge(d, agg_ph_sq(sq_conf, "c_"), by = "match_id", all.x = TRUE)
    d <- merge(d, agg_ph_sq(sq_roll, "r_"), by = "match_id", all.x = TRUE)
  }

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

  # Tier-Informed Ridge BT (strictly 28-day causal)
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

  # Online Layoff-Adaptive Kalman EKF (strictly chronological)
  d <- add_cricket_adaptive_kalman_features(d)

  # Strictly Pre-Toss Venue Balance / Context interactions (antisymmetric!)
  d[, `:=`(
    home_x_night = home_side * is_night_clean,
    elo_x_v_six  = fifelse(is.finite(elo_diff_result), elo_diff_result / 150.0, 0.0) * z_v_six,
    bwl_x_v_par  = fifelse(is.finite(bowl_economy_diff), bowl_economy_diff, 0.0) * z_v_par,
    bat_x_v_bnd  = fifelse(is.finite(bat_scoring_diff), bat_scoring_diff, 0.0) * z_v_bnd
  )]

  # Strictly Post-Toss T-15m Dew / Day-Night / Venue Chase-Bias & Par/Boundary interactions (antisymmetric!)
  d[, `:=`(
    chase_x_night          = chasing_side * is_night_clean,
    chase_x_night_dew_belt = chasing_side * is_night_clean * is_dew_belt,
    chase_x_v_cr_lgt       = chasing_side * v_cr_lgt,
    chase_x_v_dn_lgt       = chasing_side * v_dn_cr_lgt,
    chase_x_v_par          = chasing_side * z_v_par,
    chase_x_v_bnd          = chasing_side * z_v_bnd,
    chase_x_v_six          = chasing_side * z_v_six,
    chase_x_dew_wx         = chasing_side * dew_wx_idx,
    chase_x_dew_cond       = chasing_side * dew_cond,
    toss_field_x_night     = toss_field_side * is_night_clean
  )]

  # Core feature sets
  rds_core <- intersect(c(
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

  lp_intl_core <- intersect(c("elo_diff_result", "elo_diff_roster", "rt_eta", "rt_diff",
                              "kal_eta", "kal_diff", "kal_burst_diff",
                              "team1_is_home", "bat_scoring_diff", "bowl_economy_diff"), names(d))
  lp_club_core <- intersect(c("elo_diff_shrunk", "kal_eta", "kal_fast_eta", "kal_burst_diff",
                              "team1_is_home", "bat_scoring_diff", "bowl_economy_diff"), names(d))

  pre_venue_cols <- c("home_x_night", "elo_x_v_six", "bwl_x_v_par", "bat_x_v_bnd")
  pre_venue_xgb  <- c(pre_venue_cols, "is_night_clean", "z_v_par", "z_v_bnd", "z_v_six")

  post_dew_venue_cols <- c(
    "chasing_side", "chase_x_night", "chase_x_night_dew_belt",
    "chase_x_v_dn_lgt", "chase_x_v_par", "chase_x_v_bnd", "chase_x_v_six",
    "chase_x_dew_wx", "chase_x_dew_cond"
  )
  # Also test lean post-toss dew/night head (core physical terms without noisy sparse weather)
  post_dew_lean_cols <- c(
    "chasing_side", "chase_x_night", "chase_x_night_dew_belt",
    "chase_x_v_dn_lgt", "chase_x_v_par", "chase_x_v_bnd", "chase_x_v_six"
  )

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

  # Define Arms:
  # ODI:
  #   pre_base  : True Pre-Toss (Rolling XI) + DuckDB 2023+ pr2 only
  #   pre_bf    : True Pre-Toss (Rolling XI) + Full 2003-2022 pr2 Backfill
  #   pre_bf_vn : True Pre-Toss (Rolling XI) + Full pr2 Backfill + Pre-Toss Venue Balance/Night
  #   cls_base  : Confirmed XI + DuckDB 2023+ pr2 only (no new dew/venue)
  #   cls_bf    : Confirmed XI + Full 2003-2022 pr2 Backfill (no new dew/venue)
  #   cls_bf_vn : Confirmed XI + Full pr2 Backfill + Pre-Toss Venue Balance/Night
  #   (+ Additive Post-Toss Dew/Day-Night & Venue Chase/Par/Boundary head applied on top of cls_bf!)
  # T20:
  #   pre_base  : True Pre-Toss (Rolling XI + Phase XI)
  #   pre_vn    : True Pre-Toss + Pre-Toss Venue Balance/Night
  #   cls_base  : Confirmed XI + Phase XI (v14 Baseline)
  #   (+ Additive Post-Toss Dew/Day-Night & Venue Chase/Par/Boundary head applied on top of cls_base!)
  t20_r_ph <- if (fmt_tag == "t20") paste0("r_", c("pp_bat_diff","mid_bat_diff","dth_bat_diff","pp_bwl_diff","mid_bwl_diff","dth_bwl_diff")) else character()
  t20_c_ph <- if (fmt_tag == "t20") paste0("c_", c("pp_bat_diff","mid_bat_diff","dth_bat_diff","pp_bwl_diff","mid_bwl_diff","dth_bwl_diff")) else character()

  rb_pr2 <- c("rb_pr2_bat6_diff", "rb_pr2_bwl5_diff", "rb_pr2_comp_diff", "rb_pr2_cov_diff")
  cb_pr2 <- c("cb_pr2_bat6_diff", "cb_pr2_bwl5_diff", "cb_pr2_comp_diff", "cb_pr2_cov_diff")
  rf_pr2 <- c("rf_pr2_bat6_diff", "rf_pr2_bwl5_diff", "rf_pr2_comp_diff", "rf_pr2_cov_diff")
  cf_pr2 <- c("cf_pr2_bat6_diff", "cf_pr2_bwl5_diff", "cf_pr2_comp_diff", "cf_pr2_cov_diff")

  arm_specs <- if (fmt_tag == "odi") {
    list(
      pre_base  = list(lp_i = unique(c(lp_intl_core, rb_pr2)),
                       lp_c = unique(c(lp_club_core, rb_pr2)),
                       xgb  = unique(c(rds_core, rb_pr2))),
      pre_bf    = list(lp_i = unique(c(lp_intl_core, rf_pr2)),
                       lp_c = unique(c(lp_club_core, rf_pr2)),
                       xgb  = unique(c(rds_core, rf_pr2))),
      pre_bf_vn = list(lp_i = unique(c(lp_intl_core, rf_pr2, pre_venue_cols)),
                       lp_c = unique(c(lp_club_core, rf_pr2, pre_venue_cols)),
                       xgb  = unique(c(rds_core, rf_pr2, pre_venue_xgb))),
      cls_base  = list(lp_i = unique(c(lp_intl_core, cb_pr2)),
                       lp_c = unique(c(lp_club_core, cb_pr2)),
                       xgb  = unique(c(rds_core, cb_pr2))),
      cls_bf    = list(lp_i = unique(c(lp_intl_core, cf_pr2)),
                       lp_c = unique(c(lp_club_core, cf_pr2)),
                       xgb  = unique(c(rds_core, cf_pr2)))
    )
  } else {
    list(
      pre_base  = list(lp_i = unique(c(lp_intl_core, rb_pr2, t20_r_ph)),
                       lp_c = unique(c(lp_club_core, rb_pr2, t20_r_ph)),
                       xgb  = unique(c(rds_core, rb_pr2, t20_r_ph))),
      pre_vn    = list(lp_i = unique(c(lp_intl_core, rb_pr2, t20_r_ph, pre_venue_cols)),
                       lp_c = unique(c(lp_club_core, rb_pr2, t20_r_ph, pre_venue_cols)),
                       xgb  = unique(c(rds_core, rb_pr2, t20_r_ph, pre_venue_xgb))),
      cls_base  = list(lp_i = unique(c(lp_intl_core, cb_pr2, t20_c_ph)),
                       lp_c = unique(c(lp_club_core, cb_pr2, t20_c_ph)),
                       xgb  = unique(c(rds_core, cb_pr2, t20_c_ph)))
    )
  }

  # ----------------------------------------------------------------------------
  # PHASE 1: STRICT EXPANDING TUNE OOS (2019-2023, ALL < 2024-01-01)
  # ----------------------------------------------------------------------------
  cat(sprintf("\n  Phase 1: Running strictly expanding Tune OOS (%d-%d, all < 2024-01-01)...\n",
              min(TUNE_OOS_YEARS), max(TUNE_OOS_YEARS)))
  tune_l <- list()
  for (yr in TUNE_OOS_YEARS) {
    tr <- d[match_year < yr]; te <- d[match_year == yr]
    if (nrow(te) == 0L || nrow(tr) < 200L) next
    rd <- data.table(match_id = te$match_id)
    for (anm in names(arm_specs)) {
      sp <- arm_specs[[anm]]
      pr <- fit_pred_pair(tr, te, sp$lp_i, sp$lp_c, sp$xgb, yr)
      rd[, paste0(anm, "_lin") := pr$p_lin]
      rd[, paste0(anm, "_xgb") := pr$p_xgb]
    }
    tune_l[[as.character(yr)]] <- rd
  }
  tune_oos <- merge(d[match_year %in% TUNE_OOS_YEARS], rbindlist(tune_l), by = "match_id")

  # Fit LP vs XGB blend weights STRICTLY on Tune OOS (<= 2023)
  tune_w <- list()
  for (anm in names(arm_specs)) {
    ws <- c(intl = 0.65, club = 0.50)
    for (ic in c(0, 1)) {
      sub <- tune_oos[is_club == ic]
      k <- if (ic == 0) "intl" else "club"
      if (nrow(sub) >= 100L) {
        pl <- sub[[paste0(anm, "_lin")]]; px <- sub[[paste0(anm, "_xgb")]]; yy <- sub$team1_wins
        ws[k] <- stats::optimize(function(w) mean(llv(yy, stats::plogis(w * lgt(pl) + (1 - w) * lgt(px)))), c(0.0, 1.0))$minimum
      }
    }
    tune_w[[anm]] <- ws
    wv <- fifelse(tune_oos$is_club > 0.5, ws["club"], ws["intl"])
    tune_oos[, paste0("p_", anm) := stats::plogis(wv * lgt(get(paste0(anm, "_lin"))) + (1 - wv) * lgt(get(paste0(anm, "_xgb"))))]
  }

  # Anchor for post-toss dew/venue head: cls_bf for ODI, cls_base for T20
  cls_anchor <- if (fmt_tag == "odi") "p_cls_bf" else "p_cls_base"
  pre_anchor <- if (fmt_tag == "odi") "p_pre_bf" else "p_pre_base"

  # Tune Post-Toss Dew/Day-Night/Venue Ridge Heads strictly via Yearly CV on Tune (2019-2023)!
  head_specs <- list(
    dew_dn     = c("chasing_side", "chase_x_night", "chase_x_night_dew_belt"),
    venue_prof = c("chasing_side", "chase_x_v_dn_lgt", "chase_x_v_par", "chase_x_v_bnd", "chase_x_v_six"),
    dew_lean   = post_dew_lean_cols,
    dew_full   = post_dew_venue_cols
  )
  lam_grid <- c(40, 80, 150, 300, 600, 1200)
  tuned_heads <- list()
  for (hnm in names(head_specs)) {
    hcols <- head_specs[[hnm]]
    best_lam <- 300; best_cv_ll <- Inf
    for (lam_try in lam_grid) {
      cv_p <- rep(NA_real_, nrow(tune_oos))
      for (yv in TUNE_OOS_YEARS) {
        itr <- which(tune_oos$match_year != yv); iva <- which(tune_oos$match_year == yv)
        f_cv <- fit_offset_ridge(tune_oos$team1_wins[itr], lgt(tune_oos[[cls_anchor]][itr]), tune_oos[itr, hcols, with = FALSE], lambda = lam_try)
        cv_p[iva] <- pred_offset_ridge(f_cv, lgt(tune_oos[[cls_anchor]][iva]), tune_oos[iva, hcols, with = FALSE])$p
      }
      cv_ll <- mean(llv(tune_oos$team1_wins, cv_p))
      if (cv_ll < best_cv_ll) { best_cv_ll <- cv_ll; best_lam <- lam_try }
    }
    w_rec <- 0.5^(pmax(0, 2023 - tune_oos$match_year) / 3.5)
    tuned_heads[[hnm]] <- fit_offset_ridge(
      y = tune_oos$team1_wins,
      off_lgt = lgt(tune_oos[[cls_anchor]]),
      X_mat = tune_oos[, hcols, with = FALSE],
      w = w_rec,
      lambda = best_lam
    )
    cat(sprintf("    Tune CV Head %-8s | best_lam=%4d | CV LL=%.5f vs Anchor %.5f (d=%+.5f)\n",
                hnm, best_lam, best_cv_ll, mean(llv(tune_oos$team1_wins, tune_oos[[cls_anchor]])),
                best_cv_ll - mean(llv(tune_oos$team1_wins, tune_oos[[cls_anchor]]))))
  }
  cat("  Learned <=2023 Dew/Venue Offset Betas (dew_lean):\n")
  b_l <- tuned_heads$dew_lean$beta_raw
  cat("   ", paste(sprintf("%s=%+.4f", names(b_l), b_l), collapse = ", "), "\n")

  # ----------------------------------------------------------------------------
  # PHASE 2: STRICT UNTOUCHED TIME-FORWARD HOLDOUT (2024-2026)
  # Expanding yearly base refit (< yr) + FROZEN <= 2023 weights & dew/venue heads!
  # ----------------------------------------------------------------------------
  cat(sprintf("\n  Phase 2: Evaluating Untouched Time-Forward Holdout (%d-%d, expanding base < yr, FROZEN <=2023 heads)...\n",
              min(HOLD_YEARS), max(HOLD_YEARS)))
  hold_l <- list()
  for (yr in HOLD_YEARS) {
    tr <- d[match_year < yr]; te <- d[match_year == yr]
    if (nrow(te) == 0L || nrow(tr) < 200L) next
    rd <- data.table(match_id = te$match_id)
    for (anm in names(arm_specs)) {
      sp <- arm_specs[[anm]]
      pr <- fit_pred_pair(tr, te, sp$lp_i, sp$lp_c, sp$xgb, yr)
      wv <- fifelse(te$is_club > 0.5, tune_w[[anm]]["club"], tune_w[[anm]]["intl"])
      rd[, paste0("p_", anm) := stats::plogis(wv * lgt(pr$p_lin) + (1 - wv) * lgt(pr$p_xgb))]
    }
    hold_l[[as.character(yr)]] <- rd
  }
  hold_oos <- merge(d[match_year %in% HOLD_YEARS], rbindlist(hold_l), by = "match_id")

  # Apply FROZEN <= 2023 Dew/Day-Night/Venue heads to Holdout 2024-2026
  for (hnm in names(head_specs)) {
    hcols <- head_specs[[hnm]]
    hold_oos[, paste0("p_cls_", hnm) := pred_offset_ridge(tuned_heads[[hnm]], lgt(get(cls_anchor)), hold_oos[, hcols, with = FALSE])$p]
    # Also apply to pre_anchor (Pre-Toss + Post-Toss Dew/Venue) for clean decomposition
    hold_oos[, paste0("p_pre_", hnm) := pred_offset_ridge(tuned_heads[[hnm]], lgt(get(pre_anchor)), hold_oos[, hcols, with = FALSE])$p]
  }

  # Join onto Betfair Opening & Closing
  join_bf <- function(dt_in) {
    x <- copy(dt_in)
    x[, `:=`(t1_k = norm_team(t1_m, gender), t2_k = norm_team(t2_m, gender))]
    jb <- merge(x, bf_pair, by = c("t1_k", "t2_k"), allow.cartesian = TRUE)
    jb[, dgap := abs(as.integer(match_date - bf_date))]
    jb <- unique(unique(jb[dgap <= 2L][order(dgap)], by = "match_id"), by = "market_id")
    jb <- jb[(team1_wins == 1L & bf_s1 == "WINNER") | (team1_wins == 0L & bf_s2 == "WINNER")]
    jb
  }
  jb_hold <- join_bf(hold_oos)
  jb_tune <- join_bf(tune_oos)

  # Full All-Match OOS on Holdout (2024-2026)
  cat(sprintf("\n--- %s FULL ALL-MATCH UNTOUCHED HOLDOUT (2024-2026, n=%d) ---\n", toupper(fmt_tag), nrow(hold_oos)))
  l_ref_all <- llv(hold_oos$team1_wins, hold_oos$p_cls_base)
  all_arms <- if (fmt_tag == "odi") {
    list(
      c("P0: Pre-Toss Base (2023+ pr2)",      "p_pre_base"),
      c("P1: Pre-Toss +Backfilled pr2",       "p_pre_bf"),
      c("P2: Pre-Toss +BF pr2 +VenueBal",     "p_pre_bf_vn"),
      c("C0: Close Base (2023+ pr2)",         "p_cls_base"),
      c("C1: Close +Backfilled pr2",          "p_cls_bf"),
      c("C2a: Close +BF pr2 +DayNight/Dew",   "p_cls_dew_dn"),
      c("C2b: Close +BF pr2 +VenuePar/Bnd",   "p_cls_venue_prof"),
      c("C2c: Close +BF pr2 +Dew+Venue Lean", "p_cls_dew_lean"),
      c("C3: Close +BF pr2 +Dew+Venue Full",  "p_cls_dew_full")
    )
  } else {
    list(
      c("P0: Pre-Toss Base (v14 Roll-XI)",    "p_pre_base"),
      c("P1: Pre-Toss +VenueBal/Night",       "p_pre_vn"),
      c("C0: Close Base (v14 Conf-XI)",       "p_cls_base"),
      c("C1a: Close +DayNight/DewBelt",       "p_cls_dew_dn"),
      c("C1b: Close +VenuePar/Bnd",           "p_cls_venue_prof"),
      c("C1c: Close +Dew+Venue Lean",         "p_cls_dew_lean"),
      c("C2: Close +Dew+Venue Full",          "p_cls_dew_full")
    )
  }
  for (ar in all_arms) {
    lm_i <- llv(hold_oos$team1_wins, hold_oos[[ar[2]]])
    pv_i <- if (ar[2] == "p_cls_base") NA_real_ else stats::t.test(lm_i - l_ref_all)$p.value
    cat(sprintf("  %-36s | LL = %.5f | vs C0 %+.5f (p=%s)\n",
                ar[1], mean(lm_i), mean(lm_i - l_ref_all),
                if (is.na(pv_i)) "  ----" else sprintf("%.4f", pv_i)))
  }

  # Betfair BALANCED OPEN (STRICTLY PRE-TOSS ARMS ONLY!)
  cat(sprintf("\n=== %s UNTOUCHED HOLDOUT (2024-2026) vs BETFAIR BALANCED OPEN (PRE-TOSS ONLY, cap<=$8, 2%% comm) ===\n", toupper(fmt_tag)))
  pre_arms <- if (fmt_tag == "odi") all_arms[1:3] else all_arms[1:2]
  for (ar in pre_arms) {
    print_arm(eval_arm(jb_hold, ar[1], ar[2], ref_col = "p_pre_base", use_open = TRUE))
  }

  # Betfair CLOSING (ALL ARMS: Pre-Toss & Post-Toss T-15m!)
  cat(sprintf("\n=== %s UNTOUCHED HOLDOUT (2024-2026, n=%d | Intl=%d, Club=%d) vs BETFAIR CLOSING (cap<=$8, 2%% comm) ===\n",
              toupper(fmt_tag), nrow(jb_hold), sum(jb_hold$is_club == 0), sum(jb_hold$is_club == 1)))
  for (ar in all_arms) {
    print_arm(eval_arm(jb_hold, ar[1], ar[2], ref_col = "p_cls_base", use_open = FALSE))
  }

  # Also report Intl vs Club on Holdout Closing
  for (seg_nm in c("International", "Club")) {
    js <- if (seg_nm == "International") jb_hold[is_club == 0] else jb_hold[is_club == 1]
    if (nrow(js) >= 30L) {
      cat(sprintf("\n  [%s %s Holdout 2024-2026 Close n=%d]:\n", toupper(fmt_tag), seg_nm, nrow(js)))
      for (ar in all_arms[c(1, length(pre_arms) + 1L, length(all_arms) - 1L, length(all_arms))]) {
        print_arm(eval_arm(js, ar[1], ar[2], ref_col = "p_cls_base", use_open = FALSE))
      }
    }
  }

  # Also report FULL 2019-2026 Expanding OOS (Tune + Holdout combined) for Betfair Open & Close reference!
  both_bf <- rbindlist(list(
    jb_tune[, c("match_id", "match_date", "match_year", "team1_wins", "is_club",
                "bf_p1", "bf_o1", "bf_o2", "bf_op1", "bf_op2",
                intersect(c("p_pre_base", "p_pre_bf", "p_pre_bf_vn", "p_pre_vn", "p_cls_base", "p_cls_bf"), names(jb_tune))), with = FALSE],
    jb_hold[, c("match_id", "match_date", "match_year", "team1_wins", "is_club",
                "bf_p1", "bf_o1", "bf_o2", "bf_op1", "bf_op2",
                intersect(c("p_pre_base", "p_pre_bf", "p_pre_bf_vn", "p_pre_vn", "p_cls_base", "p_cls_bf"), names(jb_hold))), with = FALSE]
  ), use.names = TRUE, fill = TRUE)
  cat(sprintf("\n--- %s FULL EXPANDING OOS (2019-2026, n=%d) vs BETFAIR OPEN & CLOSE (Reference) ---\n",
              toupper(fmt_tag), nrow(both_bf)))
  for (ar in pre_arms) {
    print_arm(eval_arm(both_bf, paste0(ar[1], " [OPEN]"), ar[2], ref_col = "p_pre_base", use_open = TRUE))
  }
  cls_ref_arms <- if (fmt_tag == "odi") all_arms[4:5] else all_arms[3]
  for (ar in cls_ref_arms) {
    print_arm(eval_arm(both_bf, paste0(ar[1], " [CLOSE]"), ar[2], ref_col = "p_cls_base", use_open = FALSE))
  }

  cat(sprintf("\n  [%s benchmark completed in %.1fs]\n", toupper(fmt_tag), proc.time()[[3]] - t_f0))
  invisible(list(tune_oos = tune_oos, hold_oos = hold_oos, jb_hold = jb_hold, tuned_heads = tuned_heads))
}

res_odi <- run_benchmark("odi")
res_t20 <- run_benchmark("t20")

cat(sprintf("\n================================================================================\n"))
cat(sprintf("  TOTAL BENCHMARK RUNTIME: %.1fs\n", proc.time()[[3]] - t0_all))
cat(sprintf("================================================================================\n"))

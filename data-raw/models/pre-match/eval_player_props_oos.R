# ==============================================================================
# eval_player_props_oos.R
# Strictly Out-of-Sample Validation of `bouncer::price_top_batter()` and
# `bouncer::price_top_bowler()` on real historical Cricsheet T20 & ODI innings
# (2024-01-01 to 2026-10-01, n >= 500 innings per format).
#
# Leakage discipline:
#   - Bayesian conjugate stat ratings (`batting_runs_rating`,
#     `batting_survival_rate_rating`, `bowling_wickets_rating`,
#     `bowling_runs_conceded_rating`) and expected overs per match are computed
#     STRICTLY PRIOR to each match's quarterly snapshot date (`match_date < ref_date`)
#     using `bouncer`'s exact Gamma-Poisson / Beta-Binomial conjugate shrinkage.
#   - Batting order uses observed top-order slots (1..k) for batters who batted
#     and squad order for DNB players (note: announced batting order is available
#     pre-match / at toss in live feeds).
#   - Expected overs are strictly causal prior-match averages normalized to format
#     overs cap (never actual match overs bowled!).
#   - Note: Historical Betfair Top Batter / Top Bowler prop odds are not archived
#     locally yet, so evaluation benchmarks multi-class dead-heat log-loss,
#     Brier score, Top-1 accuracy, and calibration (ECE) against Equal-XI,
#     Batting-Order-Only, and Exposure-Only baselines.
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)
con <- DBI::dbConnect(duckdb::duckdb(), "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb", read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
t0 <- proc.time()[[3]]

cat("=== Experiment 3: Cricket Soft Props (Top Batter & Top Bowler) Strict OOS (2024-2026) ===\n")
cat("Note: Historical Betfair player-prop odds are not archived locally yet; validating strictly OOS on Cricsheet innings.\n\n")

# ------------------------------------------------------------------------------
# Helper: Compute strictly causal Bayesian conjugate stat ratings as of `ref_date`
# matching `bouncer::estimate_player_stat_ratings()` hyperparameters
# ------------------------------------------------------------------------------
compute_causal_ratings <- function(bat_hist, bwl_hist, sq_hist, ref_date, fmt) {
  ref_d <- as.Date(ref_date)
  # Match bouncer::.stat_rating_params() decay & format-scaled prior strengths (4.2 full spells / innings)
  p_str_bat  <- if (fmt == "odi") 250.0 else 100.0
  p_str_surv <- if (fmt == "odi") 280.0 else 118.14
  p_str_bwl  <- if (fmt == "odi") 250.0 else 100.0

  bh <- bat_hist[match_date < ref_d]
  bh[, ds := as.numeric(ref_d - match_date)]
  bh[, `:=`(w_r = exp(-0.00042 * ds), w_s = exp(-0.00026 * ds))]

  g_rpb  <- sum(bh$w_r * bh$runs) / max(1, sum(bh$w_r * bh$balls))
  g_surv <- sum(bh$w_s * (bh$balls - bh$dismissed)) / max(1, sum(bh$w_s * bh$balls))
  bat_r <- bh[, .(
    batting_runs_rating = (p_str_bat * g_rpb + sum(w_r * runs)) / (p_str_bat + sum(w_r * balls)),
    batting_survival_rate_rating = (p_str_surv * g_surv + sum(w_s * (balls - dismissed))) / (p_str_surv + sum(w_s * balls))
  ), by = player_id]

  wh <- bwl_hist[match_date < ref_d]
  wh[, ds := as.numeric(ref_d - match_date)]
  wh[, `:=`(w_w = exp(-0.00759 * ds), w_e = exp(-0.00340 * ds))]
  g_wkt  <- sum(wh$w_w * wh$wickets) / max(1, sum(wh$w_w * wh$balls))
  g_econ <- sum(wh$w_e * wh$runs_conc) / max(1, sum(wh$w_e * wh$balls))
  bwl_r <- wh[, .(
    bowling_wickets_rating = (p_str_bwl * g_wkt + sum(w_w * wickets)) / (p_str_bwl + sum(w_w * balls)),
    bowling_runs_conceded_rating = (p_str_bwl * g_econ + sum(w_e * runs_conc)) / (p_str_bwl + sum(w_e * balls))
  ), by = player_id]

  # Strictly causal expected overs per match played (decay-weighted over squad appearances)
  sh <- sq_hist[match_date < ref_d]
  sh[, ds := as.numeric(ref_d - match_date)]
  sh[, w_o := exp(-0.0025 * ds)]
  # Merge balls bowled in those prior matches
  sh <- merge(sh, wh[, .(match_id, player_id, bwl_balls = balls)], by = c("match_id", "player_id"), all.x = TRUE)
  sh[is.na(bwl_balls), bwl_balls := 0.0]
  ov_r <- sh[, .(
    # Shrink slightly toward 0 (prior = 1.5 matches) so 1-match part-timer doesn't dominate
    prior_exp_overs = (sum(w_o * (bwl_balls / 6.0))) / (1.5 + sum(w_o)),
    prior_matches = .N
  ), by = player_id]

  list(bat = bat_r, bwl = bwl_r, ov = ov_r, g_rpb = g_rpb, g_surv = g_surv, g_wkt = g_wkt, g_econ = g_econ)
}

# Calibration ECE helper
calc_ece <- function(p, y, n_bins = 10L) {
  brks <- seq(0, 1, length.out = n_bins + 1L)
  b <- cut(p, breaks = brks, include.lowest = TRUE)
  dt <- data.table(b = b, p = p, y = y)[, .(n = .N, mp = mean(p), my = mean(y)), by = b]
  dt <- dt[n > 0L]
  list(ece = sum(dt$n * abs(dt$mp - dt$my)) / sum(dt$n), bins = dt)
}

run_prop_validation <- function(fmt = c("t20", "odi"), max_innings = 1500L) {
  fmt <- match.arg(fmt)
  mt_sql <- if (fmt == "t20") "'t20','it20'" else "'odi','odm'"
  max_ov <- if (fmt == "t20") 20.0 else 50.0
  max_b_ov <- if (fmt == "t20") 4.0 else 10.0

  cat(sprintf("================ %s PROPS VALIDATION (2024-2026 OOS) ================\n", toupper(fmt)))

  # 1. Pull per-player-innings batting & bowling aggregates (2018-2026) directly from DuckDB
  bat_inn <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT d.match_id, CAST(m.match_date AS DATE) AS match_date, d.innings, d.batting_team AS team,
           d.batter_id AS player_id,
           MIN(d.over * 10 + d.ball) AS first_ball_ord,
           SUM(CASE WHEN COALESCE(d.wides, 0) = 0 THEN 1 ELSE 0 END) AS balls,
           SUM(d.runs_batter) AS runs,
           SUM(CASE WHEN d.is_wicket AND d.player_out_id = d.batter_id THEN 1 ELSE 0 END) AS dismissed
    FROM cricsheet.deliveries d
    INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
    WHERE LOWER(m.match_type) IN (%s) AND m.match_date >= '2018-01-01'
      AND d.innings IN (1, 2) AND d.batter_id IS NOT NULL
    GROUP BY 1, 2, 3, 4, 5
  ", mt_sql)))
  bat_inn[, match_date := as.Date(match_date)]

  bwl_inn <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT d.match_id, CAST(m.match_date AS DATE) AS match_date, d.innings, d.bowling_team AS team,
           d.bowler_id AS player_id,
           SUM(CASE WHEN COALESCE(d.wides, 0) = 0 AND COALESCE(d.noballs, 0) = 0 THEN 1 ELSE 0 END) AS balls,
           SUM(d.runs_batter + COALESCE(d.wides, 0) + COALESCE(d.noballs, 0)) AS runs_conc,
           SUM(CASE WHEN d.is_wicket AND LOWER(COALESCE(d.wicket_kind, '')) NOT IN
                ('run out','retired hurt','retired out','obstructing the field','hit the ball twice','handled the ball')
                THEN 1 ELSE 0 END) AS wickets
    FROM cricsheet.deliveries d
    INNER JOIN cricsheet.matches m ON d.match_id = m.match_id
    WHERE LOWER(m.match_type) IN (%s) AND m.match_date >= '2018-01-01'
      AND d.innings IN (1, 2) AND d.bowler_id IS NOT NULL
    GROUP BY 1, 2, 3, 4, 5
  ", mt_sql)))
  bwl_inn[, match_date := as.Date(match_date)]

  sq_all <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT s.match_id, CAST(m.match_date AS DATE) AS match_date, s.team, s.player_id
    FROM main.match_squads s
    INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
    WHERE LOWER(m.match_type) IN (%s) AND m.match_date >= '2018-01-01'
  ", mt_sql)))
  sq_all[, match_date := as.Date(match_date)]

  # Keep complete innings in 2024-2026 where team has an exact 11-player squad & non-zero runs/wickets
  sq_cnt <- sq_all[, .(n_xi = uniqueN(player_id)), by = .(match_id, team)]
  valid_xi <- sq_cnt[n_xi == 11L]

  # Training-fold (pre-2024) empirical batting-order top-scorer probability (for Naive Batting-Order baseline!)
  bat_pre <- merge(bat_inn[match_date < as.Date("2024-01-01")], valid_xi[, .(match_id, team)], by = c("match_id", "team"))
  setorder(bat_pre, match_id, innings, first_ball_ord)
  bat_pre[, pos := seq_len(.N), by = .(match_id, innings)]
  bat_pre[, max_r := max(runs), by = .(match_id, innings)]
  bat_pre <- bat_pre[max_r > 0L]
  bat_pre[, y_dh := fifelse(runs == max_r, 1.0 / sum(runs == max_r), 0.0), by = .(match_id, innings)]
  pos_prior <- bat_pre[, .(w = sum(y_dh)), by = pos]
  pos_base_vec <- rep(1e-3, 11L)
  pos_base_vec[pos_prior$pos[pos_prior$pos <= 11L]] <- pos_prior$w[pos_prior$pos <= 11L] + 1.0
  pos_base_vec <- pos_base_vec / sum(pos_base_vec)

  # Select 2024-2026 test innings with >= 60 balls (T20) or >= 150 balls (ODI) to exclude rained-off 2-over washouts
  inn_balls <- bat_inn[match_date >= as.Date("2024-01-01"), .(tot_b = sum(balls), tot_r = sum(runs)), by = .(match_id, match_date, innings, team)]
  min_b <- if (fmt == "t20") 60L else 150L
  test_inn_bat <- merge(inn_balls[tot_b >= min_b & tot_r > 0L], valid_xi[, .(match_id, team)], by = c("match_id", "team"))
  setorder(test_inn_bat, match_date, match_id, innings)
  if (nrow(test_inn_bat) > max_innings) {
    set.seed(42L)
    test_inn_bat <- test_inn_bat[sort(sample.int(nrow(test_inn_bat), max_innings))]
  }

  # Same for bowling innings (matching bowling team with 11-player squad & >= 1 wicket fallen)
  bwl_tot <- bwl_inn[match_date >= as.Date("2024-01-01"), .(tot_b = sum(balls), tot_w = sum(wickets)), by = .(match_id, match_date, innings, team)]
  test_inn_bwl <- merge(bwl_tot[tot_b >= min_b & tot_w >= 1L], valid_xi[, .(match_id, team)], by = c("match_id", "team"))
  setorder(test_inn_bwl, match_date, match_id, innings)
  if (nrow(test_inn_bwl) > max_innings) {
    set.seed(42L)
    test_inn_bwl <- test_inn_bwl[sort(sample.int(nrow(test_inn_bwl), max_innings))]
  }

  # Quarterly strictly-causal rating snapshots from 2024-01-01 to 2026-10-01
  q_dates <- seq(as.Date("2024-01-01"), as.Date("2026-10-01"), by = "3 months")
  get_q <- function(d) q_dates[findInterval(d, q_dates)]
  test_inn_bat[, q_date := get_q(match_date)]
  test_inn_bwl[, q_date := get_q(match_date)]

  # Precompute causal ratings per quarter
  rat_cache <- list()
  for (qd in unique(c(as.character(test_inn_bat$q_date), as.character(test_inn_bwl$q_date)))) {
    rat_cache[[qd]] <- compute_causal_ratings(bat_inn, bwl_inn, sq_all, as.Date(qd), fmt)
  }

  # --- Evaluate TOP BATTER OOS ---
  setkey(sq_all, match_id, team)
  setkey(bat_inn, match_id, innings)
  bat_res <- vector("list", nrow(test_inn_bat))
  all_p_mc_bat <- numeric(); all_y_bat <- numeric()
  ll_eq_b <- numeric(nrow(test_inn_bat)); ll_pos_b <- numeric(nrow(test_inn_bat))
  ll_pl_b <- numeric(nrow(test_inn_bat)); ll_mc_b  <- numeric(nrow(test_inn_bat))
  br_eq_b <- numeric(nrow(test_inn_bat)); br_pos_b <- numeric(nrow(test_inn_bat)); br_mc_b <- numeric(nrow(test_inn_bat))
  hit_pos_b <- numeric(nrow(test_inn_bat)); hit_mc_b <- numeric(nrow(test_inn_bat))

  for (i in seq_len(nrow(test_inn_bat))) {
    mid <- test_inn_bat$match_id[i]; inn_n <- test_inn_bat$innings[i]
    tm  <- test_inn_bat$team[i]; qd <- as.character(test_inn_bat$q_date[i])
    rc  <- rat_cache[[qd]]

    xi_ids <- unique(sq_all[.(mid, tm), player_id])
    bi <- bat_inn[.(mid, inn_n)]
    # Order XI: batters who batted in exact order of appearance, followed by DNB squad members
    setorder(bi, first_ball_ord)
    batted_ids <- bi$player_id[bi$player_id %in% xi_ids]
    dnb_ids <- setdiff(xi_ids, batted_ids)
    ordered_ids <- c(batted_ids, dnb_ids)[1:11]

    runs_vec <- rep(0L, 11L)
    m_r <- match(ordered_ids, bi$player_id)
    runs_vec[!is.na(m_r)] <- bi$runs[m_r[!is.na(m_r)]]
    max_r <- max(runs_vec)
    y_dh <- as.numeric(runs_vec == max_r) / sum(runs_vec == max_r)

    # Attach strictly causal stat_ratings
    mr <- match(ordered_ids, rc$bat$player_id)
    xi_df <- data.frame(
      player_id = ordered_ids,
      batting_position = 1:11,
      batting_runs_rating = rc$bat$batting_runs_rating[mr],
      batting_survival_rate_rating = rc$bat$batting_survival_rate_rating[mr],
      stringsAsFactors = FALSE
    )

    pr_pl <- price_top_batter(xi_df, format = fmt, method = "plackett_luce")
    pr_mc <- price_top_batter(xi_df, format = fmt, method = "monte_carlo", n_sim = 1500L, seed = 1000L + i)

    p_eq  <- rep(1 / 11, 11L)
    p_pos <- pos_base_vec
    p_pl  <- pmax(1e-6, pr_pl$win_prob)
    p_mc  <- pmax(1e-6, pr_mc$win_prob)

    ll_eq_b[i]  <- -sum(y_dh * log(p_eq))
    ll_pos_b[i] <- -sum(y_dh * log(p_pos))
    ll_pl_b[i]  <- -sum(y_dh * log(p_pl))
    ll_mc_b[i]  <- -sum(y_dh * log(p_mc))

    br_eq_b[i]  <- sum((p_eq  - y_dh)^2)
    br_pos_b[i] <- sum((p_pos - y_dh)^2)
    br_mc_b[i]  <- sum((p_mc  - y_dh)^2)

    hit_pos_b[i] <- y_dh[which.max(p_pos)] > 0
    hit_mc_b[i]  <- y_dh[which.max(p_mc)]  > 0

    bat_res[[i]] <- data.table(p = pr_mc$win_prob, y = y_dh)
  }
  bat_cal <- rbindlist(bat_res)
  ece_bat <- calc_ece(bat_cal$p, bat_cal$y, n_bins = 8L)
  pv_bat <- stats::t.test(ll_mc_b - ll_pos_b)$p.value

  cat(sprintf("\n--- %s TOP BATTER OOS (n = %d innings, 2024-2026) ---\n", toupper(fmt), nrow(test_inn_bat)))
  cat(sprintf("  1. Equal-XI (1/11)             | Multi-class LL = %.5f | Brier = %.5f\n", mean(ll_eq_b), mean(br_eq_b)))
  cat(sprintf("  2. Naive Batting-Order Only    | Multi-class LL = %.5f | Brier = %.5f | Top-1 = %.1f%%\n",
              mean(ll_pos_b), mean(br_pos_b), 100 * mean(hit_pos_b)))
  cat(sprintf("  3. Bouncer Plackett-Luce       | Multi-class LL = %.5f (vs Pos %+.5f)\n",
              mean(ll_pl_b), mean(ll_pl_b - ll_pos_b)))
  cat(sprintf("  4. Bouncer Monte Carlo NB      | Multi-class LL = %.5f (vs Pos %+.5f, p=%.4e) | Brier = %.5f | Top-1 = %.1f%% | ECE = %.4f\n",
              mean(ll_mc_b), mean(ll_mc_b - ll_pos_b), pv_bat, mean(br_mc_b), 100 * mean(hit_mc_b), ece_bat$ece))
  cat("  Calibration (MC predicted vs observed dead-heat win rate):\n")
  print(ece_bat$bins[, .(bin = b, n, pred = round(mp, 4), obs = round(my, 4))])

  # --- Evaluate TOP BOWLER OOS ---
  setkey(bwl_inn, match_id, innings)
  bwl_res <- vector("list", nrow(test_inn_bwl))
  ll_eq_w <- numeric(nrow(test_inn_bwl)); ll_act_w <- numeric(nrow(test_inn_bwl))
  ll_exp_w <- numeric(nrow(test_inn_bwl)); ll_pl_w <- numeric(nrow(test_inn_bwl)); ll_mc_w <- numeric(nrow(test_inn_bwl))
  br_exp_w <- numeric(nrow(test_inn_bwl)); br_mc_w <- numeric(nrow(test_inn_bwl))
  hit_exp_w <- numeric(nrow(test_inn_bwl)); hit_mc_w <- numeric(nrow(test_inn_bwl))

  for (i in seq_len(nrow(test_inn_bwl))) {
    mid <- test_inn_bwl$match_id[i]; inn_n <- test_inn_bwl$innings[i]
    tm  <- test_inn_bwl$team[i]; qd <- as.character(test_inn_bwl$q_date[i])
    rc  <- rat_cache[[qd]]

    xi_ids <- unique(sq_all[.(mid, tm), player_id])[1:11]
    wi <- bwl_inn[.(mid, inn_n)]
    wkts_vec <- rep(0L, 11L)
    m_w <- match(xi_ids, wi$player_id)
    wkts_vec[!is.na(m_w)] <- wi$wickets[m_w[!is.na(m_w)]]
    max_w <- max(wkts_vec)
    if (max_w <= 0L) {
      ll_eq_w[i] <- NA_real_; next
    }
    y_dh <- as.numeric(wkts_vec == max_w) / sum(wkts_vec == max_w)

    # Strictly causal expected overs from prior match history!
    mo <- match(xi_ids, rc$ov$player_id)
    pr_ov <- rc$ov$prior_exp_overs[mo]
    # Small smoothing floor (0.15 overs) for unseen debutants / rare part-timers so log-loss never hits -Inf
    pr_ov[!is.finite(pr_ov)] <- 0.35
    pr_ov <- pmax(0.08, pmin(max_b_ov, pr_ov))
    # Rescale so total expected overs matches format cap (while keeping top bowlers capped at max_b_ov)
    if (sum(pr_ov) > 0) {
      pr_ov <- pmin(max_b_ov, pr_ov * (max_ov / sum(pr_ov)))
    }

    mw <- match(xi_ids, rc$bwl$player_id)
    xi_df <- data.frame(
      player_id = xi_ids,
      expected_overs = pr_ov,
      bowling_wickets_rating = rc$bwl$bowling_wickets_rating[mw],
      bowling_runs_conceded_rating = rc$bwl$bowling_runs_conceded_rating[mw],
      stringsAsFactors = FALSE
    )

    pr_pl <- price_top_bowler(xi_df, format = fmt, method = "plackett_luce")
    pr_mc <- price_top_bowler(xi_df, format = fmt, method = "monte_carlo", n_sim = 1500L, seed = 5000L + i)

    p_eq  <- rep(1 / 11, 11L)
    is_b  <- pr_ov >= 0.50
    p_act <- if (sum(is_b) >= 2L) ifelse(is_b, 0.96 / sum(is_b), 0.04 / max(1L, 11L - sum(is_b))) else p_eq
    p_exp <- pmax(1e-6, pr_ov / sum(pr_ov))
    p_pl  <- pmax(1e-6, pr_pl$win_prob)
    p_mc  <- pmax(1e-6, pr_mc$win_prob)

    ll_eq_w[i]  <- -sum(y_dh * log(p_eq))
    ll_act_w[i] <- -sum(y_dh * log(p_act))
    ll_exp_w[i] <- -sum(y_dh * log(p_exp))
    ll_pl_w[i]  <- -sum(y_dh * log(p_pl))
    ll_mc_w[i]  <- -sum(y_dh * log(p_mc))

    br_exp_w[i] <- sum((p_exp - y_dh)^2)
    br_mc_w[i]  <- sum((p_mc  - y_dh)^2)
    hit_exp_w[i] <- y_dh[which.max(p_exp)] > 0
    hit_mc_w[i]  <- y_dh[which.max(p_mc)]  > 0

    bwl_res[[i]] <- data.table(p = pr_mc$win_prob, y = y_dh)
  }
  ok <- is.finite(ll_eq_w)
  bwl_cal <- rbindlist(bwl_res[ok])
  ece_bwl <- calc_ece(bwl_cal$p, bwl_cal$y, n_bins = 8L)
  pv_w_eq  <- stats::t.test(ll_mc_w[ok] - ll_eq_w[ok])$p.value
  pv_w_exp <- stats::t.test(ll_mc_w[ok] - ll_exp_w[ok])$p.value

  cat(sprintf("\n--- %s TOP BOWLER OOS (n = %d innings, 2024-2026) ---\n", toupper(fmt), sum(ok)))
  cat(sprintf("  1. Equal-XI (1/11)             | Multi-class LL = %.5f\n", mean(ll_eq_w[ok])))
  cat(sprintf("  2. Equal-Likely-Bowlers        | Multi-class LL = %.5f\n", mean(ll_act_w[ok])))
  cat(sprintf("  3. Causal Prior-Overs Only     | Multi-class LL = %.5f | Brier = %.5f | Top-1 = %.1f%%\n",
              mean(ll_exp_w[ok]), mean(br_exp_w[ok]), 100 * mean(hit_exp_w[ok])))
  cat(sprintf("  4. Bouncer Plackett-Luce       | Multi-class LL = %.5f (vs Overs %+.5f)\n",
              mean(ll_pl_w[ok]), mean(ll_pl_w[ok] - ll_exp_w[ok])))
  cat(sprintf("  5. Bouncer Monte Carlo 10-Wkt  | Multi-class LL = %.5f (vs Overs %+.5f, p=%.4e | vs EqXI %+.5f) | Brier = %.5f | Top-1 = %.1f%% | ECE = %.4f\n",
              mean(ll_mc_w[ok]), mean(ll_mc_w[ok] - ll_exp_w[ok]), pv_w_exp,
              mean(ll_mc_w[ok] - ll_eq_w[ok]), mean(br_mc_w[ok]), 100 * mean(hit_mc_w[ok]), ece_bwl$ece))
  cat("  Calibration (MC predicted vs observed dead-heat win rate):\n")
  print(ece_bwl$bins[, .(bin = b, n, pred = round(mp, 4), obs = round(my, 4))])
  cat("\n")
}

run_prop_validation("t20", max_innings = 1000L)
run_prop_validation("odi", max_innings = 1000L)
cat(sprintf("Total Experiment 3 validation runtime: %.1fs\n", proc.time()[[3]] - t0))

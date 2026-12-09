# ==============================================================================
# eval_v14_cricket_kalman_dew_oos.R
# Strictly Out-of-Sample Benchmark (2022-2026) on T20 & ODI vs Betfair
# Balanced Open (0.98 <= ov <= 1.10) & Closing (2% comm):
#
#   (a) Online Layoff-Adaptive Kalman EKF team rating (slow + club-burst EKF)
#       added on top of Bouncer v12 T20 & v13 ODI (v11_split + 3-seed Mirrored XGB)
#   (b) Day/Night (`cricinfo.fixtures$start_time` + `venue_coordinates$longitude`)
#       & Dew-Toss Interaction (`dew_night_idx = is_night * z(humidity_mean)` from
#       `venue_weather_daily` x `chasing_side` / `chose_to_field`)!
#
# Leakage discipline:
#   - All Kalman states update strictly AFTER each match.
#   - Weather z-scoring (mean, sd of humidity_mean) is fit strictly on training fold.
#   - Post-toss features (`chasing_side`, `is_night * chasing_side`,
#     `dew_night_idx * chasing_side`) are evaluated ONLY against Betfair Closing
#     (post-toss T-0) and Full OOS post-toss; Betfair Opening (pre-toss) uses
#     strictly pre-toss features ONLY!
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
  library(Matrix)
  library(xgboost)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)
con <- DBI::dbConnect(duckdb::duckdb(), "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb", read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
t0 <- proc.time()[[3]]

cat("=== Experiment 1: Cricket v14 Online Adaptive Kalman + Day/Night Dew-Toss OOS ===\n")

# ------------------------------------------------------------------------------
# 1. Load Betfair 2-way Cricket MATCH_ODDS (Opening + Closing)
# ------------------------------------------------------------------------------
bf_raw <- as.data.table(read_parquet("C:/dev/local_odds_cache/betfair/betfair_cricket_closing.parquet"))
mo <- bf_raw[market_type == "MATCH_ODDS" & is.finite(closing_fair_p) & closing_ltp > 1.0 &
             status %in% c("WINNER", "LOSER")]
mo[, n_r := .N, by = market_id]
mo2 <- mo[n_r == 2L]

norm_team <- function(x, gender = NULL) {
  s <- tolower(trimws(as.character(x)))
  is_w <- grepl("\\b(women|woman|\\(w\\)|w\\b|wbbl|wpl|womens)\\b", s)
  if (!is.null(gender)) is_w <- is_w | (tolower(as.character(gender)) == "female")
  s <- gsub("\\b(women|woman|\\(w\\)|w|men|xi)\\b", " ", s)
  paste0(trimws(gsub("\\s+", " ", gsub("[^a-z0-9]+", " ", s))), ifelse(is_w, " [w]", " [m]"))
}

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

# ------------------------------------------------------------------------------
# 2. Load Cricsheet Metadata + Cricinfo Fixtures + Venue Coords + Weather
# ------------------------------------------------------------------------------
meta_all <- as.data.table(DBI::dbGetQuery(con, "
  SELECT m.match_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.match_type) AS match_type,
         LOWER(m.gender) AS gender, LOWER(m.team_type) AS team_type,
         m.venue AS v_m, m.team1 AS t1_m, m.team2 AS t2_m,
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
  vk = normalise_cricket_venue_key(v_m)
)]

# Join venue_weather_daily via normalised venue key + exact date
vw <- as.data.table(DBI::dbGetQuery(con, "
  SELECT venue, CAST(date AS DATE) AS d, humidity_mean, temp_min, temp_max, precip_total
  FROM main.venue_weather_daily
"))
vw[, vk := normalise_cricket_venue_key(venue)]
vw_u <- vw[, .(
  humidity_mean = mean(humidity_mean, na.rm = TRUE),
  temp_min      = mean(temp_min, na.rm = TRUE),
  temp_max      = mean(temp_max, na.rm = TRUE)
), by = .(vk, d)]

meta_all <- merge(meta_all, vw_u, by.x = c("vk", "match_date"), by.y = c("vk", "d"), all.x = TRUE)

# Strictly pre-match local start hour & day/night indicator
meta_all[, utc_hr := fifelse(
  !is.na(start_time) & nchar(start_time) >= 16L,
  suppressWarnings(as.numeric(substr(start_time, 12, 13)) + as.numeric(substr(start_time, 15, 16)) / 60.0),
  NA_real_
)]
meta_all[, local_hr := fifelse(is.finite(utc_hr) & is.finite(longitude), (utc_hr + longitude / 15.0) %% 24.0, NA_real_)]
# T20 night: starts >= 16:30 local (or < 04:00); ODI Day/Night: starts >= 12:00 local (finishes under lights!)
meta_all[, is_night := fifelse(
  is.finite(local_hr),
  fifelse(fmt == "t20", as.numeric(local_hr >= 16.5 | local_hr < 4.0),
                        as.numeric(local_hr >= 12.0 | local_hr < 4.0)),
  NA_real_
)]
meta_all[, diurnal_range := fifelse(is.finite(temp_max) & is.finite(temp_min), temp_max - temp_min, NA_real_)]

# Strictly antisymmetric post-toss chasing_side (+1 = team1 chases, -1 = team2 chases, 0 = unknown)
meta_all[, `:=`(
  t1_bats_first = fifelse(
    !is.na(toss_winner) & !is.na(toss_decision) & toss_decision %in% c("bat", "field"),
    fifelse(toss_winner == t1_m, toss_decision == "bat", toss_decision == "field"),
    NA
  ),
  chose_to_field = as.numeric(toss_decision == "field")
)]
meta_all[, chasing_side := fifelse(is.na(t1_bats_first), 0.0, fifelse(t1_bats_first, -1.0, 1.0))]
# +1 if team1 won toss & chose to field, -1 if team2 won toss & chose to field, 0 otherwise
meta_all[, toss_field_side := fifelse(
  !is.na(toss_winner) & toss_decision == "field",
  fifelse(toss_winner == t1_m, 1.0, -1.0),
  0.0
)]

cat(sprintf("Coverage (2020+ T20/ODI): start_time+coords=%.1f%% | weather=%.1f%% | toss=%.1f%%\n",
            100 * mean(is.finite(meta_all[match_year >= 2020L]$is_night)),
            100 * mean(is.finite(meta_all[match_year >= 2020L]$humidity_mean)),
            100 * mean(meta_all[match_year >= 2020L]$chasing_side != 0)))

# ------------------------------------------------------------------------------
# 3. Online Layoff-Adaptive Kalman EKF Engine (Slow + Franchise-Burst Dual EKF)
# ------------------------------------------------------------------------------
compute_adaptive_kalman <- function(dt_in,
                                    q_day_intl = 0.00035, q_m_intl = 0.014,
                                    q_day_club = 0.00180, q_m_club = 0.042,
                                    offseason_tau_club = 240.0,
                                    p0 = 0.55, p_max = 1.10, home_adv = 0.14) {
  dt <- copy(dt_in)
  setorder(dt, match_date, match_id)
  n <- nrow(dt)

  FM <- tolower(c("Australia","England","India","New Zealand","Pakistan","South Africa",
                  "Sri Lanka","West Indies","Bangladesh","Zimbabwe","Ireland","Afghanistan"))

  # Dual Kalman states: (1) smooth/slow EKF, (2) fast/burst EKF (especially franchise form!)
  run_pass <- function(q_d_i, q_m_i, q_d_c, q_m_c, tau_c, p_init) {
    mu <- new.env(hash = TRUE, parent = emptyenv())
    pv <- new.env(hash = TRUE, parent = emptyenv())
    dv <- new.env(hash = TRUE, parent = emptyenv())
    diff_v <- numeric(n); eta_v <- numeric(n); vsum_v <- numeric(n); p_v <- numeric(n)

    for (i in seq_len(n)) {
      k1 <- dt$team1_id[i]; k2 <- dt$team2_id[i]
      ic <- dt$is_club[i] > 0.5
      d  <- as.numeric(dt$match_date[i])
      ha <- if (is.finite(dt$home_side[i])) home_adv * dt$home_side[i] else 0.0

      pr1 <- if (ic) 0.0 else if (tolower(dt$t1_m[i]) %in% FM) 0.55 else -0.45
      pr2 <- if (ic) 0.0 else if (tolower(dt$t2_m[i]) %in% FM) 0.55 else -0.45

      q_d <- if (ic) q_d_c else q_d_i
      q_m <- if (ic) q_m_c else q_m_i

      if (exists(k1, mu, inherits = FALSE)) {
        gap1 <- max(0.0, d - get(k1, dv, inherits = FALSE))
        m1_raw <- get(k1, mu, inherits = FALSE)
        m1 <- if (ic && is.finite(tau_c) && gap1 > 45.0) pr1 + exp(-gap1 / tau_c) * (m1_raw - pr1) else m1_raw
        P1 <- min(p_max, get(k1, pv, inherits = FALSE) + q_d * gap1) + q_m
      } else {
        m1 <- pr1; P1 <- p_init
      }

      if (exists(k2, mu, inherits = FALSE)) {
        gap2 <- max(0.0, d - get(k2, dv, inherits = FALSE))
        m2_raw <- get(k2, mu, inherits = FALSE)
        m2 <- if (ic && is.finite(tau_c) && gap2 > 45.0) pr2 + exp(-gap2 / tau_c) * (m2_raw - pr2) else m2_raw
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

      y <- dt$team1_wins[i]
      if (is.finite(y) && y %in% c(0, 1)) {
        # Exact Laplace-EKF update
        p_lin <- stats::plogis(eta_raw)
        info <- max(0.04, p_lin * (1.0 - p_lin))
        den  <- 1.0 + vt * info
        err  <- y - p_lin
        assign(k1, m1 + (P1 / den) * err, mu)
        assign(k2, m2 - (P2 / den) * err, mu)
        assign(k1, max(0.015, P1 * (1.0 - (P1 * info) / den)), pv)
        assign(k2, max(0.015, P2 * (1.0 - (P2 * info) / den)), pv)
        assign(k1, d, dv)
        assign(k2, d, dv)
      }
    }
    list(diff = diff_v, eta = eta_v, vsum = vsum_v, p = p_v)
  }

  s1 <- run_pass(q_day_intl, q_m_intl, q_day_club, q_m_club, offseason_tau_club, p0)
  s2 <- run_pass(q_day_intl * 2.5, q_m_intl * 2.5, q_day_club * 2.5, q_m_club * 2.2, 150.0, p0 * 1.1)

  dt[, `:=`(
    kal_diff       = s1$diff,
    kal_eta        = s1$eta,
    kal_vsum       = s1$vsum,
    kal_p          = s1$p,
    kal_burst_diff = s2$diff - s1$diff,
    kal_fast_eta   = s2$eta
  )]
  dt
}

# ------------------------------------------------------------------------------
# 4. Shared Helpers for Evaluation
# ------------------------------------------------------------------------------
clip_p <- function(p) pmin(1 - 1e-6, pmax(1e-6, as.numeric(p)))
llv <- function(y, p) -(y * log(clip_p(p)) + (1 - y) * log(1 - clip_p(p)))
lgt <- function(p) stats::qlogis(clip_p(p))

mirror_d <- function(df) {
  out <- copy(df); nm <- names(out)
  for (c1 in grep("^(team1_|t1_)", nm, value = TRUE)) {
    c2 <- sub("^team1_", "team2_", sub("^t1_", "t2_", c1))
    if (c2 %in% nm) { tmp <- out[[c1]]; out[[c1]] <- out[[c2]]; out[[c2]] <- tmp }
  }
  for (dc in grep("(_diff$|_eta$|_shrunk$|_side$|_chase$|_x_)", nm, value = TRUE)) {
    if (is.numeric(out[[dc]])) out[[dc]] <- -out[[dc]]
  }
  if ("team1_h2h_win_pct" %in% nm) out[["team1_h2h_win_pct"]] <- 1.0 - out[["team1_h2h_win_pct"]]
  if ("team1_is_home" %in% nm) out[["team1_is_home"]] <- -out[["team1_is_home"]]
  out
}

eval_block <- function(dt, lbl, pcol, base_pcol = NULL, use_open = FALSE) {
  g <- copy(dt)
  if (use_open) {
    g <- g[is.finite(bf_op1) & is.finite(bf_op2) & bf_op1 > 1.01 & bf_op2 > 1.01]
    g[, ov := 1 / bf_op1 + 1 / bf_op2]
    g <- g[ov >= 0.98 & ov <= 1.10]
    if (nrow(g) < 30L) return(invisible(NULL))
    pb <- (1 / g$bf_op1) / g$ov; o1 <- g$bf_op1; o2 <- g$bf_op2
  } else {
    pb <- g$bf_p1; o1 <- g$bf_o1; o2 <- g$bf_o2
  }
  pm <- g[[pcol]]; y <- g$team1_wins
  lm <- llv(y, pm); lb <- llv(y, pb)
  p_vs_bf <- stats::t.test(lm - lb)$p.value
  d_base_str <- ""
  if (!is.null(base_pcol)) {
    lbase <- llv(y, g[[base_pcol]])
    pv_b <- if (sd(lm - lbase) > 1e-9) stats::t.test(lm - lbase)$p.value else 1.0
    d_base_str <- sprintf(" | vsBase %+.5f (p=%.4f)", mean(lm - lbase), pv_b)
  }
  roi_fn <- function(thr) {
    b1 <- (pm - pb >= thr) & (o1 <= 8.0)
    b2 <- ((1 - pm) - (1 - pb) >= thr) & (o2 <= 8.0)
    pnl <- c(ifelse(y[b1] == 1, 0.98 * (o1[b1] - 1), -1),
             ifelse(y[b2] == 0, 0.98 * (o2[b2] - 1), -1))
    nb <- length(pnl)
    pv <- if (nb >= 10L) stats::t.test(pnl, mu = 0, alternative = "greater")$p.value else 1.0
    list(n = nb, roi = if (nb > 0) 100 * mean(pnl) else 0, u = sum(pnl), p = pv)
  }
  r3 <- roi_fn(0.03); r5 <- roi_fn(0.05)
  cat(sprintf("  %-30s n=%4d | Mod %.5f vs BF %.5f (dBF %+.5f)%s | >=3pp: %4db %+6.2f%% (%+6.1fu, p=%.3f) | >=5pp: %3db %+6.2f%%\n",
              lbl, nrow(g), mean(lm), mean(lb), mean(lm - lb), d_base_str,
              r3$n, r3$roi, r3$u, r3$p, r5$n, r5$roi))
}

# ------------------------------------------------------------------------------
# 5. Format Pipeline Runner (T20 v12->v14 and ODI v13->v14)
# ------------------------------------------------------------------------------
run_format_experiment <- function(fmt_tag = c("t20", "odi")) {
  fmt_tag <- match.arg(fmt_tag)
  cat(sprintf("\n==================== %s EXPERIMENT (2022-2026 OOS) ====================\n", toupper(fmt_tag)))

  rds_path <- sprintf("C:/dev/bouncerverse/bouncerdata/models/%s_prediction_features.rds", fmt_tag)
  obj <- readRDS(rds_path)
  d <- unique(rbindlist(list(as.data.table(obj$train), as.data.table(obj$test)), use.names = TRUE, fill = TRUE), by = "match_id")
  d[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]

  m_sub <- meta_all[fmt == fmt_tag]
  d <- merge(d, m_sub[, .(match_id, gender, team_type, v_m, t1_m, t2_m,
                          is_night, humidity_mean, temp_min, temp_max, diurnal_range,
                          chasing_side, toss_field_side, chose_to_field)],
             by = "match_id", all.x = TRUE)

  # Attach Named-XI pr2 snapshots (same causal join as v7/v13)
  sq <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT s.match_id, s.team, s.player_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender
    FROM main.match_squads s INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
    WHERE LOWER(m.match_type) IN (%s) AND m.match_date >= '2015-01-01'
  ", if (fmt_tag == "t20") "'t20','it20'" else "'odi','odm'")))
  sq[, `:=`(match_date = as.Date(match_date), join_date = as.Date(match_date) - 1L)]

  snaps <- as.data.table(DBI::dbGetQuery(con, sprintf("
    SELECT player_id, LOWER(gender) AS gender, LOWER(role) AS role,
           CAST(as_at AS DATE) AS snap_date, CAST(rating AS DOUBLE) AS rating
    FROM main.player_rating_v2_snapshots WHERE LOWER(format) = '%s' AND as_at >= '2014-01-01'
  ", fmt_tag)))
  if (nrow(snaps) > 100L && nrow(sq) > 100L) {
    snaps[, snap_date := as.Date(snap_date)]
    sw <- dcast(snaps, player_id + gender + snap_date ~ role, value.var = "rating", fun.aggregate = mean)
    b_c <- intersect(c("batting", "batter", "bat"), names(sw))[1]
    w_c <- intersect(c("bowling", "bowler", "bowl"), names(sw))[1]
    setnames(sw, c(b_c, w_c), c("bat_r", "bwl_r"))
    setkey(sw, player_id, gender, snap_date)
    j_pr2 <- sw[sq, roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
    pr2_t <- j_pr2[, .(
      pr2_bat6 = if (any(is.finite(bat_r))) mean(head(sort(bat_r[is.finite(bat_r)], decreasing = TRUE), 6L)) else NA_real_,
      pr2_bwl5 = if (any(is.finite(bwl_r))) mean(head(sort(bwl_r[is.finite(bwl_r)], decreasing = TRUE), 5L)) else NA_real_,
      pr2_cov  = mean(is.finite(bat_r) | is.finite(bwl_r))
    ), by = .(match_id, team)]
    pr2_m <- merge(
      merge(m_sub[, .(match_id, t1_m, t2_m)], pr2_t, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE),
      pr2_t, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE, suffixes = c("_1", "_2")
    )
    pr2_m[, `:=`(pr2_bat6_diff = pr2_bat6_1 - pr2_bat6_2,
                 pr2_bwl5_diff = pr2_bwl5_1 - pr2_bwl5_2,
                 pr2_cov_diff  = pr2_cov_1  - pr2_cov_2)]
    d <- merge(d, pr2_m[, .(match_id, pr2_bat6_diff, pr2_bwl5_diff, pr2_cov_diff)], by = "match_id", all.x = TRUE)
  }

  # For T20, also attach Phase-XI RAA + Tier Ridge BT (matching v7/v12 stack!)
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
    agg_ph <- function(cum_dt, prefix) {
      parts <- lapply(c("pp", "mid", "dth"), function(ph) {
        cs <- cum_dt[phase == ph, .(player_id, match_date, rate)]
        setkey(cs, player_id, match_date)
        jj <- cs[sq, roll = TRUE, on = .(player_id, match_date = join_date)]
        jj[is.na(rate), rate := 0.0]
        a <- jj[, .(top5 = mean(head(sort(rate, decreasing = TRUE), 5L))), by = .(match_id, team)]
        setnames(a, "top5", paste0(prefix, "_", ph))
        a
      })
      Reduce(function(a, b) merge(a, b, by = c("match_id", "team"), all = TRUE), parts)
    }
    xi_ph <- merge(agg_ph(bat_c, "ph_bat"), agg_ph(bwl_c, "ph_bwl"), by = c("match_id", "team"), all = TRUE)
    phn <- setdiff(names(xi_ph), c("match_id", "team"))
    d <- merge(d, xi_ph, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE)
    setnames(d, phn, paste0("t1_", phn))
    d <- merge(d, xi_ph, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE)
    setnames(d, phn, paste0("t2_", phn))
    d[, `:=`(
      pp_bat_diff  = t1_ph_bat_pp  - t2_ph_bat_pp,
      mid_bat_diff = t1_ph_bat_mid - t2_ph_bat_mid,
      dth_bat_diff = t1_ph_bat_dth - t2_ph_bat_dth,
      pp_bwl_diff  = t1_ph_bwl_pp  - t2_ph_bwl_pp,
      mid_bwl_diff = t1_ph_bwl_mid - t2_ph_bwl_mid,
      dth_bwl_diff = t1_ph_bwl_dth - t2_ph_bwl_dth
    )]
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

  # Tier-Informed Ridge BT (same as v7/v12)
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

  # Compute Online Layoff-Adaptive Kalman EKF strictly chronologically!
  d <- compute_adaptive_kalman(d)

  # Clean missing indicators for day/night
  d[, is_night_clean := fifelse(is.finite(is_night), is_night, 0.0)]
  d[, has_start_time := as.numeric(is.finite(is_night))]
  d[, has_wx := as.numeric(is.finite(humidity_mean))]

  # Feature lists: strictly pre-toss (Base vs +Kalman)
  excl_base <- c("match_id", "match_date", "match_year", "season", "created_at", "team1_wins",
                 "actual_margin", "expected_margin", "outcome_winner", "outcome_type",
                 "team1_won_toss", "toss_elect_bat", "toss_chose_bat_first", "toss_venue_interaction",
                 "team1", "team2", "t1_m", "t2_m", "team1_id", "team2_id", "event_name", "match_type",
                 "gender", "team_type", "venue", "v_m", "seg4", "home_side",
                 "is_night", "is_night_clean", "has_start_time", "has_wx",
                 "humidity_mean", "temp_min", "temp_max", "diurnal_range",
                 "chasing_side", "toss_field_side", "chose_to_field",
                 "kal_diff", "kal_eta", "kal_vsum", "kal_p", "kal_burst_diff", "kal_fast_eta")
  fcols_base <- setdiff(names(d)[vapply(d, is.numeric, logical(1L))], excl_base)
  fcols_kal  <- unique(c(fcols_base, "kal_diff", "kal_eta", "kal_vsum", "kal_burst_diff", "kal_fast_eta"))

  lin_intl_base <- intersect(c("elo_diff_result", "elo_diff_roster", "rt_eta", "rt_diff",
                               "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff",
                               "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
                               "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
                               "bat_matchup_diff", "team1_is_home",
                               "bat_scoring_diff", "bowl_economy_diff"), names(d))
  lin_club_base <- intersect(c("pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "elo_diff_shrunk",
                               "pp_bat_diff", "mid_bat_diff", "dth_bat_diff",
                               "pp_bwl_diff", "mid_bwl_diff", "dth_bwl_diff",
                               "bat_matchup_diff", "team1_is_home",
                               "bat_scoring_diff", "bowl_economy_diff"), names(d))
  lin_intl_kal <- unique(c(lin_intl_base, "kal_eta", "kal_diff", "kal_burst_diff"))
  lin_club_kal <- unique(c(lin_club_base, "kal_eta", "kal_fast_eta", "kal_burst_diff"))

  fit_split_custom <- function(tr_dt, c_i, c_c, lam_i = 8.0, lam_c = 25.0) {
    di <- tr_dt[is_club <= 0.5]; dc <- tr_dt[is_club > 0.5]
    fi <- if (nrow(di) >= 20L) fit_cricket_linear_physics(di, c_i, segment_col = "is_female", lambda = lam_i, halflife_years = 5.0) else NULL
    fc <- if (nrow(dc) >= 20L) fit_cricket_linear_physics(dc, c_c, segment_col = "is_female", lambda = lam_c, halflife_years = 3.5) else NULL
    list(intl = fi, club = fc)
  }
  pred_split_custom <- function(obj_s, te_dt) {
    p <- rep(0.5, nrow(te_dt))
    ii <- which(te_dt$is_club <= 0.5); ci <- which(te_dt$is_club > 0.5)
    if (length(ii) > 0L && !is.null(obj_s$intl)) p[ii] <- predict_cricket_linear_physics(obj_s$intl, te_dt[ii])
    if (length(ci) > 0L && !is.null(obj_s$club)) p[ci] <- predict_cricket_linear_physics(obj_s$club, te_dt[ci])
    p
  }

  oos_l <- list()
  dew_coefs <- list()
  for (yr in 2022:2026) {
    tr <- copy(d[match_year < yr])
    te <- copy(d[match_year == yr])
    if (nrow(te) == 0L || nrow(tr) < 200L) next

    # Strictly causal humidity z-score fit on training fold ONLY
    h_mu <- mean(tr$humidity_mean, na.rm = TRUE)
    h_sd <- stats::sd(tr$humidity_mean, na.rm = TRUE)
    if (!is.finite(h_sd) || h_sd < 1e-3) h_sd <- 15.0
    add_dew_feats <- function(x) {
      z_hum <- fifelse(is.finite(x$humidity_mean), (x$humidity_mean - h_mu) / h_sd, 0.0)
      x[, `:=`(
        z_hum = z_hum,
        dew_night_idx = is_night_clean * z_hum,
        chase_x_day   = chasing_side * (1.0 - is_night_clean) * has_start_time,
        chase_x_night = chasing_side * is_night_clean,
        chase_x_dew   = chasing_side * is_night_clean * z_hum,
        chase_x_field = toss_field_side * is_night_clean,
        home_x_night  = home_side * is_night_clean
      )]
      x
    }
    tr <- add_dew_feats(tr); te <- add_dew_feats(te)

    # 1. Baseline v12/v13 (Linear-Physics + 3-seed Mirrored XGB)
    lam_c <- if (fmt_tag == "t20") 25.0 else 20.0
    p_l_base <- pred_split_custom(fit_split_custom(tr, lin_intl_base, lin_club_base, 8.0, lam_c), te)

    tr_m <- rbind(tr, copy(mirror_d(tr))[, team1_wins := 1 - team1_wins])
    w_tr <- 0.5^(pmax(0, yr - 1 - tr_m$match_year) / 4.5)
    run_xgb3 <- function(cols) {
      dtr  <- xgb.DMatrix(as.matrix(tr_m[, ..cols]), label = tr_m$team1_wins, weight = w_tr)
      dte1 <- xgb.DMatrix(as.matrix(te[, ..cols]))
      dte2 <- xgb.DMatrix(as.matrix(mirror_d(te)[, ..cols]))
      px <- numeric(nrow(te))
      for (sd_i in c(42L, 101L, 777L)) {
        m <- xgb.train(list(objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
                            eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
                            min_child_weight = 25, lambda = 8.0, nthread = 8L, seed = sd_i),
                       dtr, nrounds = 220L, verbose = 0L)
        px <- px + 0.5 * (predict(m, dte1) + (1 - predict(m, dte2))) / 3.0
      }
      px
    }
    p_x_base <- run_xgb3(fcols_base)
    w_lin <- if (fmt_tag == "t20") fifelse(te$is_club > 0.5, 0.50, 0.70) else rep(0.55, nrow(te))
    p_base <- stats::plogis(w_lin * lgt(p_l_base) + (1 - w_lin) * lgt(p_x_base))

    # 2. + Online Adaptive Kalman EKF (both inside Linear-Physics + XGB, AND pure logit blend)
    p_l_kal <- pred_split_custom(fit_split_custom(tr, lin_intl_kal, lin_club_kal, 8.0, lam_c), te)
    p_x_kal <- run_xgb3(fcols_kal)
    p_kal_full <- stats::plogis(w_lin * lgt(p_l_kal) + (1 - w_lin) * lgt(p_x_kal))

    # Also test lightweight logit-head blend of Base + Kalman EKF (learnt strictly on tr!)
    # Use in-sample base linear-physics proxy on tr (or kal_eta directly) -> fit strictly causal residual head on tr_recent
    tr_rec <- tr[match_year >= 2016L]
    # Compute base linear physics on tr_rec via OOF-ish regularized fit? Simpler & cleaner:
    # Fit strictly causal post-toss dew/night logistic offset anchored on Linear-Physics logit on tr!
    # For pre-toss Kalman blend: use fixed 15% Kalman EKF weight in logit space vs full integrated p_kal_full
    p_kal_blend <- stats::plogis(0.85 * lgt(p_base) + 0.15 * lgt(te$kal_p))

    # 3. Pre-toss Day/Night x Home (strictly pre-toss, usable vs Open & Close!)
    lin_intl_pre_dn <- unique(c(lin_intl_base, "home_x_night"))
    lin_club_pre_dn <- unique(c(lin_club_base, "home_x_night"))
    p_l_predn <- pred_split_custom(fit_split_custom(tr, lin_intl_pre_dn, lin_club_pre_dn, 8.0, lam_c), te)
    p_predn   <- stats::plogis(w_lin * lgt(p_l_predn) + (1 - w_lin) * lgt(p_x_base))

    # 4. Post-toss Day/Night + Dew x Toss-Chase (strictly causal on tr, evaluated vs Close & Full OOS!)
    # IMPORTANT: Do NOT divide sparse 6%-coverage `chase_x_dew` by its tiny global SD!
    # Fit an exact antisymmetric L2-regularised offset head directly on natural unit scales:
    #   logit(P) = offset(lgt(p_l_base_tr)) + b1*chasing_side + b2*chase_x_night + b3*chase_x_dew + b4*chase_x_field
    # using base linear-physics predictions on `tr` as offset, with strong L2 ridge (lam_dew = 80)!
    fit_l_base_tr <- fit_split_custom(tr, lin_intl_base, lin_club_base, 8.0, lam_c)
    off_tr <- lgt(pred_split_custom(fit_l_base_tr, tr))
    X_dew_tr <- as.matrix(tr[, .(chasing_side, chase_x_night, chase_x_dew, chase_x_field)])
    X_dew_te <- as.matrix(te[, .(chasing_side, chase_x_night, chase_x_dew, chase_x_field)])
    storage.mode(X_dew_tr) <- "double"; storage.mode(X_dew_te) <- "double"
    X_dew_tr[!is.finite(X_dew_tr)] <- 0.0; X_dew_te[!is.finite(X_dew_te)] <- 0.0
    w_dew <- 0.5^(pmax(0, yr - 1 - tr$match_year) / 4.5)
    # Exact mirror symmetry on (y, off, X_dew) + (1 - y, -off, -X_dew)
    Xdf <- rbind(X_dew_tr, -X_dew_tr)
    odf <- c(off_tr, -off_tr)
    ydf <- c(tr$team1_wins, 1.0 - tr$team1_wins)
    wdf <- rep(w_dew, 2L)
    wsum_d <- sum(wdf)
    lam_dew <- 120.0
    n_tr_d <- nrow(tr)
    obj_d <- function(b) {
      eta <- pmin(20, pmax(-20, odf + as.numeric(Xdf %*% b)))
      p <- stats::plogis(eta)
      -sum(wdf * (ydf * log(pmax(1e-7, p)) + (1 - ydf) * log(pmax(1e-7, 1 - p)))) / wsum_d +
        0.5 * (lam_dew / n_tr_d) * sum(b^2)
    }
    gr_d <- function(b) {
      eta <- pmin(20, pmax(-20, odf + as.numeric(Xdf %*% b)))
      p <- stats::plogis(eta)
      as.numeric(crossprod(Xdf, wdf * (p - ydf))) / wsum_d + (lam_dew / n_tr_d) * b
    }
    b_dew <- stats::optim(rep(0.0, ncol(Xdf)), obj_d, gr_d, method = "BFGS")$par
    names(b_dew) <- colnames(X_dew_tr)
    delta_dew <- as.numeric(X_dew_te %*% b_dew)
    p_base_dew <- stats::plogis(lgt(p_base) + delta_dew)
    p_v14_comb <- stats::plogis(lgt(p_kal_full) + delta_dew)

    # Also fit an explicit clean GLM on tr (chasing_side + chase_x_night + chase_x_dew) offset by lgt(kal_p)
    # just to inspect exact statistical sign & t-stats of the dew-night-chase physics!
    tr_t <- tr[chasing_side != 0 & match_year >= 2018L]
    if (nrow(tr_t) > 100L) {
      g_dew <- stats::glm(team1_wins ~ 0 + offset(lgt(kal_p)) + chasing_side + chase_x_night + chase_x_dew,
                          data = tr_t, family = binomial())
      dew_coefs[[as.character(yr)]] <- list(glm = summary(g_dew)$coefficients[, c(1, 3, 4)], ridge_b = b_dew)
    }

    oos_l[[as.character(yr)]] <- data.table(
      match_id = te$match_id,
      p_kal_only  = te$kal_p,
      p_l_base    = p_l_base,
      p_l_kal     = p_l_kal,
      p_base      = p_base,
      p_kal_blend = p_kal_blend,
      p_kal_full  = p_kal_full,
      p_predn     = p_predn,
      p_base_dew  = p_base_dew,
      p_v14_comb  = p_v14_comb,
      delta_dew   = delta_dew,
      is_night_c  = te$is_night,
      chasing_s   = te$chasing_side,
      dew_idx     = te$dew_night_idx
    )
  }

  oos <- merge(d[match_year >= 2022L], rbindlist(oos_l), by = "match_id")

  # Full OOS (2022-2026) summary
  cat(sprintf("\n--- %s FULL OOS (2022-2026, n=%d | Intl=%d, Club=%d) ---\n",
              toupper(fmt_tag), nrow(oos), sum(oos$is_club == 0), sum(oos$is_club == 1)))
  models_full <- c("p_kal_only", "p_l_base", "p_l_kal", "p_base", "p_kal_blend", "p_kal_full",
                   "p_predn", "p_base_dew", "p_v14_comb")
  l_base_all <- llv(oos$team1_wins, oos$p_base)
  for (mc in models_full) {
    lm <- llv(oos$team1_wins, oos[[mc]])
    pv <- if (mc == "p_base") NA_real_ else stats::t.test(lm - l_base_all)$p.value
    li <- mean(lm[oos$is_club == 0]); lc <- mean(lm[oos$is_club == 1])
    cat(sprintf("  %-14s | ALL %.5f (dBase %+.5f, p=%s) | Intl %.5f | Club %.5f\n",
                mc, mean(lm), mean(lm - l_base_all),
                if (is.na(pv)) "  ----" else sprintf("%.4f", pv), li, lc))
  }

  # Weather + Night subgroup check (strictly OOS)
  sub_wn <- oos[has_wx == 1 & is.finite(is_night_c) & is_night_c == 1 & chasing_s != 0]
  if (nrow(sub_wn) >= 20L) {
    cat(sprintf("\n  [Weather+Night OOS subgroup n=%d]: Base LL=%.5f -> +DewToss LL=%.5f (d=%+.5f)\n",
                nrow(sub_wn),
                mean(llv(sub_wn$team1_wins, sub_wn$p_base)),
                mean(llv(sub_wn$team1_wins, sub_wn$p_base_dew)),
                mean(llv(sub_wn$team1_wins, sub_wn$p_base_dew) - llv(sub_wn$team1_wins, sub_wn$p_base))))
  }
  if (length(dew_coefs) > 0L) {
    cat("\n  Latest training fold (2026) Dew/Night/Chase GLM coeffs & Ridge betas:\n")
    print(round(dew_coefs[[length(dew_coefs)]]$glm, 4))
    cat("  Ridge offset betas (lam=120): ")
    cat(paste(sprintf("%s=%+.4f", names(dew_coefs[[length(dew_coefs)]]$ridge_b), dew_coefs[[length(dew_coefs)]]$ridge_b), collapse = ", "), "\n")
  }

  # Join onto Betfair Open & Close
  oos[, `:=`(t1_k = norm_team(t1_m, gender), t2_k = norm_team(t2_m, gender))]
  jb <- merge(oos, bf_pair, by = c("t1_k", "t2_k"), allow.cartesian = TRUE)
  jb[, dgap := abs(as.integer(match_date - bf_date))]
  jb <- unique(unique(jb[dgap <= 2L][order(dgap)], by = "match_id"), by = "market_id")
  jb <- jb[(team1_wins == 1 & bf_s1 == "WINNER") | (team1_wins == 0 & bf_s2 == "WINNER")]

  cat(sprintf("\n--- %s vs BETFAIR BALANCED OPEN (0.98 <= ov <= 1.10, PRE-TOSS ONLY) ---\n", toupper(fmt_tag)))
  eval_block(jb, "1. Base (v12/v13) OPEN",       "p_base",      NULL,     TRUE)
  eval_block(jb, "2. Standalone Kalman OPEN",    "p_kal_only",  "p_base", TRUE)
  eval_block(jb, "3. Base+15% Kalman Blend OPEN","p_kal_blend", "p_base", TRUE)
  eval_block(jb, "4. +Kalman Full (LP+XGB) OPEN","p_kal_full",  "p_base", TRUE)
  eval_block(jb, "5. +Day/Night x Home OPEN",    "p_predn",     "p_base", TRUE)

  cat(sprintf("\n--- %s vs BETFAIR CLOSING (n=%d verified, 2%% comm) ---\n", toupper(fmt_tag), nrow(jb)))
  eval_block(jb, "1. Base (v12/v13) CLOSE",      "p_base",      NULL,     FALSE)
  eval_block(jb, "2. Standalone Kalman CLOSE",   "p_kal_only",  "p_base", FALSE)
  eval_block(jb, "3. Base+15% Kalman Blend CLS", "p_kal_blend", "p_base", FALSE)
  eval_block(jb, "4. +Kalman Full (LP+XGB) CLS", "p_kal_full",  "p_base", FALSE)
  eval_block(jb, "5. +DayNight+Dew x Chase CLS", "p_base_dew",  "p_base", FALSE)
  eval_block(jb, "6. v14 Comb (Kal+DewToss) CLS","p_v14_comb",  "p_base", FALSE)

  # Split Intl vs Club on Close
  for (seg_nm in c("Intl", "Club")) {
    js <- if (seg_nm == "Intl") jb[is_club == 0] else jb[is_club == 1]
    if (nrow(js) >= 40L) {
      cat(sprintf("\n  [%s %s Betfair CLOSE n=%d]:\n", toupper(fmt_tag), seg_nm, nrow(js)))
      eval_block(js, paste0("Base ", seg_nm),          "p_base",     NULL,     FALSE)
      eval_block(js, paste0("+Kalman Full ", seg_nm),  "p_kal_full", "p_base", FALSE)
      eval_block(js, paste0("+DewToss ", seg_nm),      "p_base_dew", "p_base", FALSE)
      eval_block(js, paste0("v14 Combined ", seg_nm),  "p_v14_comb", "p_base", FALSE)
    }
  }
  invisible(list(oos = oos, jb = jb))
}

res_t20 <- run_format_experiment("t20")
res_odi <- run_format_experiment("odi")

cat(sprintf("\nTotal Experiment 1 runtime: %.1fs\n", proc.time()[[3]] - t0))

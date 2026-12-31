# ==============================================================================
# eval_t20_pr2_backfill_oos.R
# Reproducible Strictly-Causal OOS Benchmark for Pre-2023 T20 pr2 Backfill
# (`t20_pr2_unfloored_backfill_2010_2022.parquet`) on Cricket T20 v15 Champion:
#   - Tune   : 2022-2024 expanding walk-forward (train < yr -> test == yr; Full n=4,415)
#   - Locked : 2025-2026 one-shot holdout (train <= 2024 -> holdout 2025-2026; Full n=3,269)
#   - Pooled : 2022-2026 combined strictly OOS (Full n=7,684)
#   - Frozen : 2027+ strictly untouched
#   - Evaluates Full, Betfair Exchange Closing, Pre-Toss Balanced Opening,
#     all 4 seg4 cuts (M_intl, F_intl, M_club, F_club), and 1/4-Kelly ROI @ 6% AU & 2% comm.
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
  library(xgboost)
})

data.table::setDTthreads(4L)
t0 <- proc.time()[[3]]

pkg_root <- if (file.exists("DESCRIPTION")) "." else "C:/dev/bouncerverse/bouncer"
devtools::load_all(pkg_root, quiet = TRUE)

bdata_dir <- find_bouncerdata_dir(create = FALSE)
if (is.null(bdata_dir) || !dir.exists(bdata_dir)) {
  bdata_dir <- normalizePath(file.path(pkg_root, "..", "bouncerdata"), mustWork = TRUE)
}

CACHE_PATH <- "C:/dev/local_odds_cache/bouncer_autoresearch_t20_features_v1.rds"
BF_PATH    <- "C:/dev/local_odds_cache/betfair/betfair_cricket_closing.parquet"
BF_PR2     <- file.path(bdata_dir, "models", "t20_pr2_unfloored_backfill_2010_2022.parquet")
stopifnot(file.exists(CACHE_PATH), file.exists(BF_PATH), file.exists(BF_PR2))

d_orig <- as.data.table(readRDS(CACHE_PATH))
d_orig <- d_orig[match_year <= 2026L]

# 1. Attach pre-2023 T20 pr2 backfill strictly to match_year <= 2022L (leaving 2023-2026 untouched)
con <- get_db_connection(path = file.path(bdata_dir, "bouncer.duckdb"), read_only = TRUE)
sq_all <- as.data.table(DBI::dbGetQuery(con, "
  SELECT CAST(match_id AS VARCHAR) AS match_id, team, CAST(player_id AS VARCHAR) AS player_id
  FROM main.match_squads
"))
DBI::dbDisconnect(con, shutdown = TRUE)

bf <- as.data.table(arrow::read_parquet(BF_PR2))
bf[, `:=`(player_id = as.character(player_id), gender = tolower(as.character(gender)),
          role = tolower(as.character(role)), snap_date = as.Date(snap_date), rating = as.numeric(rating))]

mids_pre <- unique(as.character(d_orig[match_year <= 2022L]$match_id))
sq_pre <- sq_all[match_id %in% mids_pre]
sq_pre <- merge(sq_pre, d_orig[match_year <= 2022L, .(
  match_id = as.character(match_id), match_date = as.Date(match_date),
  gender = tolower(as.character(gender)), t1_m = as.character(t1_m), t2_m = as.character(t2_m)
)], by = "match_id")
sq_pre[, `:=`(
  join_date = match_date - 1L,
  tm_n = bouncer:::.norm_orientation_team(team),
  t1_n = bouncer:::.norm_orientation_team(t1_m),
  t2_n = bouncer:::.norm_orientation_team(t2_m)
)]
sq_pre[, side := fifelse(team == t1_m | tm_n == t1_n, 1L,
                 fifelse(team == t2_m | tm_n == t2_n, 2L, NA_integer_))]
sq_pre <- sq_pre[!is.na(side)]

sw_bf <- dcast(bf, player_id + gender + snap_date ~ role, value.var = "rating", fun.aggregate = mean)
setnames(sw_bf, c("batter", "bowler"), c("bat_r", "bwl_r"))
setkey(sw_bf, player_id, gender, snap_date)
j_pre <- sw_bf[sq_pre, roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
pr2_pre_t <- j_pre[, .(
  pr2_bat6 = if (any(is.finite(bat_r))) mean(head(sort(bat_r[is.finite(bat_r)], decreasing = TRUE), 6L)) else NA_real_,
  pr2_bwl5 = if (any(is.finite(bwl_r))) mean(head(sort(bwl_r[is.finite(bwl_r)], decreasing = TRUE), 5L)) else NA_real_,
  pr2_cov  = mean(is.finite(bat_r) | is.finite(bwl_r))
), by = .(match_id, side)]
pm_pre <- merge(
  pr2_pre_t[side == 1L, .(match_id, b6_1 = pr2_bat6, w5_1 = pr2_bwl5, cv_1 = pr2_cov)],
  pr2_pre_t[side == 2L, .(match_id, b6_2 = pr2_bat6, w5_2 = pr2_bwl5, cv_2 = pr2_cov)],
  by = "match_id"
)
pm_pre[, `:=`(bf_bat6_diff = b6_1 - b6_2, bf_bwl5_diff = w5_1 - w5_2, bf_cov_diff = cv_1 - cv_2)]

d_bf <- copy(d_orig)
m_idx <- match(as.character(d_bf$match_id), pm_pre$match_id)
pre_mask <- d_bf$match_year <= 2022L & !is.na(m_idx)
d_bf[pre_mask, `:=`(
  pr2_bat6_diff = pm_pre$bf_bat6_diff[m_idx[pre_mask]],
  pr2_bwl5_diff = pm_pre$bf_bwl5_diff[m_idx[pre_mask]],
  pr2_cov_diff  = pm_pre$bf_cov_diff[m_idx[pre_mask]]
)]
d_bf[pre_mask, pr2_comp_diff := 0.55 * fifelse(is.finite(pr2_bat6_diff), pr2_bat6_diff, 0.0) +
                                0.45 * fifelse(is.finite(pr2_bwl5_diff), pr2_bwl5_diff, 0.0)]

# Assert 2023-2026 pr2 columns are 100% untouched
stopifnot(identical(d_orig[match_year >= 2023L]$pr2_bat6_diff, d_bf[match_year >= 2023L]$pr2_bat6_diff))
cat(sprintf("Pre-2023 T20 pr2 backfill: <=2024 coverage %.1f%% -> %.1f%% (2022: 0.0%% -> %.1f%%)\n",
            100 * mean(is.finite(d_orig[match_year <= 2024L]$pr2_bat6_diff)),
            100 * mean(is.finite(d_bf[match_year <= 2024L]$pr2_bat6_diff)),
            100 * mean(is.finite(d_bf[match_year == 2022L]$pr2_bat6_diff))))

# 2. Strictly causal predictions: Tune (2022, 2023, 2024 expanding) + Locked (train <= 2024 -> 2025-2026)
run_all_splits <- function(dt_in) {
  dd <- copy(dt_in)
  dd[, (intersect(c("base_pred_win", "base_pred_margin"), names(dd))) := NULL]
  parts <- list()
  for (yr in 2022:2024) {
    tr <- dd[match_year < yr]; te <- copy(dd[match_year == yr])
    te[, (intersect(c("team1_wins", "actual_margin", "outcome_winner"), names(te))) := NULL]
    fit <- fit_cricket_t20_v15(tr, seeds = c(42L, 101L, 777L), nthread = 4L)
    parts[[as.character(yr)]] <- predict_cricket_t20_v15(fit, te)
  }
  tr_l <- dd[match_year <= 2024L]; te_l <- copy(dd[match_year %in% 2025:2026])
  te_l[, (intersect(c("team1_wins", "actual_margin", "outcome_winner"), names(te_l))) := NULL]
  fit_l <- fit_cricket_t20_v15(tr_l, seeds = c(42L, 101L, 777L), nthread = 4L)
  parts[["locked"]] <- predict_cricket_t20_v15(fit_l, te_l)
  rbindlist(parts)
}

p_base <- run_all_splits(d_orig)
p_bf   <- run_all_splits(d_bf)

# 3. Evaluation helpers
clip_p <- function(p) pmin(1 - 1e-6, pmax(1e-6, as.numeric(p)))
ll_bin <- function(y, p) -(y * log(clip_p(p)) + (1 - y) * log(1 - clip_p(p)))

cluster_bootstrap_p <- function(diff_vec, cluster_id, B = 4000L, seed = 20261215L) {
  ok <- is.finite(diff_vec) & !is.na(cluster_id)
  dv <- diff_vec[ok]; cl <- as.character(cluster_id[ok])
  if (length(dv) < 5L || max(abs(dv)) < 1e-12) return(1.0)
  cl_dt <- data.table(cl = cl, d = dv)[, .(s = sum(d), k = .N), by = cl]
  G <- nrow(cl_dt); set.seed(seed)
  idx <- matrix(sample.int(G, G * B, replace = TRUE), nrow = G, ncol = B)
  bm <- colSums(matrix(cl_dt$s[idx], nrow = G, ncol = B)) / colSums(matrix(cl_dt$k[idx], nrow = G, ncol = B))
  min(1.0, 2.0 * min(mean(bm <= 0.0), mean(bm >= 0.0)))
}

calc_qkelly_roi <- function(y, pm, o1, o2, pb, comm = 0.06, min_edge = 0.03, max_odds = 8.0) {
  b1 <- is.finite(o1) & o1 > 1.01 & o1 <= max_odds & ((pm - pb) >= min_edge)
  b2 <- is.finite(o2) & o2 > 1.01 & o2 <= max_odds & (((1 - pm) - (1 - pb)) >= min_edge)
  s_v <- numeric(0); pnl_v <- numeric(0)
  if (any(b1)) {
    bn <- (1 - comm) * (o1[b1] - 1); f1 <- pmin(0.05, pmax(0, 0.25 * (pm[b1] * bn - (1 - pm[b1])) / bn))
    kp <- f1 > 0; s_v <- c(s_v, f1[kp]); pnl_v <- c(pnl_v, ifelse(y[b1][kp] == 1, f1[kp] * bn[kp], -f1[kp]))
  }
  if (any(b2)) {
    bn <- (1 - comm) * (o2[b2] - 1); p2 <- 1 - pm[b2]; f2 <- pmin(0.05, pmax(0, 0.25 * (p2 * bn - (1 - p2)) / bn))
    kp <- f2 > 0; s_v <- c(s_v, f2[kp]); pnl_v <- c(pnl_v, ifelse(y[b2][kp] == 0, f2[kp] * bn[kp], -f2[kp]))
  }
  list(n = length(s_v), roi_pct = if (sum(s_v) > 0) 100 * sum(pnl_v) / sum(s_v) else 0.0)
}

bf_raw <- as.data.table(arrow::read_parquet(BF_PATH))
mo <- bf_raw[market_type == "MATCH_ODDS" & is.finite(closing_fair_p) & closing_ltp > 1.0 & status %in% c("WINNER", "LOSER")]
mo[, n_r := .N, by = market_id]; mo2 <- mo[n_r == 2L]
norm_team <- function(x, gender = NULL) {
  s <- tolower(trimws(as.character(x)))
  is_w <- grepl("\\b(women|woman|\\(w\\)|w\\b|wbbl|wpl|womens)\\b", s)
  if (!is.null(gender)) is_w <- is_w | (tolower(as.character(gender)) == "female")
  s <- gsub("\\b(women|woman|\\(w\\)|w|men|xi)\\b", " ", s)
  paste0(trimws(gsub("\\s+", " ", gsub("[^a-z0-9]+", " ", s))), ifelse(is_w, " [w]", " [m]"))
}
mo2[, `:=`(bf_date = as.Date(substr(as.character(open_date), 1, 10)),
           ev_w = grepl("\\b(women|woman|\\(w\\)|wbbl|wpl|womens)\\b", tolower(event_name)))]
mo2[, r_norm := norm_team(runner_name, ifelse(ev_w, "female", "male"))]
m_idx_bf <- mo2[, .(r1 = r_norm[1], r2 = r_norm[2], p1 = closing_fair_p[1], p2 = closing_fair_p[2],
                    o1 = closing_ltp[1], o2 = closing_ltp[2], op1 = opening_ltp[1], op2 = opening_ltp[2],
                    s1 = status[1], s2 = status[2], bf_date = bf_date[1]), by = market_id]
bf_pair <- rbind(
  m_idx_bf[, .(market_id, bf_date, t1_k = r1, t2_k = r2, bf_p1 = p1, bf_o1 = o1, bf_o2 = o2, bf_op1 = op1, bf_op2 = op2, bf_s1 = s1, bf_s2 = s2)],
  m_idx_bf[, .(market_id, bf_date, t1_k = r2, t2_k = r1, bf_p1 = p2, bf_o1 = o2, bf_o2 = o1, bf_op1 = op2, bf_op2 = op1, bf_s1 = s2, bf_s2 = s1)]
)

ev_all <- copy(d_orig[match_year %in% 2022:2026, .(match_id = as.character(match_id), match_date, match_year, team1_wins, t1_m, t2_m, gender, seg4, event_month)])
ev_all[, `:=`(
  p0     = p_base[match(match_id, match_id)]$pred_win,
  p1     = p_bf[match(match_id, match_id)]$pred_win,
  pre0   = clip_p(plogis(p_base[match(match_id, match_id)]$eta_pre_toss)),
  pre1   = clip_p(plogis(p_bf[match(match_id, match_id)]$eta_pre_toss)),
  t1_k   = norm_team(t1_m, gender),
  t2_k   = norm_team(t2_m, gender)
)]

report_split <- function(dt_s, lbl) {
  l0 <- ll_bin(dt_s$team1_wins, dt_s$p0); l1 <- ll_bin(dt_s$team1_wins, dt_s$p1)
  p_cl <- cluster_bootstrap_p(l1 - l0, dt_s$event_month)
  cat(sprintf("\n=== %s FULL (n=%d) ===\n", lbl, nrow(dt_s)))
  cat(sprintf("  ALL: %.5f -> %.5f (%+6.1fbp, p_clust=%.4f) | Mi %+5.1f | Fi %+5.1f | Mc %+5.1f | Fc %+5.1f\n",
              mean(l0), mean(l1), 10000 * mean(l1 - l0), p_cl,
              10000 * mean((l1 - l0)[dt_s$seg4 == "M_intl"]),
              10000 * mean((l1 - l0)[dt_s$seg4 == "F_intl"]),
              10000 * mean((l1 - l0)[dt_s$seg4 == "M_club"]),
              10000 * mean((l1 - l0)[dt_s$seg4 == "F_club"])))

  jb <- merge(dt_s, bf_pair, by = c("t1_k", "t2_k"), allow.cartesian = TRUE)
  jb[, dgap := abs(as.integer(match_date - bf_date))]
  jb <- unique(jb[dgap <= 2L][order(dgap)], by = "match_id")
  jb <- jb[(team1_wins == 1 & bf_s1 == "WINNER") | (team1_wins == 0 & bf_s2 == "WINNER")]
  lb <- ll_bin(jb$team1_wins, jb$bf_p1); lm0 <- ll_bin(jb$team1_wins, jb$p0); lm1 <- ll_bin(jb$team1_wins, jb$p1)
  p_b <- cluster_bootstrap_p(lm1 - lm0, jb$event_month)
  k6_0 <- calc_qkelly_roi(jb$team1_wins, jb$p0, jb$bf_o1, jb$bf_o2, jb$bf_p1, comm = 0.06)
  k6_1 <- calc_qkelly_roi(jb$team1_wins, jb$p1, jb$bf_o1, jb$bf_o2, jb$bf_p1, comm = 0.06)
  cat(sprintf("  BF CLOSE (n=%d, BF=%.5f): vsBF %+6.1f -> %+6.1fbp (d=%+5.1fbp, p_clust=%.4f) | 1/4K@6%% %+5.2f%% -> %+5.2f%%\n",
              nrow(jb), mean(lb), 10000 * mean(lm0 - lb), 10000 * mean(lm1 - lb), 10000 * mean(lm1 - lm0), p_b,
              k6_0$roi_pct, k6_1$roi_pct))
  for (sg in c("M_intl", "F_intl", "M_club", "F_club")) {
    idx <- jb$seg4 == sg
    cat(sprintf("    %-6s (n=%3d): vsBF %+6.1f -> %+6.1fbp (d=%+5.1fbp)\n",
                sg, sum(idx), 10000 * mean((lm0 - lb)[idx]), 10000 * mean((lm1 - lb)[idx]), 10000 * mean((lm1 - lm0)[idx])))
  }

  jop <- jb[is.finite(bf_op1) & is.finite(bf_op2) & bf_op1 > 1.01 & bf_op2 > 1.01]
  jop[, ov := 1 / bf_op1 + 1 / bf_op2]; jop <- jop[ov >= 0.98 & ov <= 1.10]
  jop[, bf_op_p1 := (1 / bf_op1) / ov]
  lo <- ll_bin(jop$team1_wins, jop$bf_op_p1); lp0 <- ll_bin(jop$team1_wins, jop$pre0); lp1 <- ll_bin(jop$team1_wins, jop$pre1)
  p_o <- cluster_bootstrap_p(lp1 - lp0, jop$event_month)
  ko0 <- calc_qkelly_roi(jop$team1_wins, jop$pre0, jop$bf_op1, jop$bf_op2, jop$bf_op_p1, comm = 0.06)
  ko1 <- calc_qkelly_roi(jop$team1_wins, jop$pre1, jop$bf_op1, jop$bf_op2, jop$bf_op_p1, comm = 0.06)
  cat(sprintf("  BALANCED OPEN PRE-TOSS (n=%d, Open=%.5f): vsOpen %+6.1f -> %+6.1fbp (d=%+5.1fbp, p_clust=%.4f) | 1/4K@6%% %+5.2f%% -> %+5.2f%%\n",
              nrow(jop), mean(lo), 10000 * mean(lp0 - lo), 10000 * mean(lp1 - lo), 10000 * mean(lp1 - lp0), p_o,
              ko0$roi_pct, ko1$roi_pct))
}

report_split(ev_all[match_year %in% 2022:2024], "TUNE 2022-2024")
report_split(ev_all[match_year %in% 2025:2026], "LOCKED 2025-2026")
report_split(ev_all,                            "POOLED OOS 2022-2026")
cat(sprintf("\nTotal runtime: %.1fs\n", proc.time()[[3]] - t0))

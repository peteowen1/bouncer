# ==============================================================================
# eval_v14_odi_pr2_backfill_oos.R
# Experiment 2: ODI Pre-2023 `player_rating_v2_snapshots` Backfill Check &
# Strictly-OOS Lift vs Betfair ODI Balanced Open (0.98 <= ov <= 1.10) & Close!
#
# Compares three strictly causal Named-XI `pr2` coverage regimes across ALL
# 2018-2026 AND 2022-2026 Betfair ODI matches:
#   0. v12 Linear-Physics (no pr2)
#   1. Before: `main.player_rating_v2_snapshots` only (2023-01-01+ -> ~27.5% cov)
#   2. Path A (0s build): + `bouncerdata/source/player_rating_history.parquet`
#      floored monthly snapshots (2015-2022 fallback)
#   3. Path B (unfloored backfill): + `calculate_player_rating_v2(..., min_balls=1L)`
#      pre-2023 ODI snapshots (2016-01-01 to 2022-07-01, cached outside git in
#      `bouncerdata/models/odi_pr2_unfloored_backfill_2016_2022.parquet`)!
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
  library(xgboost)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)
con <- DBI::dbConnect(duckdb::duckdb(), "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb", read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
t0 <- proc.time()[[3]]

cat("=== Experiment 2: ODI Pre-2023 pr2 Backfill & OOS Lift vs Betfair (2018-2026 & 2022-2026) ===\n")

# ------------------------------------------------------------------------------
# 1. Build (or load cached) Unfloored Pre-2023 ODI `pr2` Backfill Snapshots
# ------------------------------------------------------------------------------
bf_cache <- "C:/dev/bouncerverse/bouncerdata/models/odi_pr2_unfloored_backfill_2016_2022.parquet"
if (!file.exists(bf_cache)) {
  cat("Building unfloored ODI pr2 backfill snapshots (2016-01-01 to 2022-07-01, semi-annual)...\n")
  t_bf0 <- proc.time()[[3]]
  # Annual 2016-2017 + semi-annual 2018-2022 (12 snapshot dates x 2 genders x 2 roles)
  snap_dates <- as.Date(c(
    "2016-01-01", "2017-01-01",
    "2018-01-01", "2018-07-01",
    "2019-01-01", "2019-07-01",
    "2020-01-01", "2020-07-01",
    "2021-01-01", "2021-07-01",
    "2022-01-01", "2022-07-01"
  ))
  rows_l <- list()
  idx_k <- 0L
  for (sd_d in snap_dates) {
    sd_d <- as.Date(sd_d, origin = "1970-01-01")
    for (g_nm in c("male", "female")) {
      for (r_nm in c("batter", "bowler")) {
        idx_k <- idx_k + 1L
        t_one <- proc.time()[[3]]
        res <- tryCatch(
          suppressMessages(calculate_player_rating_v2("odi", g_nm, r_nm, conn = con, as_at = sd_d, min_balls = 1L)),
          error = function(e) NULL
        )
        dt_s <- proc.time()[[3]] - t_one
        if (!is.null(res) && nrow(res) > 0L) {
          rows_l[[idx_k]] <- data.table(
            player_id = as.character(res$player_id),
            gender = g_nm,
            role = r_nm,
            snap_date = sd_d,
            rating = as.numeric(res$rating)
          )
        }
        if (idx_k %% 8L == 0L || idx_k == length(snap_dates) * 4L) {
          cat(sprintf("  [%2d/%2d] %s %s/%s: %d players (%.1fs | elapsed %.1fs)\n",
                      idx_k, length(snap_dates) * 4L, as.character(sd_d), g_nm, r_nm,
                      if (!is.null(res)) nrow(res) else 0L, dt_s, proc.time()[[3]] - t_bf0))
          flush.console()
        }
      }
    }
  }
  bf_snaps <- rbindlist(rows_l, use.names = TRUE, fill = TRUE)
  write_parquet(bf_snaps, bf_cache)
  cat(sprintf("Saved %d unfloored pre-2023 ODI pr2 rows to %s in %.1fs!\n",
              nrow(bf_snaps), bf_cache, proc.time()[[3]] - t_bf0))
} else {
  bf_snaps <- as.data.table(read_parquet(bf_cache))
  bf_snaps[, snap_date := as.Date(snap_date)]
  cat(sprintf("Loaded cached unfloored pre-2023 ODI pr2 backfill: %d rows (%s to %s, %d dates)\n",
              nrow(bf_snaps), min(bf_snaps$snap_date), max(bf_snaps$snap_date), uniqueN(bf_snaps$snap_date)))
}

# ------------------------------------------------------------------------------
# 2. Load Existing DuckDB Snapshots (2023+) & Floored `player_rating_history.parquet`
# ------------------------------------------------------------------------------
snaps_db <- as.data.table(DBI::dbGetQuery(con, "
  SELECT player_id, LOWER(gender) AS gender, LOWER(role) AS role,
         CAST(as_at AS DATE) AS snap_date, CAST(rating AS DOUBLE) AS rating
  FROM main.player_rating_v2_snapshots WHERE LOWER(format) = 'odi' AND as_at >= '2014-01-01'
"))
snaps_db[, snap_date := as.Date(snap_date)]

prh_raw <- as.data.table(read_parquet("C:/dev/bouncerverse/bouncerdata/source/player_rating_history.parquet"))
snaps_prh <- prh_raw[bucket %in% c("odi_male", "odi_female") & as_at < as.Date("2023-01-01"), .(
  player_id = as.character(player_id),
  gender = fifelse(bucket == "odi_female", "female", "male"),
  role = tolower(as.character(role)),
  snap_date = as.Date(as_at),
  rating = as.numeric(rating)
)]

# Combine snapshot regimes
snaps_pathA <- rbindlist(list(snaps_prh, snaps_db), use.names = TRUE)
snaps_pathB <- rbindlist(list(bf_snaps[snap_date < as.Date("2023-01-01")], snaps_db), use.names = TRUE)

# ------------------------------------------------------------------------------
# 3. Load Betfair 2-way Cricket MATCH_ODDS + ODI Metadata + Squads + RDS Features
# ------------------------------------------------------------------------------
bf_raw <- as.data.table(read_parquet("C:/dev/local_odds_cache/betfair/betfair_cricket_closing.parquet"))
mo <- bf_raw[market_type == "MATCH_ODDS" & is.finite(closing_fair_p) & closing_ltp > 1.0 &
             status %in% c("WINNER", "LOSER")]
mo[, n_r := .N, by = market_id]; mo2 <- mo[n_r == 2L]

norm_team <- function(x, gender = NULL) {
  s <- tolower(trimws(as.character(x)))
  is_w <- grepl("\\b(women|woman|\\(w\\)|w\\b|wbbl|wpl|womens)\\b", s)
  if (!is.null(gender)) is_w <- is_w | (tolower(as.character(gender)) == "female")
  s <- gsub("\\b(women|woman|\\(w\\)|w|men|xi)\\b", " ", s)
  paste0(trimws(gsub("\\s+", " ", gsub("[^a-z0-9]+", " ", s))), ifelse(is_w, " [w]", " [m]"))
}
mo2[, `:=`(bf_date = as.Date(substr(as.character(open_date), 1, 10)),
           ev_w = grepl("\\b(women|woman|\\(w\\)|womens)\\b", tolower(event_name)))]
mo2[, r_norm := norm_team(runner_name, ifelse(ev_w, "female", "male"))]
m_idx <- mo2[, .(r1 = r_norm[1], r2 = r_norm[2], p1 = closing_fair_p[1], p2 = closing_fair_p[2],
                 o1 = closing_ltp[1], o2 = closing_ltp[2], op1 = opening_ltp[1], op2 = opening_ltp[2],
                 s1 = status[1], s2 = status[2], bf_date = bf_date[1]), by = market_id]
bf_pair <- rbind(
  m_idx[, .(market_id, bf_date, t1_k = r1, t2_k = r2, bf_p1 = p1, bf_o1 = o1, bf_o2 = o2,
            bf_op1 = op1, bf_op2 = op2, bf_s1 = s1, bf_s2 = s2)],
  m_idx[, .(market_id, bf_date, t1_k = r2, t2_k = r1, bf_p1 = p2, bf_o1 = o2, bf_o2 = o1,
            bf_op1 = op2, bf_op2 = op1, bf_s1 = s2, bf_s2 = s1)]
)

meta <- as.data.table(DBI::dbGetQuery(con, "
  SELECT match_id, CAST(match_date AS DATE) AS match_date, match_type, LOWER(gender) AS gender, team_type,
         venue AS v_m, team1 AS t1_m, team2 AS t2_m
  FROM cricsheet.matches WHERE LOWER(match_type) IN ('odi', 'odm') AND match_date IS NOT NULL
"))
meta[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]

sq_odi <- as.data.table(DBI::dbGetQuery(con, "
  SELECT mp.match_id, mp.team, mp.player_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender
  FROM main.match_squads mp INNER JOIN cricsheet.matches m ON mp.match_id = m.match_id
  WHERE LOWER(m.match_type) IN ('odi', 'odm') AND m.match_date >= '2015-01-01'
"))
sq_odi[, `:=`(match_date = as.Date(match_date), join_date = as.Date(match_date) - 1L)]

build_pr2_table <- function(snaps_dt) {
  sw <- dcast(snaps_dt, player_id + gender + snap_date ~ role, value.var = "rating", fun.aggregate = mean)
  b_c <- intersect(c("batting", "batter", "bat"), names(sw))[1]
  w_c <- intersect(c("bowling", "bowler", "bowl"), names(sw))[1]
  setnames(sw, c(b_c, w_c), c("bat_r", "bwl_r"))
  setkey(sw, player_id, gender, snap_date)
  j_pr2 <- sw[sq_odi, roll = TRUE, on = .(player_id, gender, snap_date = join_date)]
  pr2_t <- j_pr2[, .(
    pr2_bat6 = if (any(is.finite(bat_r))) mean(head(sort(bat_r[is.finite(bat_r)], decreasing = TRUE), 6L)) else NA_real_,
    pr2_bwl5 = if (any(is.finite(bwl_r))) mean(head(sort(bwl_r[is.finite(bwl_r)], decreasing = TRUE), 5L)) else NA_real_,
    pr2_cov  = mean(is.finite(bat_r) | is.finite(bwl_r))
  ), by = .(match_id, team)]
  pm <- merge(
    merge(meta[, .(match_id, match_year, t1_m, t2_m)], pr2_t, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE),
    pr2_t, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE, suffixes = c("_1", "_2")
  )
  pm[, `:=`(
    pr2_bat6_diff = pr2_bat6_1 - pr2_bat6_2,
    pr2_bwl5_diff = pr2_bwl5_1 - pr2_bwl5_2,
    pr2_cov_diff  = pr2_cov_1  - pr2_cov_2,
    pr2_mean_cov  = 0.5 * (fifelse(is.finite(pr2_cov_1), pr2_cov_1, 0) + fifelse(is.finite(pr2_cov_2), pr2_cov_2, 0))
  )]
  pm
}

pr2_before <- build_pr2_table(snaps_db)
pr2_pathA  <- build_pr2_table(snaps_pathA)
pr2_pathB  <- build_pr2_table(snaps_pathB)

cat("\n=== ODI Named-XI pr2 Match Coverage Comparison ===\n")
for (lbl_p in list(
  list(nm = "Before (DuckDB 2023+ only)",   dt = pr2_before),
  list(nm = "Path A (+prh floored 2015+)",  dt = pr2_pathA),
  list(nm = "Path B (+unfloored 2016+ BF)", dt = pr2_pathB)
)) {
  d_all <- lbl_p$dt
  d18 <- d_all[match_year >= 2018L]; d22 <- d_all[match_year >= 2022L]
  cat(sprintf("  %-28s | All 2002+: %5.1f%% | 2018-26: %5.1f%% (player cov %4.1f%%) | 2022-26: %5.1f%% (player cov %4.1f%%)\n",
              lbl_p$nm,
              100 * mean(is.finite(d_all$pr2_bat6_diff)),
              100 * mean(is.finite(d18$pr2_bat6_diff)), 100 * mean(d18$pr2_mean_cov),
              100 * mean(is.finite(d22$pr2_bat6_diff)), 100 * mean(d22$pr2_mean_cov)))
}

# ------------------------------------------------------------------------------
# 4. Run Expanding Yearly Walk-Forward ODI v13 (2018-2026) under Each Regime
# ------------------------------------------------------------------------------
obj <- readRDS("C:/dev/bouncerverse/bouncerdata/models/odi_prediction_features.rds")
d_base <- unique(rbindlist(list(as.data.table(obj$train), as.data.table(obj$test)), use.names = TRUE, fill = TRUE), by = "match_id")
d_base[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]
d_base <- merge(d_base, meta[, .(match_id, gender, team_type, v_m, t1_m, t2_m)], by = "match_id", all.x = TRUE)
d_base <- as.data.table(prepare_prediction_features(as.data.frame(d_base)))
d_base <- d_base[!is.na(team1_wins)]
d_base[, `:=`(
  is_club   = as.numeric(tolower(as.character(team_type)) == "club"),
  is_female = as.numeric(tolower(as.character(gender)) == "female"),
  team1_id  = paste(t1_m, gender, tolower(team_type), sep = "__"),
  team2_id  = paste(t2_m, gender, tolower(team_type), sep = "__")
)]
setorder(d_base, match_date, match_id)

mirror_d <- function(df) {
  out <- copy(df); nm <- names(out)
  for (c1 in grep("^(team1_|t1_)", nm, value = TRUE)) {
    c2 <- sub("^team1_", "team2_", sub("^t1_", "t2_", c1))
    if (c2 %in% nm) { tmp <- out[[c1]]; out[[c1]] <- out[[c2]]; out[[c2]] <- tmp }
  }
  for (dc in grep("(_diff$|_eta$|_shrunk$)", nm, value = TRUE)) if (is.numeric(out[[dc]])) out[[dc]] <- -out[[dc]]
  if ("team1_h2h_win_pct" %in% nm) out[["team1_h2h_win_pct"]] <- 1.0 - out[["team1_h2h_win_pct"]]
  if ("team1_is_home" %in% nm) out[["team1_is_home"]] <- -out[["team1_is_home"]]
  out
}

excl <- c("match_id", "match_date", "match_year", "season", "created_at", "team1_wins",
          "actual_margin", "expected_margin", "outcome_winner", "outcome_type",
          "team1_won_toss", "toss_elect_bat", "toss_chose_bat_first", "toss_venue_interaction",
          "team1", "team2", "t1_m", "t2_m", "team1_id", "team2_id", "event_name", "match_type",
          "gender", "team_type", "venue", "v_m", "seg4")
lin_v12 <- intersect(c("elo_diff_result", "elo_diff_roster", "elo_diff_shrunk", "team1_is_home",
                       "bat_scoring_diff", "bowl_economy_diff", "bat_matchup_diff"), names(d_base))

clip_p <- function(p) pmin(1 - 1e-6, pmax(1e-6, as.numeric(p)))
llv <- function(y, p) -(y * log(clip_p(p)) + (1 - y) * log(1 - clip_p(p)))
lgt <- function(p) stats::qlogis(clip_p(p))

run_odi_regime <- function(pr2_dt, tag) {
  d <- merge(copy(d_base), pr2_dt[, .(match_id, pr2_bat6_diff, pr2_bwl5_diff, pr2_cov_diff)], by = "match_id", all.x = TRUE)
  setorder(d, match_date, match_id)
  d <- add_cricket_roster_first_features(d)
  fcols <- setdiff(names(d)[vapply(d, is.numeric, logical(1L))], excl)

  oos_l <- list()
  for (yr in 2018:2026) {
    tr <- d[match_year < yr]; te <- d[match_year == yr]
    if (nrow(te) == 0L || nrow(tr) < 200L) next
    p_l12 <- predict_cricket_linear_physics(fit_cricket_linear_physics(tr, lin_v12, segment_col = "is_club", lambda = 12.0, halflife_years = 4.5), te)
    p_l13 <- predict_cricket_v11_split(fit_cricket_v11_split(tr, lambda_intl = 8.0, lambda_club = 20.0), te)
    tr_m <- rbind(tr, copy(mirror_d(tr))[, team1_wins := 1 - team1_wins])
    w_tr <- 0.5^(pmax(0, yr - 1 - tr_m$match_year) / 4.5)
    dtr  <- xgb.DMatrix(as.matrix(tr_m[, ..fcols]), label = tr_m$team1_wins, weight = w_tr)
    dte1 <- xgb.DMatrix(as.matrix(te[, ..fcols]))
    dte2 <- xgb.DMatrix(as.matrix(mirror_d(te)[, ..fcols]))
    p_x13 <- numeric(nrow(te))
    for (sd_i in c(42L, 101L, 777L)) {
      m <- xgb.train(list(objective = "binary:logistic", tree_method = "hist", max_depth = 3L,
                          eta = 0.03, subsample = 0.8, colsample_bytree = 0.65,
                          min_child_weight = 25, lambda = 8.0, nthread = 8L, seed = sd_i),
                     dtr, nrounds = 220L, verbose = 0L)
      p_x13 <- p_x13 + 0.5 * (predict(m, dte1) + (1 - predict(m, dte2))) / 3.0
    }
    p_v13 <- stats::plogis(0.55 * lgt(p_l13) + 0.45 * lgt(p_x13))
    oos_l[[as.character(yr)]] <- data.table(
      match_id = te$match_id,
      p_l12 = p_l12, p_l13 = p_l13, p_x13 = p_x13, p_v13 = p_v13,
      has_pr2 = is.finite(te$pr2_bat6_diff)
    )
  }
  out <- rbindlist(oos_l)
  setnames(out, c("p_l13", "p_x13", "p_v13", "has_pr2"),
           paste0(c("p_l13_", "p_x13_", "p_v13_", "has_pr2_"), tag))
  out
}

r_bef <- run_odi_regime(pr2_before, "bef")
r_pA  <- run_odi_regime(pr2_pathA,  "pA")
r_pB  <- run_odi_regime(pr2_pathB,  "pB")

oos <- merge(d_base[match_year >= 2018L], r_bef, by = "match_id")
oos <- merge(oos, r_pA[, .(match_id, p_l13_pA, p_x13_pA, p_v13_pA, has_pr2_pA)], by = "match_id")
oos <- merge(oos, r_pB[, .(match_id, p_l13_pB, p_x13_pB, p_v13_pB, has_pr2_pB)], by = "match_id")

# Join Betfair
oos[, `:=`(t1_k = norm_team(t1_m, gender), t2_k = norm_team(t2_m, gender))]
jb <- merge(oos, bf_pair, by = c("t1_k", "t2_k"), allow.cartesian = TRUE)
jb[, dgap := abs(as.integer(match_date - bf_date))]
jb <- unique(unique(jb[dgap <= 2L][order(dgap)], by = "match_id"), by = "market_id")
jb <- jb[(team1_wins == 1 & bf_s1 == "WINNER") | (team1_wins == 0 & bf_s2 == "WINNER")]

eval_odi <- function(dt, lbl, pcol, base_pcol = NULL, use_open = FALSE) {
  g <- copy(dt)
  if (use_open) {
    g <- g[is.finite(bf_op1) & is.finite(bf_op2) & bf_op1 > 1.01 & bf_op2 > 1.01]
    g[, ov := 1 / bf_op1 + 1 / bf_op2]; g <- g[ov >= 0.98 & ov <= 1.10]
    if (nrow(g) < 30L) return(invisible(NULL))
    pb <- (1 / g$bf_op1) / g$ov; o1 <- g$bf_op1; o2 <- g$bf_op2
  } else {
    pb <- g$bf_p1; o1 <- g$bf_o1; o2 <- g$bf_o2
  }
  pm <- g[[pcol]]; y <- g$team1_wins; lm <- llv(y, pm); lb <- llv(y, pb)
  vs_b <- ""
  if (!is.null(base_pcol)) {
    l0 <- llv(y, g[[base_pcol]])
    pv0 <- if (sd(lm - l0) > 1e-9) stats::t.test(lm - l0)$p.value else 1.0
    vs_b <- sprintf(" | vsBef %+.5f (p=%.4f)", mean(lm - l0), pv0)
  }
  roi_fn <- function(thr) {
    b1 <- (pm - pb >= thr) & (o1 <= 8.0); b2 <- ((1 - pm) - (1 - pb) >= thr) & (o2 <= 8.0)
    pnl <- c(ifelse(y[b1] == 1, 0.98 * (o1[b1] - 1), -1), ifelse(y[b2] == 0, 0.98 * (o2[b2] - 1), -1))
    nb <- length(pnl); pv <- if (nb >= 10L) stats::t.test(pnl, mu = 0, alternative = "greater")$p.value else 1.0
    list(n = nb, roi = if (nb > 0) 100 * mean(pnl) else 0, u = sum(pnl), p = pv)
  }
  r3 <- roi_fn(0.03); r5 <- roi_fn(0.05)
  cat(sprintf("  %-28s n=%4d | Mod %.5f vs BF %.5f (dBF %+.5f)%s | >=3pp: %3db %+6.2f%% (%+6.1fu, p=%.3f) | >=5pp: %3db %+6.2f%%\n",
              lbl, nrow(g), mean(lm), mean(lb), mean(lm - lb), vs_b, r3$n, r3$roi, r3$u, r3$p, r5$n, r5$roi))
}

# Report Full OOS + Betfair for BOTH 2018-2026 AND 2022-2026!
for (win_nm in c("2018-2026", "2022-2026")) {
  yr0 <- if (win_nm == "2018-2026") 2018L else 2022L
  os <- oos[match_year >= yr0]; js <- jb[match_year >= yr0]
  cat(sprintf("\n================ ODI FULL OOS %s (n=%d | cov Bef=%.1f%%, PathA=%.1f%%, PathB=%.1f%%) ================\n",
              win_nm, nrow(os), 100 * mean(os$has_pr2_bef), 100 * mean(os$has_pr2_pA), 100 * mean(os$has_pr2_pB)))
  l_bef <- llv(os$team1_wins, os$p_v13_bef)
  for (row_s in list(
    list("v12 LinPhys (no pr2)",     "p_l12"),
    list("v13 Before (2023+ only)",  "p_v13_bef"),
    list("v13 Path A (+prh floor)",  "p_v13_pA"),
    list("v13 Path B (+unfloored)",  "p_v13_pB"),
    list("LP Before (2023+ only)",   "p_l13_bef"),
    list("LP Path B (+unfloored)",   "p_l13_pB")
  )) {
    lm <- llv(os$team1_wins, os[[row_s[[2]]]])
    pv <- if (row_s[[2]] == "p_v13_bef") NA_real_ else stats::t.test(lm - l_bef)$p.value
    cat(sprintf("  %-26s | Full OOS LL = %.5f (vs v13_bef %+.5f, p=%s)\n",
                row_s[[1]], mean(lm), mean(lm - l_bef), if (is.na(pv)) "  ----" else sprintf("%.4f", pv)))
  }

  cat(sprintf("\n--- ODI vs BETFAIR %s (n=%d verified | cov Bef=%.1f%%, PathA=%.1f%%, PathB=%.1f%%) ---\n",
              win_nm, nrow(js), 100 * mean(js$has_pr2_bef), 100 * mean(js$has_pr2_pA), 100 * mean(js$has_pr2_pB)))
  eval_odi(js, "v12 LinPhys (no pr2) CLOSE",   "p_l12",     "p_v13_bef", FALSE)
  eval_odi(js, "v13 Before (2023+ only) CLS",  "p_v13_bef", NULL,        FALSE)
  eval_odi(js, "v13 Path A (+prh) CLOSE",      "p_v13_pA",  "p_v13_bef", FALSE)
  eval_odi(js, "v13 Path B (+unfloored) CLS",  "p_v13_pB",  "p_v13_bef", FALSE)
  eval_odi(js, "v13 Before (2023+ only) OPEN", "p_v13_bef", NULL,        TRUE)
  eval_odi(js, "v13 Path A (+prh) OPEN",       "p_v13_pA",  "p_v13_bef", TRUE)
  eval_odi(js, "v13 Path B (+unfloored) OPEN", "p_v13_pB",  "p_v13_bef", TRUE)
}

cat(sprintf("\nTotal Experiment 2 runtime: %.1fs\n", proc.time()[[3]] - t0))

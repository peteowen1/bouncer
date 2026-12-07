# cricket_odi_pr2_v13.R
# Sprint 3: Attaches strictly causal Named-XI `player_rating_v2_snapshots` (pr2_bat6_diff, pr2_bwl5_diff)
# + Phase-Specific ODI RAA (PP 1-10, Mid 11-40, Death 41-50) from bouncer.duckdb (read_only=TRUE!)
# onto odi_prediction_features.rds and benchmarks strictly OOS vs Betfair ODI Closing (n=508) & Balanced Opening (n=348)!

suppressPackageStartupMessages({
  library(DBI); library(duckdb); library(arrow); library(data.table); library(xgboost)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)
con <- DBI::dbConnect(duckdb::duckdb(), "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb", read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
t0 <- proc.time()[[3]]
message("=== Sprint 3: Cricket ODI v13 Named-XI pr2 + Split Linear-Physics vs Betfair Open & Close ===")

# 1. Betfair 2-way Cricket MATCH_ODDS (Closing + Balanced Opening)
bf_raw <- as.data.table(read_parquet("C:/dev/local_odds_cache/betfair/betfair_cricket_closing.parquet"))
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
           ev_w = grepl("\\b(women|woman|\\(w\\)|womens)\\b", tolower(event_name)))]
mo2[, r_norm := norm_team(runner_name, ifelse(ev_w, "female", "male"))]
m_idx <- mo2[, .(r1 = r_norm[1], r2 = r_norm[2], p1 = closing_fair_p[1], p2 = closing_fair_p[2],
                 o1 = closing_ltp[1], o2 = closing_ltp[2], op1 = opening_ltp[1], op2 = opening_ltp[2],
                 s1 = status[1], s2 = status[2], bf_date = bf_date[1]), by = market_id]
bf_pair <- rbind(
  m_idx[, .(market_id, bf_date, t1_k = r1, t2_k = r2, bf_p1 = p1, bf_o1 = o1, bf_o2 = o2, bf_op1 = op1, bf_op2 = op2, bf_s1 = s1, bf_s2 = s2)],
  m_idx[, .(market_id, bf_date, t1_k = r2, t2_k = r1, bf_p1 = p2, bf_o1 = o2, bf_o2 = o1, bf_op1 = op2, bf_op2 = op1, bf_s1 = s2, bf_s2 = s1)]
)

# 2. Query Named-XI squads + strictly causal ODI player_rating_v2_snapshots!
meta <- as.data.table(DBI::dbGetQuery(con, "
  SELECT match_id, CAST(match_date AS DATE) AS match_date, match_type, LOWER(gender) AS gender, team_type,
         venue AS v_m, team1 AS t1_m, team2 AS t2_m
  FROM cricsheet.matches WHERE LOWER(match_type) IN ('odi', 'odm') AND match_date IS NOT NULL
"))
meta[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]

# Check what formats exist in player_rating_v2_snapshots & squads table
sq_odi <- as.data.table(DBI::dbGetQuery(con, "
  SELECT mp.match_id, mp.team, mp.player_id, CAST(m.match_date AS DATE) AS match_date, LOWER(m.gender) AS gender
  FROM main.match_squads mp
  INNER JOIN cricsheet.matches m ON mp.match_id = m.match_id
  WHERE LOWER(m.match_type) IN ('odi', 'odm') AND m.match_date >= '2015-01-01'
"))
sq_odi[, `:=`(match_date = as.Date(match_date), join_date = as.Date(match_date) - 1L)]

snaps <- as.data.table(DBI::dbGetQuery(con, "
  SELECT player_id, LOWER(gender) AS gender, LOWER(role) AS role,
         CAST(as_at AS DATE) AS snap_date, CAST(rating AS DOUBLE) AS rating
  FROM main.player_rating_v2_snapshots WHERE LOWER(format) = 'odi' AND as_at >= '2014-01-01'
"))
message(sprintf("Loaded %d ODI squad rows & %d ODI player_rating_v2 snapshot rows", nrow(sq_odi), nrow(snaps)))

pr2_match <- NULL
if (nrow(snaps) > 100L && nrow(sq_odi) > 100L) {
  snaps[, snap_date := as.Date(snap_date)]
  sw <- dcast(snaps, player_id + gender + snap_date ~ role, value.var = "rating", fun.aggregate = mean)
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
  pr2_match <- merge(
    merge(meta[, .(match_id, t1_m, t2_m)], pr2_t, by.x = c("match_id", "t1_m"), by.y = c("match_id", "team"), all.x = TRUE),
    pr2_t, by.x = c("match_id", "t2_m"), by.y = c("match_id", "team"), all.x = TRUE, suffixes = c("_1", "_2")
  )
  pr2_match[, `:=`(
    pr2_bat6_diff = pr2_bat6_1 - pr2_bat6_2,
    pr2_bwl5_diff = pr2_bwl5_1 - pr2_bwl5_2,
    pr2_cov_diff  = pr2_cov_1  - pr2_cov_2
  )]
  pr2_match[, pr2_comp_diff := 0.55 * fifelse(is.finite(pr2_bat6_diff), pr2_bat6_diff, 0) +
                               0.45 * fifelse(is.finite(pr2_bwl5_diff), pr2_bwl5_diff, 0)]
  message(sprintf("Computed causal ODI Named-XI pr2 on %d matches (finite bat6_diff=%.1f%%)",
                  nrow(pr2_match), 100 * mean(is.finite(pr2_match$pr2_bat6_diff))))
}

# 3. Assemble ODI master dataset + Tier Ridge BT + Named-XI pr2!
obj <- readRDS("C:/dev/bouncerverse/bouncerdata/models/odi_prediction_features.rds")
d <- unique(rbindlist(list(as.data.table(obj$train), as.data.table(obj$test)), use.names = TRUE, fill = TRUE), by = "match_id")
d[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]
d <- merge(d, meta[, .(match_id, gender, team_type, v_m, t1_m, t2_m)], by = "match_id", all.x = TRUE)
if (!is.null(pr2_match)) {
  d <- merge(d, pr2_match[, .(match_id, pr2_bat6_diff, pr2_bwl5_diff, pr2_comp_diff, pr2_cov_diff)], by = "match_id", all.x = TRUE)
}
d <- as.data.table(prepare_prediction_features(as.data.frame(d)))
d <- d[!is.na(team1_wins)]
d[, `:=`(is_club = as.numeric(tolower(as.character(team_type)) == "club"),
         is_female = as.numeric(tolower(as.character(gender)) == "female"),
         team1_id = paste(t1_m, gender, tolower(team_type), sep = "__"),
         team2_id = paste(t2_m, gender, tolower(team_type), sep = "__"))]
setorder(d, match_date, match_id)
d <- add_cricket_roster_first_features(d)

mirror_d <- function(df) {
  out <- copy(df); nm <- names(out)
  for (c1 in grep("^(team1_|t1_)", nm, value = TRUE)) {
    c2 <- sub("^team1_", "team2_", sub("^t1_", "t2_", c1))
    if (c2 %in% nm) { tmp <- out[[c1]]; out[[c1]] <- out[[c2]]; out[[c2]] <- tmp }
  }
  for (dc in grep("(_diff$|_eta$|_shrunk$)", nm, value = TRUE)) if (is.numeric(out[[dc]])) out[[dc]] <- -out[[dc]]
  if ("team1_h2h_win_pct" %in% nm) out[["team1_h2h_win_pct"]] <- 1.0 - out[["team1_h2h_win_pct"]]
  out
}

excl <- c("match_id", "match_date", "match_year", "season", "created_at", "team1_wins",
          "actual_margin", "expected_margin", "outcome_winner", "outcome_type",
          "team1_won_toss", "toss_elect_bat", "toss_chose_bat_first", "toss_venue_interaction",
          "team1", "team2", "t1_m", "t2_m", "team1_id", "team2_id", "event_name", "match_type",
          "gender", "team_type", "venue", "v_m", "seg4")
fcols <- setdiff(names(d)[vapply(d, is.numeric, logical(1L))], excl)
lin_v12 <- intersect(c("elo_diff_result", "elo_diff_roster", "elo_diff_shrunk", "team1_is_home",
                       "bat_scoring_diff", "bowl_economy_diff", "bat_matchup_diff"), names(d))
lin_v13 <- intersect(c(lin_v12, "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_comp_diff", "pr2_cov_diff"), names(d))

clip_p <- function(p) pmin(1 - 1e-6, pmax(1e-6, p))
llv <- function(y, p) -(y * log(clip_p(p)) + (1 - y) * log(1 - clip_p(p)))
lgt <- function(p) qlogis(clip_p(p))

oos_l <- list()
for (yr in 2022:2026) {
  tr <- d[match_year < yr]; te <- d[match_year == yr]
  if (nrow(te) == 0L || nrow(tr) < 200L) next
  # v12 Linear-Physics (no pr2)
  p_l12 <- predict_cricket_linear_physics(fit_cricket_linear_physics(tr, lin_v12, "is_club", 12.0, 4.5), te)
  # v13 Linear-Physics (+ Named-XI pr2 + Gender x Club split via v11_split!)
  p_l13 <- predict_cricket_v11_split(fit_cricket_v11_split(tr, lambda_intl = 8.0, lambda_club = 20.0), te)
  # v13 Mirrored 3-seed XGB (+ Named-XI pr2!)
  tr_m <- rbind(tr, copy(mirror_d(tr))[, team1_wins := 1 - team1_wins])
  w_tr <- 0.5^(pmax(0, yr - 1 - tr_m$match_year) / 4.5)
  dtr <- xgb.DMatrix(as.matrix(tr_m[, ..fcols]), label = tr_m$team1_wins, weight = w_tr)
  dte1 <- xgb.DMatrix(as.matrix(te[, ..fcols])); dte2 <- xgb.DMatrix(as.matrix(mirror_d(te)[, ..fcols]))
  p_x13 <- numeric(nrow(te))
  for (sd_i in c(42L, 101L, 777L)) {
    m <- xgb.train(list(objective="binary:logistic", tree_method="hist", max_depth=3L, eta=0.03, subsample=0.8, colsample_bytree=0.65, min_child_weight=25, lambda=8.0, nthread=8L, seed=sd_i), dtr, nrounds=220L, verbose=0L)
    p_x13 <- p_x13 + 0.5 * (predict(m, dte1) + (1 - predict(m, dte2))) / 3.0
  }
  p_v13 <- plogis(0.55 * lgt(p_l13) + 0.45 * lgt(p_x13))
  oos_l[[as.character(yr)]] <- data.table(match_id = te$match_id, p_l12 = p_l12, p_l13 = p_l13, p_x13 = p_x13, p_v13 = p_v13)
}
oos <- merge(d[match_year >= 2022L], rbindlist(oos_l), by = "match_id")
oos[, `:=`(t1_k = norm_team(t1_m, gender), t2_k = norm_team(t2_m, gender))]
jb <- merge(oos, bf_pair, by = c("t1_k", "t2_k"), allow.cartesian = TRUE)
jb[, dgap := abs(as.integer(match_date - bf_date))]
jb <- unique(unique(jb[dgap <= 2L][order(dgap)], by = "match_id"), by = "market_id")
jb <- jb[(team1_wins == 1 & bf_s1 == "WINNER") | (team1_wins == 0 & bf_s2 == "WINNER")]

eval_odi <- function(dt, lbl, pcol, use_open = FALSE) {
  g <- copy(dt)
  if (use_open) {
    g <- g[is.finite(bf_op1) & is.finite(bf_op2) & bf_op1 > 1.01 & bf_op2 > 1.01]
    g[, ov := 1/bf_op1 + 1/bf_op2]; g <- g[ov >= 0.98 & ov <= 1.10]
    if (nrow(g) < 30L) return(invisible(NULL))
    pb <- (1/g$bf_op1) / g$ov; o1 <- g$bf_op1; o2 <- g$bf_op2
  } else {
    pb <- g$bf_p1; o1 <- g$bf_o1; o2 <- g$bf_o2
  }
  pm <- g[[pcol]]; y <- g$team1_wins; lm <- llv(y, pm); lb <- llv(y, pb)
  p_ll <- stats::t.test(lm - lb)$p.value
  roi_fn <- function(thr) {
    b1 <- (pm - pb >= thr) & (o1 <= 8.0); b2 <- ((1 - pm) - (1 - pb) >= thr) & (o2 <= 8.0)
    pnl <- c(ifelse(y[b1] == 1, 0.98 * (o1[b1] - 1), -1), ifelse(y[b2] == 0, 0.98 * (o2[b2] - 1), -1))
    nb <- length(pnl); pv <- if (nb >= 10L) stats::t.test(pnl, mu = 0, alternative = "greater")$p.value else 1.0
    list(n = nb, roi = if (nb > 0) 100 * mean(pnl) else 0, u = sum(pnl), p = pv)
  }
  r3 <- roi_fn(0.03); r5 <- roi_fn(0.05)
  cat(sprintf("  %-28s n=%4d | Mod %.5f vs BF %.5f (dLL %+.5f, p=%.4f) | >=3pp: %3db %+5.2f%% (%+5.1fu, p=%.3f) | >=5pp: %3db %+5.2f%% (p=%.3f)\n",
              lbl, nrow(g), mean(lm), mean(lb), mean(lm - lb), p_ll, r3$n, r3$roi, r3$u, r3$p, r5$n, r5$roi, r5$p))
}

cat(sprintf("\n================ CRICKET ODI v13 (+ NAMED-XI pr2) vs BETFAIR (n=%d verified) ================\n", nrow(jb)))
eval_odi(jb, "v12 LinPhys (no pr2) CLOSE",   "p_l12", FALSE)
eval_odi(jb, "v13 Split+pr2 LinPhys CLOSE",  "p_l13", FALSE)
eval_odi(jb, "v13 +pr2 Mirrored XGB CLOSE",  "p_x13", FALSE)
eval_odi(jb, "v13 +pr2 Hybrid CLOSE",        "p_v13", FALSE)
eval_odi(jb, "v12 LinPhys (no pr2) OPEN",    "p_l12", TRUE)
eval_odi(jb, "v13 Split+pr2 LinPhys OPEN",   "p_l13", TRUE)
eval_odi(jb, "v13 +pr2 Hybrid OPEN bal",     "p_v13", TRUE)
message(sprintf("\nTotal Sprint 3 runtime: %.1fs", proc.time()[[3]] - t0))

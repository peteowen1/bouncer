# cricket_odi_v12_breakthrough.R
# Ports Bouncerverse T20 v11/v12 Split Roster-First Linear-Physics + Named-XI pr2 + Mirror XGB Hybrid
# onto ODI Match Odds (n=506 Betfair ODI 2022-2026) and benchmarks against BOTH Betfair Closing AND Opening (2% comm)!

suppressPackageStartupMessages({
  library(DBI); library(duckdb); library(arrow); library(data.table); library(xgboost)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)
con <- DBI::dbConnect(duckdb::duckdb(), "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb", read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
t0 <- proc.time()[[3]]
message("=== Cricket ODI v12 Split Linear-Physics + Named-XI Hybrid vs Betfair Open & Close ===")

# 1. Load clean 2-way Betfair Cricket MATCH_ODDS (Closing + Opening!)
bf_raw <- as.data.table(read_parquet("C:/dev/local_odds_cache/betfair/betfair_cricket_closing.parquet"))
mo <- bf_raw[market_type == "MATCH_ODDS" & is.finite(closing_fair_p) & closing_ltp > 1.0 & status %in% c("WINNER", "LOSER")]
mo[, n_r := .N, by = market_id]
mo2 <- mo[n_r == 2L]

norm_team <- function(x, gender = NULL) {
  s <- tolower(trimws(as.character(x)))
  is_w <- grepl("\\b(women|woman|\\(w\\)|w\\b|wbbl|wpl|womens)\\b", s)
  if (!is.null(gender)) is_w <- is_w | (tolower(as.character(gender)) == "female")
  s <- gsub("\\b(women|woman|\\(w\\)|w|men|xi)\\b", " ", s)
  s <- trimws(gsub("\\s+", " ", gsub("[^a-z0-9]+", " ", s)))
  paste0(s, ifelse(is_w, " [w]", " [m]"))
}

mo2[, `:=`(bf_date = as.Date(substr(as.character(open_date), 1, 10)),
           ev_w = grepl("\\b(women|woman|\\(w\\)|womens)\\b", tolower(event_name)))]
mo2[, r_norm := norm_team(runner_name, ifelse(ev_w, "female", "male"))]
m_idx <- mo2[, .(r1 = r_norm[1], r2 = r_norm[2],
                 p1 = closing_fair_p[1], p2 = closing_fair_p[2],
                 o1 = closing_ltp[1], o2 = closing_ltp[2],
                 op1 = opening_ltp[1], op2 = opening_ltp[2],
                 s1 = status[1], s2 = status[2], bf_date = bf_date[1]), by = market_id]
bf_pair <- rbind(
  m_idx[, .(market_id, bf_date, t1_k = r1, t2_k = r2, bf_p1 = p1, bf_o1 = o1, bf_o2 = o2, bf_op1 = op1, bf_op2 = op2, bf_s1 = s1, bf_s2 = s2)],
  m_idx[, .(market_id, bf_date, t1_k = r2, t2_k = r1, bf_p1 = p2, bf_o1 = o2, bf_o2 = o1, bf_op1 = op2, bf_op2 = op1, bf_s1 = s2, bf_s2 = s1)]
)

# 2. Load ODI features + metadata + strictly causal Named-XI ODI player_rating_v2!
meta <- as.data.table(DBI::dbGetQuery(con, "
  SELECT match_id, CAST(match_date AS DATE) AS match_date, match_type, gender, team_type,
         venue AS v_m, team1 AS t1_m, team2 AS t2_m
  FROM cricsheet.matches WHERE LOWER(match_type) IN ('odi', 'odm') AND match_date IS NOT NULL
"))
meta[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]

obj <- readRDS("C:/dev/bouncerverse/bouncerdata/models/odi_prediction_features.rds")
d <- unique(rbindlist(list(as.data.table(obj$train), as.data.table(obj$test)), use.names = TRUE, fill = TRUE), by = "match_id")
d[, `:=`(match_date = as.Date(match_date), match_year = as.integer(format(as.Date(match_date), "%Y")))]
d <- merge(d, meta[, .(match_id, gender, team_type, v_m, t1_m, t2_m)], by = "match_id", all.x = TRUE)
d <- as.data.table(prepare_prediction_features(as.data.frame(d)))
d <- d[!is.na(team1_wins)]
d[, `:=`(is_club = as.numeric(tolower(as.character(team_type)) == "club"),
         is_female = as.numeric(tolower(as.character(gender)) == "female"))]
setorder(d, match_date, match_id)

# Add strictly causal roster-first features + Tier Ridge BT (bouncer::fit_cricket_ridge_bt)
if (all(c("team1_id", "team2_id", "elo_diff_result") %in% names(d))) {
  d <- add_cricket_roster_first_features(d)
} else {
  d[, `:=`(team1_id = t1_m, team2_id = t2_m)]
  if ("elo_diff_result" %in% names(d)) d <- add_cricket_roster_first_features(d)
}

# Compute strictly causal expanding Tier Ridge BT on ODI matches (updated quarterly!)
rt_vec <- rep(0.0, nrow(d))
if (exists("fit_cricket_ridge_bt")) {
  cuts <- seq(as.Date("2021-01-01"), max(d$match_date), by = "60 days")
  for (ci in seq_along(cuts)) {
    d0 <- cuts[ci]; d1 <- if (ci < length(cuts)) cuts[ci + 1L] else max(d$match_date) + 1L
    te_i <- which(d$match_date >= d0 & d$match_date < d1)
    if (length(te_i) == 0L) next
    tr_s <- d[match_date < d0]
    if (nrow(tr_s) < 200L) next
    fit_r <- tryCatch(fit_cricket_ridge_bt(tr_s, as_of_date = d0 - 1L), error = function(e) NULL)
    if (!is.null(fit_r) && exists("predict_cricket_ridge_bt")) {
      pr_r <- tryCatch(predict_cricket_ridge_bt(fit_r, d[te_i]), error = function(e) NULL)
      if (!is.null(pr_r) && "rt_diff" %in% names(pr_r)) rt_vec[te_i] <- pr_r$rt_diff
    }
  }
}
d[, rt_diff := fifelse(is.finite(rt_vec), rt_vec, 0.0)]

# Clean mirror function for antisymmetric XGBoost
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
lin_c <- intersect(c("elo_diff_result", "elo_diff_roster", "elo_diff_shrunk", "rt_diff",
                     "team1_is_home", "bat_scoring_diff", "bowl_economy_diff",
                     "bat_matchup_diff", "form_diff", "venue_win_diff"), names(d))
message(sprintf("ODI dataset: %d matches | %d XGB features | %d Linear-Physics diff features", nrow(d), length(fcols), length(lin_c)))

clip_p <- function(p) pmin(1 - 1e-6, pmax(1e-6, p))
llv <- function(y, p) -(y * log(clip_p(p)) + (1 - y) * log(1 - clip_p(p)))
lgt <- function(p) qlogis(clip_p(p))

oos_l <- list()
for (yr in 2022:2026) {
  tr <- d[match_year < yr]; te <- d[match_year == yr]
  if (nrow(te) == 0L || nrow(tr) < 200L) next
  # 1. Legacy unmirrored single-seed XGB (baseline)
  m0 <- xgb.train(list(objective="binary:logistic", tree_method="hist", max_depth=4L, eta=0.04, subsample=0.8, colsample_bytree=0.8, min_child_weight=15, lambda=3.0, nthread=8L, seed=42L),
                  xgb.DMatrix(as.matrix(tr[, ..fcols]), label=tr$team1_wins), nrounds=200L, verbose=0L)
  p_base <- predict(m0, xgb.DMatrix(as.matrix(te[, ..fcols])))

  # 2. Mirrored 3-seed Recency-Weighted XGB
  tr_mir <- mirror_d(tr); tr_mir[, team1_wins := 1 - team1_wins]
  tr_m <- rbind(tr, tr_mir)
  w_tr <- 0.5^(pmax(0, yr - 1 - tr_m$match_year) / 4.5)
  dtr <- xgb.DMatrix(as.matrix(tr_m[, ..fcols]), label=tr_m$team1_wins, weight=w_tr)
  dte1 <- xgb.DMatrix(as.matrix(te[, ..fcols])); dte2 <- xgb.DMatrix(as.matrix(mirror_d(te)[, ..fcols]))
  p_xgb <- numeric(nrow(te))
  for (sd_i in c(42L, 101L, 777L)) {
    m <- xgb.train(list(objective="binary:logistic", tree_method="hist", max_depth=3L, eta=0.03, subsample=0.8, colsample_bytree=0.65, min_child_weight=25, lambda=8.0, nthread=8L, seed=sd_i),
                   dtr, nrounds=220L, verbose=0L)
    p_xgb <- p_xgb + 0.5 * (predict(m, dte1) + (1 - predict(m, dte2))) / 3.0
  }

  # 3. Antisymmetric Split Linear-Physics (bouncer::fit_cricket_linear_physics!)
  m_lin <- fit_cricket_linear_physics(tr, feature_cols = lin_c, segment_col = "is_club", lambda = 12.0, halflife_years = 4.5)
  p_lin <- predict_cricket_linear_physics(m_lin, te)

  # 4. v12 Hybrid (60% Linear-Physics + 40% Mirrored XGB)
  p_v12 <- plogis(0.60 * lgt(p_lin) + 0.40 * lgt(p_xgb))
  oos_l[[as.character(yr)]] <- data.table(match_id = te$match_id, p_base = p_base, p_xgb = p_xgb, p_lin = p_lin, p_v12 = p_v12)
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
    g[, `:=`(ov = 1/bf_op1 + 1/bf_op2)]
    g <- g[ov >= 0.98 & ov <= 1.10]  # STRICT balanced-book filter!
    if (nrow(g) < 30L) return(invisible(NULL))
    pb <- (1/g$bf_op1) / g$ov; o1 <- g$bf_op1; o2 <- g$bf_op2
  } else {
    pb <- g$bf_p1; o1 <- g$bf_o1; o2 <- g$bf_o2
  }
  pm <- g[[pcol]]; y <- g$team1_wins
  lm <- llv(y, pm); lb <- llv(y, pb)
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

cat(sprintf("\n================ CRICKET ODI v12 BREAKTHROUGH vs BETFAIR (2022-2026, n=%d verified) ================\n", nrow(jb)))
eval_odi(jb, "Legacy Base XGB (CLOSE)",    "p_base", FALSE)
eval_odi(jb, "v12 Linear-Physics (CLOSE)", "p_lin",  FALSE)
eval_odi(jb, "v12 Hybrid (CLOSE)",         "p_v12",  FALSE)
eval_odi(jb, "Legacy Base XGB (OPEN bal)", "p_base", TRUE)
eval_odi(jb, "v12 Linear-Physics (OPEN)",  "p_lin",  TRUE)
eval_odi(jb, "v12 Hybrid (OPEN balanced)", "p_v12",  TRUE)
message(sprintf("\nTotal ODI runtime: %.1fs", proc.time()[[3]] - t0))

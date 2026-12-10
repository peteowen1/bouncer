# ==============================================================================
# WARNING: MARKET-INPUT EXPERIMENTAL SCRIPT (market_free: FALSE)
# ==============================================================================
# THIS SCRIPT USES `logit(open)` (`l_op`) AS A MODEL INPUT!
#   - `market_free: FALSE` - VIOLATES Principle 0 of `C:/dev/MODELING-PLAYBOOK.md`
#     ("bookmaker/exchange prices are strictly a benchmark, never a model input").
#   - Strictly experimental research ONLY. Score and interpret strictly against
#     Betfair CLOSING (`ll_v - ll_c`), NEVER claim a market-free result.
#   - Completely separate from Bouncer's market-free champion `v11` (documented in
#     `model-card.json` where `market_free: true`). Never include hybrid outputs
#     in market-free model registries or production champion predictions.
#   - NOTE ON NAMED-XI ARMS (e.g., v13): Any XI-dependent arm MUST be scored
#     strictly against post-toss / closing prices, NEVER pre-XI opening prices.
# ==============================================================================
# eval_cricket_open_steam_hybrid_oos.R
# Experimental Research Benchmark: Combining Bouncer's Pre-Match Cricket Skill
# WITH Betfair Opening Price (`logit(open)`).
#
# Strict temporal split (train first 60% of 2022-2026 dates, test last 40%):
#   1. Raw Betfair Balanced Open (`0.98 <= ov <= 1.06`, `odds <= 8.0`)
#   2. Standalone Bouncer Kalman OOS (market-free)
#   3. Market-Anchored Open-Steam Residual ONLY (`logit(p_open) + g(p_open)`) [market_free: FALSE]
#   4. Combined Hybrid: `logit(p_open) + b_mod*(logit(p_bouncer) - logit(p_open)) + g(p_open)` [market_free: FALSE]
# Measures OOS LogLoss vs Close (primary) and Open, CLV, and Opening Back ROI (2% comm).
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)

bf <- as.data.table(read_parquet("C:/dev/local_odds_cache/betfair/betfair_cricket_closing.parquet"))
mo <- bf[market_type == "MATCH_ODDS" & status %in% c("WINNER", "LOSER") &
         is.finite(opening_ltp) & opening_ltp > 1.02 & opening_ltp <= 15.0 &
         is.finite(closing_ltp) & closing_ltp > 1.02 & closing_ltp <= 15.0]
mo[, n_r := .N, by = market_id]
mo2 <- mo[n_r == 2L]

norm_tm <- function(x, gender = NULL) {
  s <- tolower(trimws(as.character(x)))
  is_w <- grepl("\\b(women|woman|\\(w\\)|w\\b)", s)
  if (!is.null(gender)) is_w <- is_w | (tolower(as.character(gender)) == "female")
  s <- gsub("\\b(women|woman|\\(w\\)|men|xi)\\b", "", s)
  s <- gsub("[^a-z0-9]+", " ", s)
  paste0(trimws(gsub("\\s+", " ", s)), ifelse(is_w, " [w]", " [m]"))
}

mo2[, `:=`(
  bf_date = as.Date(substr(as.character(market_time), 1, 10)),
  ev_w = grepl("\\b(women|woman|\\(w\\)|wbbl|wpl|womens)\\b", tolower(event_name))
)]
mo2[, r_norm := norm_tm(runner_name, ifelse(ev_w, "female", "male"))]
mo2[, `:=`(op_ov = sum(1 / opening_ltp), cl_ov = sum(1 / closing_ltp)), by = market_id]
# Strict tight-book filter on BOTH Open & Close!
mo2 <- mo2[op_ov >= 0.98 & op_ov <= 1.06 & cl_ov >= 0.98 & cl_ov <= 1.06]

m_idx <- mo2[, .(
  t1 = r_norm[1], t2 = r_norm[2],
  op_o1 = opening_ltp[1], op_o2 = opening_ltp[2],
  cl_o1 = closing_ltp[1], cl_o2 = closing_ltp[2],
  op_p1 = (1 / opening_ltp[1]) / op_ov[1],
  cl_p1 = (1 / closing_ltp[1]) / cl_ov[1],
  y1    = as.integer(status[1] == "WINNER"),
  bf_date = bf_date[1], ev_name = event_name[1]
), by = market_id]
m_idx <- m_idx[bf_date >= as.Date("2021-01-01")]

# Compute strictly-causal chronological Bouncer Elo/Kalman skill from DuckDB T20 + ODI matches
con <- dbConnect(duckdb::duckdb(), "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb", read_only = TRUE)
on.exit(dbDisconnect(con, shutdown = TRUE), add = TRUE)

db_m <- as.data.table(dbGetQuery(con, "
  SELECT match_id, CAST(match_date AS DATE) AS m_date, LOWER(match_type) AS fmt,
         gender, team1, team2, outcome_winner
  FROM cricsheet.matches
  WHERE LOWER(match_type) IN ('t20', 'it20', 'odi', 'odm')
    AND outcome_winner IS NOT NULL AND match_date IS NOT NULL
    AND CAST(match_date AS DATE) >= DATE '2016-01-01'
  ORDER BY m_date, match_id
"))
db_m[, `:=`(
  t1k = norm_tm(team1, gender),
  t2k = norm_tm(team2, gender),
  w_k = norm_tm(outcome_winner, gender),
  is_odi = fmt %in% c("odi", "odm")
)]
db_m[, y_t1 := as.integer(t1k == w_k)]

# Online Layoff-Adaptive Kalman EKF team skill per (format, team) — zero leakage, 0.5s!
run_cricket_kalman <- function(dt, q_day = 0.0004, q_m = 0.012, p0 = 0.50) {
  mu <- new.env(hash = TRUE, parent = emptyenv())
  pv <- new.env(hash = TRUE, parent = emptyenv())
  dv <- new.env(hash = TRUE, parent = emptyenv())
  n <- nrow(dt)
  p_arr <- numeric(n)
  for (i in seq_len(n)) {
    k1 <- paste0(if (dt$is_odi[i]) "O|" else "T|", dt$t1k[i])
    k2 <- paste0(if (dt$is_odi[i]) "O|" else "T|", dt$t2k[i])
    d  <- as.numeric(dt$m_date[i])
    m1 <- if (exists(k1, mu, inherits = FALSE)) get(k1, mu, inherits = FALSE) else 0.0
    m2 <- if (exists(k2, mu, inherits = FALSE)) get(k2, mu, inherits = FALSE) else 0.0
    P1 <- if (exists(k1, pv, inherits = FALSE)) min(1.0, get(k1, pv, inherits = FALSE) + q_day * max(0, d - get(k1, dv, inherits = FALSE))) + q_m else p0
    P2 <- if (exists(k2, pv, inherits = FALSE)) min(1.0, get(k2, pv, inherits = FALSE) + q_day * max(0, d - get(k2, dv, inherits = FALSE))) + q_m else p0
    vt <- P1 + P2
    pk <- stats::plogis((m1 - m2) / sqrt(1.0 + (pi / 8.0) * vt))
    p_arr[i] <- pk
    info <- max(0.05, pk * (1 - pk)); den <- 1 + vt * info; err <- dt$y_t1[i] - pk
    assign(k1, m1 + (P1 / den) * err, mu); assign(k2, m2 - (P2 / den) * err, mu)
    assign(k1, max(0.02, P1 * (1 - P1 * info / den)), pv); assign(k2, max(0.02, P2 * (1 - P2 * info / den)), pv)
    assign(k1, d, dv); assign(k2, d, dv)
  }
  dt[, p_bouncer := p_arr]
  dt
}
db_m <- run_cricket_kalman(db_m)

# Join DuckDB OOS predictions onto Betfair tight-book Opening/Closing markets (+/- 2 days)
bf_both <- rbind(
  m_idx[, .(market_id, bf_date, t1k = t1, t2k = t2, op_o1, op_o2, cl_o1, cl_o2, op_p1, cl_p1, y_bf = y1)],
  m_idx[, .(market_id, bf_date, t1k = t2, t2k = t1, op_o1 = op_o2, op_o2 = op_o1, cl_o1 = cl_o2, cl_o2 = cl_o1,
            op_p1 = 1 - op_p1, cl_p1 = 1 - cl_p1, y_bf = 1L - y1)]
)
cands <- rbindlist(lapply(-2:2, function(sh) {
  merge(db_m, copy(bf_both)[, m_date := bf_date + sh], by = c("m_date", "t1k", "t2k"), allow.cartesian = TRUE)
}))
cands <- cands[y_t1 == y_bf]
j <- unique(unique(cands[order(abs(as.numeric(m_date - bf_date)))], by = "market_id"), by = "match_id")
setorder(j, bf_date)

# Randomize orientation 50/50 for unbiased evaluation
set.seed(42)
flip <- runif(nrow(j)) < 0.5
j[, `:=`(
  y   = fifelse(flip, 1L - y_t1, y_t1),
  pm  = fifelse(flip, 1 - p_bouncer, p_bouncer),
  pop = fifelse(flip, 1 - op_p1, op_p1),
  pcl = fifelse(flip, 1 - cl_p1, cl_p1),
  oo1 = fifelse(flip, op_o2, op_o1),
  oo0 = fifelse(flip, op_o1, op_o2),
  oc1 = fifelse(flip, cl_o2, cl_o1),
  oc0 = fifelse(flip, cl_o1, cl_o2)
)]
j[, `:=`(
  l_op  = stats::qlogis(pmin(0.99, pmax(0.01, pop))),
  l_mod = stats::qlogis(pmin(0.99, pmax(0.01, pm))),
  l_cl  = stats::qlogis(pmin(0.99, pmax(0.01, pcl)))
)]
j[, mod_edge_l := l_mod - l_op]

cut <- as.integer(0.60 * nrow(j))
tr <- j[1:cut]; te <- j[(cut + 1L):nrow(j)]
ll <- function(y, p) { p <- pmin(1 - 1e-6, pmax(1e-6, p)); -mean(y * log(p) + (1 - y) * log(1 - p)) }

# Fit 3 strictly-causal logistic models anchored at l_op on train 60%:
#  (a) Open-bias calibration only: logit(y) ~ l_op  (slope < 1 captures fav over-betting at Open!)
#  (b) Model-anchored only:        logit(y) ~ offset(l_op) + mod_edge_l
#  (c) Combined Open-Bias + Model: logit(y) ~ l_op + mod_edge_l
f_bias <- stats::glm(y ~ l_op, data = tr, family = binomial())
f_mod  <- stats::glm(y ~ offset(l_op) + mod_edge_l, data = tr, family = binomial())
f_comb <- stats::glm(y ~ l_op + mod_edge_l, data = tr, family = binomial())

cat(sprintf("\n=== CRICKET TIGHT-BOOK OPENING + BOUNCER COMBINED OOS (Train n=%d | Test n=%d, %s to %s) ===\n",
            nrow(tr), nrow(te), min(te$bf_date), max(te$bf_date)))
cat("Combined GLM coefficients (train):\n")
print(round(summary(f_comb)$coefficients, 4))

te[, `:=`(
  p_bias = stats::predict(f_bias, newdata = te, type = "response"),
  p_manc = stats::predict(f_mod,  newdata = te, type = "response"),
  p_comb = stats::predict(f_comb, newdata = te, type = "response")
)]

eval_m <- function(lbl, pcol) {
  p <- te[[pcol]]
  ll_v <- ll(te$y, p)
  ll_o <- ll(te$y, te$pop)
  ll_c <- ll(te$y, te$pcl)
  b1 <- (p - te$pop >= 0.03) & te$oo1 > 1.02 & te$oo1 <= 8.0
  b0 <- ((1 - p) - (1 - te$pop) >= 0.03) & te$oo0 > 1.02 & te$oo0 <= 8.0
  pnl <- c(ifelse(te$y[b1] == 1L, (te$oo1[b1] - 1) * 0.98, -1),
           ifelse(te$y[b0] == 0L, (te$oo0[b0] - 1) * 0.98, -1))
  clv <- c((te$oo1[b1] / te$oc1[b1] - 1) * 100, (te$oo0[b0] / te$oc0[b0] - 1) * 100)
  pv <- if (length(pnl) >= 10L) stats::t.test(pnl, mu = 0, alternative = "greater")$p.value else NA_real_
  cat(sprintf("  %-30s | LL=%.5f (vs Close %.5f d=%+.5f | vs Open %.5f d=%+.5f) | >=3pp Open: %3db ROI=%+5.2f%% (p=%.3f) CLV=%+5.2f%%\n",
              lbl, ll_v, ll_c, ll_v - ll_c, ll_o, ll_v - ll_o, length(pnl),
              if (length(pnl) > 0) 100 * mean(pnl) else 0, pv,
              if (length(clv) > 0) mean(clv) else 0))
}
eval_m("1. Standalone Bouncer Kalman", "pm")
eval_m("2. Open-Bias Shrinkage Only", "p_bias")
eval_m("3. Bouncer Anchored at Open", "p_manc")
eval_m("4. COMBINED Open-Bias+Bouncer", "p_comb")

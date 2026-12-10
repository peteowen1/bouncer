# ==============================================================================
# eval_bazball_test_draw_oos.R
# Strictly Out-of-Sample Benchmark: Post-2019 Bazball/WTC 5-Day Test Draw Head
# vs 4-Day First-Class (County/Shield) Draw Base on Betfair Closing & Opening!
#
# Hypothesis: Bouncer's current Test/FC draw model trains across 2005-2025 Tests
# + 4-day FC matches, over-predicting Draws on modern 5-day WTC/Bazball Tests
# (post-2019, where actual Test draw rate dropped from ~28% -> ~13-15%!).
# A strictly-causal format-era logit offset (5-day Test post-2019 vs 4-day FC)
# + centered sportweather 5-day rain pressure should cut the Bazball Draw LL gap!
# ==============================================================================

suppressPackageStartupMessages({
  library(duckdb)
  library(DBI)
  library(arrow)
  library(data.table)
  library(sportweather)
})

devtools::load_all("C:/dev/bouncerverse/bouncer", quiet = TRUE)

bf <- as.data.table(read_parquet("C:/dev/local_odds_cache/betfair/betfair_cricket_closing.parquet"))
m3 <- bf[, .(n = .N, nw = sum(status == "WINNER", na.rm = TRUE)), by = market_id][n == 3L & nw == 1L, market_id]
bf3 <- bf[market_id %in% m3]

# Extract Draw runner for every 3-runner Cricket market
bf_draw <- bf3[grepl("^the draw$|^draw$", tolower(trimws(runner_name)))]
bf_draw[, `:=`(
  bf_date = as.Date(substr(as.character(market_time), 1L, 10L)),
  y_draw  = as.integer(status == "WINNER"),
  p_cl    = as.numeric(closing_fair_p),
  p_op    = 1 / as.numeric(opening_ltp)
)]
# Compute balanced opening draw prob across the 3 runners
op_sum <- bf3[, .(op_ov = sum(1 / as.numeric(opening_ltp), na.rm = TRUE)), by = market_id]
bf_draw <- merge(bf_draw, op_sum, by = "market_id", all.x = TRUE)
bf_draw[, p_op_fair := fifelse(is.finite(p_op) & op_ov >= 0.96 & op_ov <= 1.15, p_op / op_ov, NA_real_)]

# Distinguish 5-day International Tests vs 4-day Domestic FC (County/Shield/Intercontinental)
intl_pat <- "England|Australia|India|Pakistan|South Africa|New Zealand|Sri Lanka|West Indies|Bangladesh|Zimbabwe|Afghanistan|Ireland"
bf_draw[, is_test_5d := grepl(intl_pat, event_name) & !grepl("A\\b|Women|U19|XI", event_name)]
bf_draw[, yr := as.integer(format(bf_date, "%Y"))]
bf_draw <- bf_draw[is.finite(p_cl) & p_cl > 0.01 & p_cl < 0.99]

cat(sprintf("Matched %d settled 3-runner Cricket Betfair markets (%d to %d)\n", nrow(bf_draw), min(bf_draw$yr), max(bf_draw$yr)))
cat("Actual Draw rate by format & era:\n")
print(bf_draw[, .(n = .N, actual_draw = round(mean(y_draw), 3), bf_close_mean = round(mean(p_cl), 3)), by = .(is_test_5d, post2019 = yr >= 2020)][order(is_test_5d, post2019)])

# Join Bouncer DuckDB pre-match match records + venue_weather_daily 5-day rain (strictly causal!)
con <- dbConnect(duckdb::duckdb(), dbdir = "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb", read_only = TRUE)
on.exit(dbDisconnect(con, shutdown = TRUE), add = TRUE)

db_m <- as.data.table(dbGetQuery(con, "
  SELECT m.match_id, CAST(m.match_date AS DATE) AS m_date, m.match_type, m.team1, m.team2, m.venue,
         m.outcome_type, m.event_name AS db_event,
         SUM(COALESCE(v.rain_sum, v.precip_total, 0)) AS rain_5d,
         SUM(CASE WHEN COALESCE(v.rain_sum, v.precip_total, 0) >= 2 THEN 1 ELSE 0 END) AS rain_days
  FROM cricsheet.matches m
  LEFT JOIN main.venue_weather_daily v
    ON LOWER(TRIM(SPLIT_PART(m.venue, ',', 1))) = LOWER(TRIM(SPLIT_PART(v.venue, ',', 1)))
   AND v.date >= CAST(m.match_date AS DATE)
   AND v.date < CAST(m.match_date AS DATE) + INTERVAL '5 days'
  WHERE LOWER(m.match_type) IN ('test', 'mdm')
    AND CAST(m.match_date AS DATE) >= DATE '2015-01-01'
  GROUP BY 1,2,3,4,5,6,7,8
"))
cat(sprintf("Loaded %d Test/MDM matches from DuckDB (weather covered: %d)\n", nrow(db_m), sum(is.finite(db_m$rain_5d) & db_m$rain_5d > 0)))

norm_tm <- function(x) tolower(trimws(gsub("[^a-zA-Z0-9]+", " ", as.character(x))))
# Match bf_draw to db_m within +/- 2 days + team token match
ev_sp <- tstrsplit(gsub("\\s*\\([^)]*\\)", "", bf_draw$event_name), " v ", fixed = TRUE)
bf_draw[, `:=`(t1_bf = norm_tm(ev_sp[[1]]), t2_bf = norm_tm(ev_sp[[2]]))]
db_m[, `:=`(t1_db = norm_tm(team1), t2_db = norm_tm(team2), is_draw_db = as.integer(tolower(outcome_type) == "draw"))]

cands <- rbindlist(lapply(-2:2, function(sh) {
  merge(bf_draw, copy(db_m)[, bf_date := m_date + sh], by = "bf_date", allow.cartesian = TRUE)
}))
cands <- cands[
  (t1_bf == t1_db & t2_bf == t2_db) | (t1_bf == t2_db & t2_bf == t1_db) |
  (mapply(grepl, t1_bf, t1_db) & mapply(grepl, t2_bf, t2_db)) |
  (mapply(grepl, t1_bf, t2_db) & mapply(grepl, t2_bf, t1_db))
]
cands <- cands[y_draw == is_draw_db]
j <- unique(unique(cands[order(abs(as.numeric(bf_date - m_date)))], by = "market_id"), by = "match_id")
j[, is_5d := tolower(match_type) == "test"]
j[, has_wx := is.finite(rain_5d)]
setorder(j, bf_date)
cat(sprintf("Joined %d Test/FC Betfair markets with DuckDB & weather (5-day Tests=%d, 4-day FC=%d, wx=%d)\n",
            nrow(j), sum(j$is_5d), sum(!j$is_5d), sum(j$has_wx)))

ll_bin <- function(y, p) { p <- pmin(pmax(p, 1e-6), 1 - 1e-6); -mean(y * log(p) + (1 - y) * log(1 - p)) }

# Strictly causal walk-forward Draw Base + Weather comparison (test on 2020-2026!)
# Compare:
#   A. Legacy pooled base (all 2005+ Test + FC pooled draw rate ~0.30) + centered weather
#   B. Era-Split Format Head (strictly causal expanding last-4-years 5-day Test base vs 4-day FC base) + centered weather
test_set <- j[yr >= 2020 & has_wx]
if (nrow(test_set) >= 30L) {
  # Strictly causal priors from full db_m (all matches strictly before bf_date!)
  db_m[, is_5d := tolower(match_type) == "test"]
  p_legacy <- numeric(nrow(test_set))
  p_era_fn <- numeric(nrow(test_set))
  p_era_rec <- numeric(nrow(test_set))

  for (i in seq_len(nrow(test_set))) {
    dt_i <- test_set$bf_date[i]
    f5   <- test_set$is_5d[i]
    era_arg <- if (isTRUE(f5)) "test_5d" else "fc_4d"

    # Legacy pooled base: all Test/MDM strictly before dt_i
    h_all <- db_m[m_date < dt_i]
    base_leg <- if (nrow(h_all) >= 20L) mean(h_all$is_draw_db, na.rm = TRUE) else 0.30

    # Era-split recency base: same format (5-day Test vs 4-day FC) over strictly prior matches (half-life 2.5 yrs)
    h_fmt <- db_m[m_date < dt_i & is_5d == f5]
    if (nrow(h_fmt) >= 15L) {
      w <- 0.5^(as.numeric(dt_i - h_fmt$m_date) / (365.25 * 2.5))
      base_era <- sum(w * h_fmt$is_draw_db, na.rm = TRUE) / sum(w)
    } else {
      base_era <- base_leg
    }

    r5 <- test_set$rain_5d[i]; rd <- test_set$rain_days[i]
    # Arm A (Legacy pooled): pooled base with format_era = "pooled" (no era logit shift)
    a_leg <- adjust_test_draw_with_weather(
      0.5 * (1 - base_leg), base_leg, 0.5 * (1 - base_leg), r5, rd,
      format_era = "pooled"
    )
    # Arm B (format_era shift in adjust_test_draw_with_weather): pooled base + explicit format_era ("test_5d" / "fc_4d")
    a_era_fn <- adjust_test_draw_with_weather(
      0.5 * (1 - base_leg), base_leg, 0.5 * (1 - base_leg), r5, rd,
      format_era = era_arg
    )
    # Arm C (causal recency base, no double-applied shift): recency base with format_era = "pooled"
    a_era_rec <- adjust_test_draw_with_weather(
      0.5 * (1 - base_era), base_era, 0.5 * (1 - base_era), r5, rd,
      format_era = "pooled"
    )
    p_legacy[i]  <- a_leg$p_draw[1]
    p_era_fn[i]  <- a_era_fn$p_draw[1]
    p_era_rec[i] <- a_era_rec$p_draw[1]
  }
  test_set[, `:=`(p_legacy = p_legacy, p_era = p_era_fn, p_era_recency = p_era_rec)]

  report_cut <- function(sub, lbl) {
    n_sub <- nrow(sub)
    if (n_sub < 15L) return(invisible(NULL))
    ll_l <- ll_bin(sub$y_draw, sub$p_legacy)
    ll_e <- ll_bin(sub$y_draw, sub$p_era)
    ll_r <- ll_bin(sub$y_draw, sub$p_era_recency)
    ll_c <- ll_bin(sub$y_draw, sub$p_cl)
    op_ok <- is.finite(sub$p_op_fair)
    ll_o <- if (sum(op_ok) >= 15L) ll_bin(sub$y_draw[op_ok], sub$p_op_fair[op_ok]) else NA_real_

    # Paired differences:
    #   INTERNAL diff = model_era - model_legacy (NEVER call this "vs BF Close"!)
    #   PAIRED vs BF Close = model - BF_Close (positive means model is WORSE than Betfair Close)
    d_internal_fn  <- ll_e - ll_l
    d_internal_rec <- ll_r - ll_l
    d_vs_bf_leg    <- ll_l - ll_c
    d_vs_bf_fn     <- ll_e - ll_c
    d_vs_bf_rec    <- ll_r - ll_c

    # Simulated Draw ROI >=3pp vs BF Close (2% comm)
    roi_fn <- function(pm) {
      b <- (pm - sub$p_cl) >= 0.03 & sub$closing_ltp > 1.05 & sub$closing_ltp <= 15
      if (sum(b) == 0) return(c(0, NA_real_))
      pnl <- ifelse(sub$y_draw[b] == 1, (sub$closing_ltp[b] - 1) * 0.98, -1)
      c(sum(b), 100 * mean(pnl))
    }
    rl <- roi_fn(sub$p_legacy); re <- roi_fn(sub$p_era)
    cat(sprintf(
      "  %-24s n=%3d | Leg=%.4f | EraFn=%.4f (INTERNAL d=%+.4f; vs BF_Cl=%+.4f) | EraRec=%.4f (INTERNAL d=%+.4f; vs BF_Cl=%+.4f) | BF_Cl=%.4f (Leg-BF=%+.4f, BF_Op=%.4f) | ROI>=3pp: Leg %+5.1f%%(%2.0fb) -> EraFn %+5.1f%%(%2.0fb)\n",
      lbl, n_sub, ll_l, ll_e, d_internal_fn, d_vs_bf_fn, ll_r, d_internal_rec, d_vs_bf_rec,
      ll_c, d_vs_bf_leg, ll_o, rl[2], rl[1], re[2], re[1]
    ))
  }
  cat("\n=== STRICTLY OOS 2020-2026 TEST/FC DRAW BENCHMARK (INTERNAL Era-vs-Pooled & PAIRED Model-vs-BF_Close) ===\n")
  report_cut(test_set, "ALL Test + FC (2020-26)")
  report_cut(test_set[is_5d == TRUE],  "5-Day Bazball Tests ONLY")
  report_cut(test_set[is_5d == FALSE], "4-Day FC (County/Shield)")
}

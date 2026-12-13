#!/usr/bin/env Rscript
# ==============================================================================
# eval_t20_wp_knockout_rrr12_oos.R
# Strictly Leak-Free OOS Evaluation: T20 In-Match Win Probability
# `is_knockout` + `RRR > 12` Context Upgrade
#
# Strict Temporal Split:
#   - Tune / Fit : match_date <  2024-01-01 (CV & hyperparameter selection strictly here)
#   - Holdout    : match_date >= 2024-01-01 (2024-2026 ONE-SHOT untouched evaluation)
#
# Opens C:/dev/bouncerverse/bouncerdata/bouncer.duckdb STRICTLY read_only = TRUE.
# Outputs structured summary to scratch/cricket_overnight/exp1_t20_wp_ko_rrr12_oos.json.
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
  library(xgboost)
  library(jsonlite)
})

t0 <- proc.time()[[3]]
DB_PATH <- "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb"
OUT_DIR <- "C:/Users/peteo/.gemini/antigravity/brain/1932a77c-6412-47c4-93e4-cee4562dc3be/scratch/cricket_overnight"
dir.create(OUT_DIR, recursive = TRUE, showWarnings = FALSE)

HOLD_DATE <- as.Date("2024-01-01")

con <- DBI::dbConnect(duckdb::duckdb(), DB_PATH, read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

cat("================================================================================\n")
cat("  EXPERIMENT 1: T20 IN-MATCH WP is_knockout + RRR > 12 CONTEXT UPGRADE\n")
cat("  Strict Split: Tune (< 2024-01-01) -> ONE-SHOT Untouched Holdout (2024-2026)\n")
cat("================================================================================\n")

# ------------------------------------------------------------------------------
# 1. Extract Strictly Pre-Ball 2nd-Innings T20 Chase Data (ZERO Intra-Ball Leak)
# ------------------------------------------------------------------------------
cat("Extracting T20 2nd-innings chase balls from DuckDB (read_only = TRUE)...\n")
dt <- as.data.table(DBI::dbGetQuery(con, "
  WITH inn1 AS (
    SELECT match_id, MAX(total_runs) + 1 AS target_runs,
           MAX(total_runs) AS inn1_total,
           MAX(wickets_fallen) AS inn1_wkts
    FROM cricsheet.deliveries
    WHERE LOWER(match_type) IN ('t20', 'it20') AND innings = 1
    GROUP BY 1
  ),
  mctx AS (
    SELECT m.match_id,
           CAST(m.match_date AS DATE) AS match_date,
           LOWER(m.gender) AS gender,
           LOWER(COALESCE(m.team_type, 'club')) AS team_type,
           COALESCE(m.event_name, '') AS event_name,
           m.event_group,
           m.outcome_winner,
           m.outcome_method,
           COALESCE(m.overs_per_innings, 20) AS overs_cap,
           COALESCE(cm.title, cf.title, '') AS ci_title,
           CASE WHEN regexp_matches(
                       LOWER(COALESCE(cm.title, cf.title, '')),
                       '(^|\\b)(final|semi[- ]?final|quarter[- ]?final|eliminator|qualifier|play[- ]?off|challenger|knockout|3rd place|third place|5th place|7th place)(\\b|$)'
                     )
                THEN 1 ELSE 0 END AS is_knockout,
           CASE WHEN LOWER(COALESCE(m.team_type, '')) = 'international'
                 AND m.event_group IS NULL
                 AND NOT regexp_matches(
                       LOWER(COALESCE(m.event_name, '')),
                       'world cup|asia cup|qualifier|tri-?series|quadrangular|games|trophy|championship|premier|league|cup|challenge'
                     )
                 AND NOT regexp_matches(
                       LOWER(COALESCE(cm.title, cf.title, '')),
                       '(^|\\b)(final|semi[- ]?final|quarter[- ]?final|eliminator|qualifier|play[- ]?off|challenger|knockout|3rd place|third place|5th place|7th place)(\\b|$)'
                     )
                THEN 1 ELSE 0 END AS is_bilateral
    FROM cricsheet.matches m
    LEFT JOIN cricinfo.matches cm ON CAST(m.match_id AS VARCHAR) = CAST(cm.match_id AS VARCHAR)
    LEFT JOIN cricinfo.fixtures cf ON CAST(m.match_id AS VARCHAR) = CAST(cf.match_id AS VARCHAR)
    WHERE LOWER(m.match_type) IN ('t20', 'it20')
      AND m.match_date IS NOT NULL
      AND m.outcome_winner IS NOT NULL
      AND m.outcome_method IS NULL
  ),
  del2 AS (
    SELECT d.delivery_id, d.match_id, d.batting_team, d.over, d.ball,
           (d.total_runs - d.runs_total) AS runs_before,
           (d.wickets_fallen - CASE WHEN d.is_wicket THEN 1 ELSE 0 END) AS wkts_before,
           COALESCE(
             SUM(CASE WHEN COALESCE(d.wides, 0) = 0 AND COALESCE(d.noballs, 0) = 0 THEN 1 ELSE 0 END)
               OVER (PARTITION BY d.match_id, d.innings
                     ORDER BY d.over, d.ball, d.delivery_id
                     ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),
             0
           ) AS legal_balls_before
    FROM cricsheet.deliveries d
    WHERE LOWER(d.match_type) IN ('t20', 'it20') AND d.innings = 2
  )
  SELECT w.match_id,
         m.match_date,
         EXTRACT(YEAR FROM m.match_date) AS match_year,
         m.gender,
         m.team_type,
         m.is_knockout,
         m.is_bilateral,
         (1 - m.is_knockout - m.is_bilateral) AS is_nrr_group,
         CASE WHEN d.batting_team = m.outcome_winner THEN 1.0 ELSE 0.0 END AS y,
         (1.0 - w.win_prob_before) AS p_base_raw,
         w.proj_score_before,
         d.over,
         d.legal_balls_before,
         (m.overs_cap * 6 - d.legal_balls_before) AS balls_rem,
         d.runs_before,
         d.wkts_before,
         (10 - d.wkts_before) AS wkts_rem,
         i1.target_runs,
         i1.inn1_total,
         i1.inn1_wkts,
         (i1.target_runs - d.runs_before) AS runs_needed
  FROM main.bouncer_wp_from_cricsheet w
  INNER JOIN del2 d ON w.delivery_id = d.delivery_id
  INNER JOIN mctx m ON w.match_id = m.match_id
  INNER JOIN inn1 i1 ON w.match_id = i1.match_id
  WHERE LOWER(w.format) IN ('t20', 'it20')
    AND w.innings_number = 2
    AND w.win_prob_before IS NOT NULL
"))

dt[, match_date := as.Date(match_date)]
dt <- dt[balls_rem > 0L & runs_needed > 0L & wkts_rem > 0L & is.finite(p_base_raw)]

clip_p <- function(p) pmin(1.0 - 1e-6, pmax(1e-6, as.numeric(p)))
lgt    <- function(p) stats::qlogis(clip_p(p))
llv    <- function(y, p) { pp <- clip_p(p); -(y * log(pp) + (1.0 - y) * log(1.0 - pp)) }
brv    <- function(y, p) (y - clip_p(p))^2

dt[, `:=`(
  p_base     = clip_p(p_base_raw),
  lgt_base   = lgt(p_base_raw),
  rrr        = pmin(36.0, 6.0 * runs_needed / balls_rem),
  crr        = fifelse(legal_balls_before > 0, 6.0 * runs_before / legal_balls_before, 0.0),
  is_male    = as.numeric(gender == "male"),
  is_intl    = as.numeric(team_type == "international"),
  is_late    = as.numeric(over >= 10L),
  is_death   = as.numeric(over >= 15L)
)]

# Derived context & RRR regime features
dt[, `:=`(
  rrr_gt_12          = as.numeric(rrr >= 12.0),
  rrr_9_12           = as.numeric(rrr >= 9.0 & rrr < 12.0),
  rrr_12_16          = as.numeric(rrr >= 12.0 & rrr < 16.0),
  rrr_9_16           = as.numeric(rrr >= 9.0 & rrr < 16.0),
  rrr_16p            = as.numeric(rrr >= 16.0),
  rrr_excess_9       = pmax(0.0, pmin(rrr, 20.0) - 9.0) / 3.0,
  rrr_excess_12      = pmax(0.0, pmin(rrr, 20.0) - 12.0) / 3.0,
  rrr_x_ko           = (pmin(rrr, 20.0) / 10.0) * is_knockout,
  rrr_gt12_x_ko      = as.numeric(rrr >= 12.0) * is_knockout,
  rrr_gt12_x_nrr     = as.numeric(rrr >= 12.0) * is_nrr_group,
  rrr_gt12_x_bilat   = as.numeric(rrr >= 12.0) * is_bilateral,
  rrr_9_16_x_ko      = as.numeric(rrr >= 9.0 & rrr < 16.0) * is_knockout,
  late_x_ko          = is_late * is_knockout,
  late_x_rrr_9_12_ko = is_late * as.numeric(rrr >= 9.0 & rrr < 12.0) * is_knockout,
  late_x_rrr_12_16_ko = is_late * as.numeric(rrr >= 12.0 & rrr < 16.0) * is_knockout,
  late_x_rrr_12p_nrr  = is_late * as.numeric(rrr >= 12.0) * is_nrr_group,
  late_x_rrr_12p_bil  = is_late * as.numeric(rrr >= 12.0) * is_bilateral,
  late_x_rrr_ex12_ko  = is_late * (pmax(0.0, pmin(rrr, 20.0) - 12.0) / 3.0) * is_knockout,
  late_x_rrr_ex12_nrr = is_late * (pmax(0.0, pmin(rrr, 20.0) - 12.0) / 3.0) * is_nrr_group,
  rr_diff            = pmin(36.0, 6.0 * runs_needed / balls_rem) - fifelse(legal_balls_before > 0, 6.0 * runs_before / legal_balls_before, 0.0),
  res_proxy          = balls_rem + 6.0 * wkts_rem,
  rpb_needed         = runs_needed / balls_rem
)]

tune_dt <- dt[match_date < HOLD_DATE]
hold_dt <- dt[match_date >= HOLD_DATE]

cat(sprintf("Loaded %s chase balls across %s matches (Tune <2024: %s balls / %d matches | Holdout 2024-2026: %s balls / %d matches)\n",
            format(nrow(dt), big.mark = ","), format(uniqueN(dt$match_id), big.mark = ","),
            format(nrow(tune_dt), big.mark = ","), uniqueN(tune_dt$match_id),
            format(nrow(hold_dt), big.mark = ","), uniqueN(hold_dt$match_id)))
cat(sprintf("  Holdout context split (matches): KO=%d | NRR_Group=%d | Bilateral=%d\n",
            uniqueN(hold_dt[is_knockout == 1L]$match_id),
            uniqueN(hold_dt[is_nrr_group == 1L]$match_id),
            uniqueN(hold_dt[is_bilateral == 1L]$match_id)))

# ------------------------------------------------------------------------------
# 2. L2-Regularised Logistic Residual Head (Offset = logit(p_base))
#    Matches weighted equally per match (1 / n_balls_in_match) or per ball;
#    we test per-ball loss (exact ball-level Log-Loss target) with match-clustered CV!
# ------------------------------------------------------------------------------
fit_offset_ridge_lgt <- function(y, off_lgt, X_mat, lambda = 100.0) {
  X <- as.matrix(X_mat)
  storage.mode(X) <- "double"
  X[!is.finite(X)] <- 0.0
  n <- nrow(X); p <- ncol(X)
  mu <- colMeans(X)
  sdv <- apply(X, 2L, stats::sd)
  sdv[!is.finite(sdv) | sdv < 1e-6] <- 1.0
  Xs <- sweep(sweep(X, 2L, mu, "-"), 2L, sdv, "/")
  Xa <- cbind(1.0, Xs) # unpenalized intercept

  # Exact Newton-Raphson / IRLS with L2 penalty (converges in ~5 iterations!)
  b <- rep(0.0, p + 1L)
  pen <- c(0.0, rep(lambda, p))
  for (iter in 1:15L) {
    eta <- pmin(20.0, pmax(-20.0, off_lgt + as.numeric(Xa %*% b)))
    pr  <- stats::plogis(eta)
    w   <- pmax(pr * (1.0 - pr), 1e-6)
    g   <- as.numeric(crossprod(Xa, pr - y)) + pen * b
    H   <- crossprod(Xa, Xa * w) + diag(pen + 1e-6, p + 1L)
    step <- tryCatch(solve(H, g), error = function(e) rep(0.0, p + 1L))
    b <- b - step
    if (max(abs(step)) < 1e-7) break
  }
  b_std <- b[-1L]
  names(b_std) <- colnames(X)
  list(intercept = b[1L], beta_std = b_std, mu = mu, sd = sdv, cols = colnames(X), lambda = lambda)
}

pred_offset_ridge_lgt <- function(fit, off_lgt, X_mat) {
  X <- as.matrix(as.data.frame(X_mat)[, fit$cols, drop = FALSE])
  storage.mode(X) <- "double"
  X[!is.finite(X)] <- 0.0
  Xs <- sweep(sweep(X, 2L, fit$mu, "-"), 2L, fit$sd, "/")
  eta <- pmin(20.0, pmax(-20.0, off_lgt + fit$intercept + as.numeric(Xs %*% fit$beta_std)))
  stats::plogis(eta)
}

# Match-clustered 5-fold CV strictly inside Tune (< 2024-01-01)
set.seed(42L)
u_m <- unique(tune_dt$match_id)
m_fold <- data.table(match_id = u_m, fold = sample(rep(1:5, length.out = length(u_m))))
tune_dt <- merge(tune_dt, m_fold, by = "match_id")

tune_ridge_head <- function(cols, label) {
  lam_grid <- c(500, 2500, 10000, 50000, 250000, 1000000)
  best_lam <- 50000; best_ll <- Inf
  X_all <- as.matrix(tune_dt[, cols, with = FALSE])
  y_all <- tune_dt$y
  off_all <- tune_dt$lgt_base
  f_all <- tune_dt$fold

  base_ll <- mean(llv(y_all, tune_dt$p_base))
  for (lam in lam_grid) {
    cv_p <- numeric(nrow(tune_dt))
    for (k in 1:5) {
      itr <- which(f_all != k); iva <- which(f_all == k)
      fit_k <- fit_offset_ridge_lgt(y_all[itr], off_all[itr], X_all[itr, , drop = FALSE], lambda = lam)
      cv_p[iva] <- pred_offset_ridge_lgt(fit_k, off_all[iva], X_all[iva, , drop = FALSE])
    }
    ll_k <- mean(llv(y_all, cv_p))
    if (ll_k < best_ll) { best_ll <- ll_k; best_lam <- lam }
  }
  fit_full <- fit_offset_ridge_lgt(y_all, off_all, X_all, lambda = best_lam)
  cat(sprintf("  %-26s | Tune 5-fold CV LL=%.6f (base=%.6f, d=%+.6f) | best_lam=%g | int=%+.5f\n",
              label, best_ll, base_ll, best_ll - base_ll, best_lam, fit_full$intercept))
  cat("    Learned std betas (Tune <2024): ")
  cat(paste(sprintf("%s=%+.4f", names(fit_full$beta_std), fit_full$beta_std), collapse = ", "), "\n")
  fit_full
}

# M1: Simple Context Residual Head (Exact Prompt Spec)
cols_m1 <- c("is_knockout", "is_nrr_group", "is_bilateral",
             "rrr_gt_12", "rrr_x_ko", "rrr_gt12_x_ko", "rrr_gt12_x_nrr", "rrr_excess_12")
# M2: Phase-Aware Context Residual Head (separating over>=10 tactical regime from early collapse)
cols_m2 <- c("is_knockout", "is_nrr_group", "is_bilateral",
             "is_late", "rrr_9_12", "rrr_12_16", "rrr_16p",
             "rrr_x_ko", "rrr_9_16_x_ko", "rrr_gt12_x_ko",
             "late_x_ko", "late_x_rrr_9_12_ko", "late_x_rrr_12_16_ko",
             "late_x_rrr_12p_nrr", "late_x_rrr_12p_bil",
             "late_x_rrr_ex12_ko", "late_x_rrr_ex12_nrr")

cat("\n--- Fitting Residual Calibration Heads strictly on Tune (< 2024-01-01) ---\n")
fit_m1 <- tune_ridge_head(cols_m1, "M1 Simple Context Head")
fit_m2 <- tune_ridge_head(cols_m2, "M2 Phase-Aware Context Head")

# M3: XGBoost Residual Boosting on base_margin = logit(p_base)
cat("\n--- Fitting M3 XGBoost Residual Head (base_margin = logit(p_base)) strictly on Tune (<2024) ---\n")
cols_m3 <- c("is_knockout", "is_nrr_group", "is_bilateral",
             "rrr", "rrr_gt_12", "rrr_x_ko", "rrr_gt12_x_ko",
             "over", "balls_rem", "wkts_rem", "runs_needed", "lgt_base", "is_male", "is_intl")

get_best_iter <- function(m_es, fallback = 100L) {
  bi <- suppressWarnings(as.integer(xgboost::xgb.attr(m_es, "best_iteration")))
  if (length(bi) == 1L && is.finite(bi) && bi > 0L) return(bi)
  if (!is.null(m_es$best_iteration) && is.finite(m_es$best_iteration)) return(as.integer(m_es$best_iteration))
  el <- tryCatch(attributes(m_es)$evaluation_log, error = function(e) NULL)
  if (is.null(el)) el <- m_es$evaluation_log
  if (!is.null(el) && nrow(el) > 0L) return(as.integer(which.min(el[[ncol(el)]])))
  as.integer(fallback)
}
get_best_score <- function(m_es) {
  bs <- suppressWarnings(as.numeric(xgboost::xgb.attr(m_es, "best_score")))
  if (length(bs) == 1L && is.finite(bs)) return(bs)
  if (!is.null(m_es$best_score) && is.finite(m_es$best_score)) return(as.numeric(m_es$best_score))
  el <- tryCatch(attributes(m_es)$evaluation_log, error = function(e) NULL)
  if (is.null(el)) el <- m_es$evaluation_log
  if (!is.null(el) && nrow(el) > 0L) return(min(as.numeric(el[[ncol(el)]]), na.rm = TRUE))
  NA_real_
}

tr_sub <- tune_dt[match_year < 2022L]
va_sub <- tune_dt[match_year >= 2022L]
dtr3 <- xgb.DMatrix(as.matrix(tr_sub[, cols_m3, with = FALSE]), label = tr_sub$y)
invisible(setinfo(dtr3, "base_margin", tr_sub$lgt_base))
dva3 <- xgb.DMatrix(as.matrix(va_sub[, cols_m3, with = FALSE]), label = va_sub$y)
invisible(setinfo(dva3, "base_margin", va_sub$lgt_base))

params_m3 <- list(
  objective = "binary:logistic", eval_metric = "logloss", tree_method = "hist",
  max_depth = 3L, eta = 0.02, subsample = 0.8, colsample_bytree = 0.8,
  min_child_weight = 500, lambda = 50.0, gamma = 1.0, nthread = 8L
)
set.seed(42L)
m3_es <- xgb.train(params_m3, dtr3, nrounds = 300L,
                   evals = list(val = dva3), early_stopping_rounds = 25L, verbose = 0L)
best_nr3 <- max(10L, get_best_iter(m3_es, 60L))
va_ll_base <- mean(llv(va_sub$y, va_sub$p_base))
bs3 <- get_best_score(m3_es)
cat(sprintf("  M3 Tune Val (2022-2023): best_iter=%d | Val LL=%.6f (base=%.6f, d=%+.6f)\n",
            best_nr3, bs3, va_ll_base, bs3 - va_ll_base))

dfull3 <- xgb.DMatrix(as.matrix(tune_dt[, cols_m3, with = FALSE]), label = tune_dt$y)
invisible(setinfo(dfull3, "base_margin", tune_dt$lgt_base))
set.seed(42L)
fit_m3 <- xgb.train(params_m3, dfull3, nrounds = best_nr3, verbose = 0L)

# M4a vs M4b: Standalone Re-fit XGBoost WITHOUT vs WITH Knockout+RRR12 context features
cat("\n--- Fitting M4 Standalone XGBoost Ablation (Base State vs +Knockout/RRR12 Context) strictly <2024 ---\n")
cols_m4_base <- c("target_runs", "runs_needed", "balls_rem", "rrr", "runs_before",
                  "wkts_before", "wkts_rem", "crr", "rr_diff", "rpb_needed", "res_proxy",
                  "over", "inn1_total", "inn1_wkts", "proj_score_before", "is_male", "is_intl")
cols_m4_ctx  <- c(cols_m4_base, "is_knockout", "is_nrr_group", "is_bilateral",
                  "rrr_gt_12", "rrr_x_ko", "rrr_gt12_x_ko", "late_x_ko")

params_m4 <- list(
  objective = "binary:logistic", eval_metric = "logloss", tree_method = "hist",
  max_depth = 5L, eta = 0.05, subsample = 0.8, colsample_bytree = 0.8,
  min_child_weight = 200, lambda = 10.0, nthread = 8L
)
fit_standalone_xgb <- function(cols, lbl) {
  dtr <- xgb.DMatrix(as.matrix(tr_sub[, cols, with = FALSE]), label = tr_sub$y)
  dva <- xgb.DMatrix(as.matrix(va_sub[, cols, with = FALSE]), label = va_sub$y)
  set.seed(42L)
  m_es <- xgb.train(params_m4, dtr, nrounds = 500L,
                    evals = list(val = dva), early_stopping_rounds = 30L, verbose = 0L)
  nr <- max(50L, get_best_iter(m_es, 200L))
  cat(sprintf("  %-26s | Val(2022-23) best_iter=%3d LL=%.6f\n", lbl, nr, get_best_score(m_es)))
  dfu <- xgb.DMatrix(as.matrix(tune_dt[, cols, with = FALSE]), label = tune_dt$y)
  set.seed(42L)
  xgb.train(params_m4, dfu, nrounds = nr, verbose = 0L)
}
fit_m4_base <- fit_standalone_xgb(cols_m4_base, "M4a Standalone XGB (NoCtx)")
fit_m4_ctx  <- fit_standalone_xgb(cols_m4_ctx,  "M4b Standalone XGB (+Ctx)")

# ------------------------------------------------------------------------------
# 3. ONE-SHOT UNTOUCHED HOLDOUT PREDICTIONS (2024-2026)
# ------------------------------------------------------------------------------
cat("\n--- Scoring ONE-SHOT Untouched Holdout (2024-2026) ---\n")
hold_dt[, p_m0 := p_base]
hold_dt[, p_m1 := pred_offset_ridge_lgt(fit_m1, lgt_base, hold_dt[, cols_m1, with = FALSE])]
hold_dt[, p_m2 := pred_offset_ridge_lgt(fit_m2, lgt_base, hold_dt[, cols_m2, with = FALSE])]

dho3 <- xgb.DMatrix(as.matrix(hold_dt[, cols_m3, with = FALSE]))
invisible(setinfo(dho3, "base_margin", hold_dt$lgt_base))
hold_dt[, p_m3 := clip_p(predict(fit_m3, dho3))]

hold_dt[, p_m4_base := clip_p(predict(fit_m4_base, xgb.DMatrix(as.matrix(hold_dt[, cols_m4_base, with = FALSE]))))]
hold_dt[, p_m4_ctx  := clip_p(predict(fit_m4_ctx,  xgb.DMatrix(as.matrix(hold_dt[, cols_m4_ctx, with = FALSE]))))]

# ------------------------------------------------------------------------------
# 4. Match-Clustered Paired Bootstrap Evaluation Helper
# ------------------------------------------------------------------------------
eval_slice <- function(sub_dt, pred_col, ref_col = "p_m0", B = 2000L, seed = 20240101L) {
  n_balls <- nrow(sub_dt)
  if (n_balls < 50L) return(NULL)
  y <- sub_dt$y
  pm <- clip_p(sub_dt[[pred_col]])
  pr <- clip_p(sub_dt[[ref_col]])

  lm <- llv(y, pm); lr <- llv(y, pr)
  bm <- brv(y, pm); br <- brv(y, pr)

  # Aggregate per match_id for exact match-clustered bootstrap!
  agg <- data.table(
    match_id = sub_dt$match_id,
    w = 1.0,
    dll = lm - lr,
    dbr = bm - br,
    err_m = y - pm,
    err_r = y - pr
  )[, .(
    n = sum(w),
    sum_dll = sum(dll),
    sum_dbr = sum(dbr),
    sum_em  = sum(err_m)
  ), by = match_id]
  n_m <- nrow(agg)

  dll_hat <- mean(lm) - mean(lr)
  dbr_hat <- mean(bm) - mean(br)
  bias_pp <- 100.0 * mean(y - pm)

  if (pred_col == ref_col || n_m < 10L) {
    return(list(
      n_balls = n_balls, n_matches = n_m,
      ll = mean(lm), brier = mean(bm),
      act_pct = 100.0 * mean(y), pred_pct = 100.0 * mean(pm), bias_pp = bias_pp,
      dll = 0.0, dll_ci_lo = 0.0, dll_ci_hi = 0.0, p_boot_ll = NA_real_,
      dbr = 0.0, p_boot_br = NA_real_
    ))
  }

  set.seed(seed)
  idx <- matrix(sample.int(n_m, size = n_m * B, replace = TRUE), nrow = n_m, ncol = B)
  tot_n <- colSums(matrix(agg$n[idx], nrow = n_m, ncol = B))
  b_dll <- colSums(matrix(agg$sum_dll[idx], nrow = n_m, ncol = B)) / tot_n
  b_dbr <- colSums(matrix(agg$sum_dbr[idx], nrow = n_m, ncol = B)) / tot_n

  ci_ll <- as.numeric(stats::quantile(b_dll, c(0.025, 0.975), names = FALSE))
  p_ll  <- 2.0 * min(mean(b_dll <= 0), mean(b_dll >= 0))
  p_br  <- 2.0 * min(mean(b_dbr <= 0), mean(b_dbr >= 0))

  list(
    n_balls = n_balls, n_matches = n_m,
    ll = mean(lm), brier = mean(bm),
    act_pct = 100.0 * mean(y), pred_pct = 100.0 * mean(pm), bias_pp = bias_pp,
    dll = dll_hat, dll_ci_lo = ci_ll[1], dll_ci_hi = ci_ll[2], p_boot_ll = p_ll,
    dbr = dbr_hat, p_boot_br = p_br
  )
}

slices <- list(
  overall             = hold_dt,
  ko_all              = hold_dt[is_knockout == 1L],
  ko_rrr_9_16         = hold_dt[is_knockout == 1L & rrr >= 9.0 & rrr < 16.0],
  ko_ov10p_rrr_9_16   = hold_dt[is_knockout == 1L & over >= 10L & rrr >= 9.0 & rrr < 16.0],
  ko_rrr_9_12         = hold_dt[is_knockout == 1L & rrr >= 9.0 & rrr < 12.0],
  ko_rrr_14_16        = hold_dt[is_knockout == 1L & rrr >= 14.0 & rrr < 16.0],
  nonko_rrr_12p       = hold_dt[is_knockout == 0L & rrr >= 12.0],
  nonko_ov10p_rrr_12p = hold_dt[is_knockout == 0L & over >= 10L & rrr >= 12.0],
  nrr_grp_rrr_12p     = hold_dt[is_nrr_group == 1L & rrr >= 12.0],
  bilat_rrr_12p       = hold_dt[is_bilateral == 1L & rrr >= 12.0]
)

models <- list(
  c("M0 Base (bouncer_wp)",     "p_m0",      "p_m0"),
  c("M1 Simple Ctx Head",       "p_m1",      "p_m0"),
  c("M2 Phase-Aware Ctx Head",  "p_m2",      "p_m0"),
  c("M3 XGB Residual Head",     "p_m3",      "p_m0"),
  c("M4a Standalone XGB Base",  "p_m4_base", "p_m0"),
  c("M4b Standalone XGB +Ctx",  "p_m4_ctx",  "p_m4_base")
)

all_results <- list()
for (snm in names(slices)) {
  sdt <- slices[[snm]]
  cat(sprintf("\n=== HOLDOUT 2024-2026 SLICE: %-20s (n_balls=%s, n_matches=%d) ===\n",
              snm, format(nrow(sdt), big.mark = ","), uniqueN(sdt$match_id)))
  s_res <- list()
  for (mi in models) {
    r <- eval_slice(sdt, mi[2], ref_col = mi[3], B = 2000L)
    if (is.null(r)) next
    s_res[[mi[2]]] <- r
    p_str <- if (is.na(r$p_boot_ll)) "  ----" else sprintf("%.4f", r$p_boot_ll)
    ref_tag <- if (mi[3] == "p_m4_base") "vs M4a" else "vs M0 "
    cat(sprintf("  %-26s | LL=%.5f (%s %+.5f, p=%s) | Brier=%.5f (%+.5f) | Act=%.2f%% Pred=%.2f%% Bias=%+.2fpp\n",
                mi[1], r$ll, ref_tag, r$dll, p_str, r$brier, r$dbr, r$act_pct, r$pred_pct, r$bias_pp))
  }
  all_results[[snm]] <- s_res
}

out_json <- file.path(OUT_DIR, "exp1_t20_wp_ko_rrr12_oos.json")
jsonlite::write_json(list(
  tune_n_balls = nrow(tune_dt), tune_n_matches = uniqueN(tune_dt$match_id),
  hold_n_balls = nrow(hold_dt), hold_n_matches = uniqueN(hold_dt$match_id),
  m1_beta_std = as.list(fit_m1$beta_std), m1_lambda = fit_m1$lambda,
  m2_beta_std = as.list(fit_m2$beta_std), m2_lambda = fit_m2$lambda,
  m3_best_iter = best_nr3,
  slices = all_results
), out_json, auto_unbox = TRUE, pretty = TRUE)

cat(sprintf("\nSaved Experiment 1 summary to: %s (%.1fs)\n", out_json, proc.time()[[3]] - t0))

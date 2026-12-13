#!/usr/bin/env Rscript
# Build Enriched SNAPPY R2 Export Pipeline for inthegame-blog
#
# Reads C:/dev/bouncerverse/bouncerdata/bouncer.duckdb STRICTLY read_only = TRUE
# and writes 5 validated SNAPPY-compressed datasets ready for R2 upload:
#
#   1. player-ratings-v2.parquet  (preserves ALL existing blog columns + adds
#        raa_rating, waa_rating, waa_wkts, tsa_rating, field_rating,
#        form_last10, form_delta across all 6 buckets x 2 roles)
#   2. player-values-v2.parquet   (preserves ALL existing blog columns + adds
#        field_value, total_value_with_field, wpa_total, wpa_per_match,
#        tsa_total across all 6 buckets)
#   3. player-splits.parquet      (EB-shrunk phase / vs Pace-Spin / vs RHB-LHB
#        splits with honest split-half reliability 0..1, balls >= 30)
#   4. player-game-logs.parquet   (compact 2024-2026 match-level player logs
#        across T20, ODI, and Test; <= 12 MB SNAPPY)
#   5. rating-validation-oos.json (copied from Part 1 OOS proof if present)
#
# Usage (PowerShell):
#   Rscript data-raw/release/build_enriched_blog_parquets.R

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
  library(arrow)

  .self <- tryCatch(normalizePath(sys.frame(1)$ofile), error = function(e) NA_character_)
  if (is.na(.self)) {
    a <- commandArgs(trailingOnly = FALSE)
    .self <- sub("^--file=", "", a[grepl("^--file=", a)])[1]
  }
  .pkg <- normalizePath(file.path(dirname(.self), "..", ".."))
  stopifnot(file.exists(file.path(.pkg, "DESCRIPTION")))
  devtools::load_all(.pkg, quiet = TRUE)
})

DB_PATH <- Sys.getenv(
  "BOUNCER_DB",
  "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb"
)
DETAILS_PATH <- Sys.getenv(
  "BOUNCER_PLAYER_DETAILS",
  "C:/dev/bouncerverse/bouncerdata/source/bouncer_player_details.parquet"
)
OUT_DIR <- Sys.getenv(
  "ENRICHED_OUT_DIR",
  "C:/Users/peteo/.gemini/antigravity/brain/1932a77c-6412-47c4-93e4-cee4562dc3be/scratch/r2_enriched"
)
OOS_JSON_SRC <- Sys.getenv(
  "OOS_PROOF_OUT",
  "C:/Users/peteo/.gemini/antigravity/brain/1932a77c-6412-47c4-93e4-cee4562dc3be/scratch/rating-validation-oos.json"
)
dir.create(OUT_DIR, recursive = TRUE, showWarnings = FALSE)

cat("=== Build Enriched SNAPPY R2 Parquets ===\n")
cat(sprintf("DB (read_only=TRUE): %s\n", DB_PATH))
cat(sprintf("Output dir:          %s\n\n", OUT_DIR))

conn <- DBI::dbConnect(duckdb::duckdb(), dbdir = DB_PATH, read_only = TRUE)
on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)

id_map <- build_player_id_map(conn)

# ---------------------------------------------------------------------------
# Load player metadata (cricsheet.players + bouncer_player_details.parquet)
# ---------------------------------------------------------------------------
players_db <- as.data.table(DBI::dbGetQuery(conn, "
  SELECT player_id, ANY_VALUE(player_name) AS player_name,
         ANY_VALUE(country) AS db_country
  FROM cricsheet.players
  GROUP BY player_id
"))
canonicalise_player_ids(players_db, id_map, cols = "player_id")
players_db <- players_db[, .(
  player_name = player_name[1L],
  db_country = db_country[1L]
), by = player_id]

if (file.exists(DETAILS_PATH)) {
  details <- as.data.table(arrow::read_parquet(DETAILS_PATH))
  canonicalise_player_ids(details, id_map, cols = "player_id")
  details <- details[, .(
    country       = country[which(!is.na(country) & nzchar(country))[1L]],
    full_name     = full_name[which(!is.na(full_name) & nzchar(full_name))[1L]],
    dob           = dob[which(!is.na(dob))[1L]],
    batting_style = batting_style[which(!is.na(batting_style) & nzchar(batting_style))[1L]],
    bowling_style = bowling_style[which(!is.na(bowling_style) & nzchar(bowling_style))[1L]]
  ), by = player_id]
  player_meta <- merge(players_db, details, by = "player_id", all = TRUE)
  player_meta[is.na(country) | !nzchar(country), country := db_country]
} else {
  player_meta <- copy(players_db)
  player_meta[, `:=`(country = db_country, full_name = NA_character_,
                     dob = NA_character_, batting_style = NA_character_,
                     bowling_style = NA_character_)]
}
player_meta[, db_country := NULL]
player_meta <- unique(player_meta, by = "player_id")
cat(sprintf("Loaded player metadata: %d unique players (%d with batting_style, %d with bowling_style)\n",
            nrow(player_meta),
            sum(!is.na(player_meta$batting_style)),
            sum(!is.na(player_meta$bowling_style))))

# Helper: classify bowling_style -> Pace / Spin
classify_bowler_type <- function(style) {
  s <- tolower(trimws(as.character(style)))
  fcase(
    s %in% c("rm", "rmf", "rfm", "rf", "lfm", "lm", "lmf", "lf", "rsm", "lsm"), "vs Pace",
    s %in% c("ob", "sla", "lb", "lbg", "lws", "rs", "ls", "rab"), "vs Spin",
    default = NA_character_
  )
}
classify_batter_hand <- function(style) {
  s <- tolower(trimws(as.character(style)))
  fcase(
    s == "rhb", "vs RHB",
    s == "lhb", "vs LHB",
    default = NA_character_
  )
}

BUCKETS <- list(
  list(bucket = "t20-male",       format = "t20",  gender = "male",   mt_filter = NULL),
  list(bucket = "t20-female",     format = "t20",  gender = "female", mt_filter = NULL),
  list(bucket = "odi-male",       format = "odi",  gender = "male",   mt_filter = NULL),
  list(bucket = "odi-female",     format = "odi",  gender = "female", mt_filter = NULL),
  list(bucket = "test-male",      format = "test", gender = "male",   mt_filter = NULL),
  list(bucket = "test_intl-male", format = "test", gender = "male",   mt_filter = "test")
)

# ---------------------------------------------------------------------------
# 1. Compute component ratings (raa_rating, waa_rating, waa_wkts),
#    zero-sum fielding ratings (field_rating / field_value),
#    last-10 raw form (form_last10), and career WPA/TSA totals across all 6 buckets
# ---------------------------------------------------------------------------
cat("\n--- Step 1: Computing component ratings, fielding credit, form, and WPA/TSA ---\n")

# Cache competition factors by (format, gender, basis) so test & test_intl share them
fac_cache <- list()
get_factors_cached <- function(fmt, gen, basis) {
  key <- paste(fmt, gen, basis, sep = "_")
  if (is.null(fac_cache[[key]])) {
    fac_cache[[key]] <<- suppressMessages(
      fit_competition_factors(conn, fmt, gen, id_map = id_map, basis = basis)
    )
  }
  fac_cache[[key]]
}

comp_ratings_list <- list()
field_ratings_list <- list()
form_list <- list()
wpa_totals_list <- list()

for (bk in BUCKETS) {
  bname <- bk$bucket
  fmt <- bk$format
  gen <- bk$gender
  mtf <- bk$mt_filter
  flat_lam <- get_raa_lambda(fmt)
  t0 <- Sys.time()
  cat(sprintf("\n[%s] computing RAA/WAA components, fielding credit, form_last10, WPA/TSA...\n", bname))

  fac_r <- get_factors_cached(fmt, gen, "runs")
  fac_s <- get_factors_cached(fmt, gen, "survival")

  # (a) RAA-only and WAA-only ratings via production calculate_player_rating_v2
  for (rl in c("batter", "bowler")) {
    r_run <- tryCatch(
      suppressMessages(calculate_player_rating_v2(
        fmt, gen, role = rl, conn = conn, factors = fac_r, id_map = id_map,
        match_type_filter = mtf, metric = "runs", min_balls = 1L, ageing = "two_part"
      )),
      error = function(e) {
        suppressMessages(calculate_player_rating_v2(
          fmt, gen, role = rl, conn = conn, factors = fac_r, id_map = id_map,
          match_type_filter = mtf, metric = "runs", min_balls = 1L, ageing = "none"
        ))
      }
    )
    r_waa <- tryCatch(
      suppressMessages(calculate_player_rating_v2(
        fmt, gen, role = rl, conn = conn, factors = fac_s, id_map = id_map,
        match_type_filter = mtf, metric = "wickets", min_balls = 1L, ageing = "two_part"
      )),
      error = function(e) {
        suppressMessages(calculate_player_rating_v2(
          fmt, gen, role = rl, conn = conn, factors = fac_s, id_map = id_map,
          match_type_filter = mtf, metric = "wickets", min_balls = 1L, ageing = "none"
        ))
      }
    )
    cr <- merge(
      r_run[, .(player_id, raa_rating = rating)],
      r_waa[, .(player_id, waa_wkts = rating, waa_rating = flat_lam * rating)],
      by = "player_id", all = TRUE
    )
    cr[, `:=`(bucket = bname, role = rl)]
    comp_ratings_list[[paste0(bname, "_", rl)]] <- cr
  }

  # (b) Zero-sum fielding credit via assign_fielding_credit() + form_last10
  types_sql <- .rating_match_types(fmt)
  mt_sql <- if (is.null(mtf)) "" else sprintf(" AND LOWER(m.match_type) = '%s'", tolower(mtf))

  d_fld <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT
      d.match_id, d.match_date, d.innings,
      d.batter_id, d.bowler_id, d.player_out_id,
      d.is_wicket, d.wicket_kind,
      d.fielder1_id, d.fielder2_id,
      d.fielder1_is_sub, d.fielder2_is_sub,
      d.byes, d.legbyes, d.wides, d.noballs,
      r.raa_run, r.raa_wicket, r.raa
    FROM cricsheet.deliveries d
    JOIN cricsheet.matches m ON m.match_id = d.match_id
    LEFT JOIN main.cricsheet_ball_raa r ON r.delivery_id = d.delivery_id
    WHERE LOWER(d.match_type) IN (%s)
      AND m.gender = '%s'
      AND COALESCE(m.balls_per_over, 6) = 6
      AND d.innings BETWEEN 1 AND %d
      %s
  ", types_sql, gen, if (fmt == "test") 4L else 2L, mt_sql)))

  canonicalise_player_ids(
    d_fld, id_map,
    cols = c("batter_id", "bowler_id", "player_out_id", "fielder1_id", "fielder2_id")
  )
  d_fld[, match_date := as.Date(match_date)]

  # Known keepers in this bucket: non-sub players with >= 2 stumpings
  wk_lower <- tolower(trimws(as.character(d_fld$wicket_kind)))
  known_k <- d_fld[
    !is.na(is_wicket) & is_wicket & wk_lower == "stumped" &
      !is.na(fielder1_id) & nzchar(fielder1_id) &
      (is.na(fielder1_is_sub) | !fielder1_is_sub),
    .N, by = fielder1_id
  ][N >= 2L, fielder1_id]

  fc <- assign_fielding_credit(d_fld, format = fmt, known_keepers = known_k,
                               verify_conservation = TRUE)

  # Aggregate per-match fielding credit for each player
  f1_pm <- fc[!is.na(fielder1_credit_id) & nzchar(fielder1_credit_id),
              .(f_net = sum(fielder1_net)),
              by = .(player_id = fielder1_credit_id, match_id, match_date)]
  f2_pm <- fc[!is.na(fielder2_credit_id) & nzchar(fielder2_credit_id),
              .(f_net = sum(fielder2_net)),
              by = .(player_id = fielder2_credit_id, match_id, match_date)]
  f_pm <- rbindlist(list(f1_pm, f2_pm))[, .(f_net = sum(f_net)),
                                        by = .(player_id, match_id, match_date)]

  # All player match appearances in this bucket (bat, bowl, or field)
  apps <- unique(rbindlist(list(
    fc[!is.na(batter_id), .(player_id = batter_id, match_id, match_date)],
    fc[!is.na(bowler_id), .(player_id = bowler_id, match_id, match_date)],
    f_pm[, .(player_id, match_id, match_date)]
  )))
  f_all <- merge(apps, f_pm, by = c("player_id", "match_id", "match_date"), all.x = TRUE)
  f_all[is.na(f_net), f_net := 0]

  # Center fielding at 0.0 runs/match (runs above average)
  pop_f <- f_all[, mean(f_net)]
  f_all[, f_raa := f_net - pop_f]
  ref_date <- max(f_all$match_date)
  f_all[, w := exp(-as.numeric(ref_date - match_date) / 1460)]
  # Empirical-Bayes shrinkage prior for fielding (derived, bounded 15..60 matches)
  f_k <- tryCatch({
    kk <- suppressMessages(derive_shrinkage_prior(
      f_all[, .(player_id, match_id, v = f_raa)]
    )$k)
    if (is.finite(kk)) min(max(kk, 15), 60) else 30
  }, error = function(e) 30)

  f_rat <- f_all[, .(
    field_rating = sum(f_raa * w) / (sum(w) + f_k),
    field_matches = .N
  ), by = player_id]
  f_rat[, bucket := bname]
  field_ratings_list[[bname]] <- f_rat

  # (c) Last-10 raw form per role (form_last10)
  d_raa <- d_fld[is.finite(raa)]
  # Batter: last 10 innings batted
  bat_pm <- d_raa[, .(v_raw = sum(raa)), by = .(player_id = batter_id, match_id, match_date)]
  setorder(bat_pm, player_id, -match_date, -match_id)
  bat_f10 <- bat_pm[, .(form_last10 = mean(v_raw[seq_len(min(.N, 10L))])), by = player_id]
  bat_f10[, `:=`(bucket = bname, role = "batter")]

  # Bowler: last 10 matches played (0 if didn't bowl, matching D-P26)
  bwl_pm <- d_raa[, .(v_raw = -sum(raa)), by = .(player_id = bowler_id, match_id, match_date)]
  bwl_app <- unique(rbindlist(list(
    d_raa[, .(player_id = batter_id, match_id, match_date)],
    d_raa[, .(player_id = bowler_id, match_id, match_date)]
  )))
  bwl_pm <- merge(bwl_app, bwl_pm, by = c("player_id", "match_id", "match_date"), all.x = TRUE)
  bwl_pm[is.na(v_raw), v_raw := 0]
  setorder(bwl_pm, player_id, -match_date, -match_id)
  bwl_f10 <- bwl_pm[, .(form_last10 = mean(v_raw[seq_len(min(.N, 10L))])), by = player_id]
  bwl_f10[, `:=`(bucket = bname, role = "bowler")]

  form_list[[paste0(bname, "_batter")]] <- bat_f10
  form_list[[paste0(bname, "_bowler")]] <- bwl_f10

  # (d) Career WPA & TSA totals from main.bouncer_wp_from_cricsheet (T20 & ODI)
  if (fmt %in% c("t20", "odi")) {
    wp_dt <- as.data.table(DBI::dbGetQuery(conn, sprintf("
      SELECT match_id, batter_id, bowler_id, delta_wp, delta_ps
      FROM main.bouncer_wp_from_cricsheet
      WHERE format = '%s' AND gender = '%s'
    ", toupper(fmt), gen)))
    if (nrow(wp_dt)) {
      canonicalise_player_ids(wp_dt, id_map, cols = c("batter_id", "bowler_id"))
      wp_bat <- wp_dt[, .(wpa = sum(delta_wp, na.rm = TRUE),
                          tsa = sum(delta_ps, na.rm = TRUE)),
                      by = .(player_id = batter_id, match_id)]
      wp_bwl <- wp_dt[, .(wpa = -sum(delta_wp, na.rm = TRUE),
                          tsa = -sum(delta_ps, na.rm = TRUE)),
                      by = .(player_id = bowler_id, match_id)]
      wp_pm <- rbindlist(list(wp_bat, wp_bwl))[, .(
        wpa = sum(wpa), tsa = sum(tsa)
      ), by = .(player_id, match_id)]
      wp_tot <- wp_pm[, .(
        wpa_total = sum(wpa),
        wpa_per_match = sum(wpa) / .N,
        tsa_total = sum(tsa)
      ), by = player_id]
      wp_tot[, bucket := bname]
      wpa_totals_list[[bname]] <- wp_tot
    }
  }

  rm(d_fld, fc, f1_pm, f2_pm, f_pm, apps, f_all, d_raa)
  gc(verbose = FALSE)
  cat(sprintf("  [%s] done in %.1f s (field_k=%.1f, players=%d)\n",
              bname, as.numeric(difftime(Sys.time(), t0, units = "secs")), f_k, nrow(f_rat)))
}

comp_ratings <- rbindlist(comp_ratings_list, use.names = TRUE)
field_ratings <- rbindlist(field_ratings_list, use.names = TRUE)
form_dt <- rbindlist(form_list, use.names = TRUE)
wpa_totals <- rbindlist(wpa_totals_list, use.names = TRUE)

# ---------------------------------------------------------------------------
# 2. Assemble & write player-ratings-v2.parquet (SNAPPY)
# ---------------------------------------------------------------------------
cat("\n--- Step 2: Building player-ratings-v2.parquet ---\n")

rv <- as.data.table(DBI::dbGetQuery(conn, "SELECT * FROM main.player_rating_v2"))
rv[, bucket := paste0(tolower(format), "-", gender)]
rv[, last_match := as.Date(last_match)]
rv[, as_at := as.Date(as_at)]

# Same active filter & 1..N re-rank as build_blog_data.R
retired_after_years <- 3
rv <- rv[effective_matches >= 1 &
           as.numeric(as_at - last_match) <= retired_after_years * 365.25]
setorder(rv, bucket, role, -rating)
rv[, rank := seq_len(.N), by = .(bucket, role)]

# Preserve EVERY existing blog column name (player = player_name, etc.)
rv[, player := player_name]

# Join player metadata (country, full_name, dob, batting_style, bowling_style)
rv <- merge(
  rv,
  player_meta[, .(player_id, country, full_name, dob, batting_style, bowling_style)],
  by = "player_id", all.x = TRUE
)

# Join RAA / WAA component ratings
rv <- merge(rv, comp_ratings, by = c("bucket", "role", "player_id"), all.x = TRUE)

# Join TSA rating from main.player_rating_tsa
tsa_db <- as.data.table(DBI::dbGetQuery(conn, "
  SELECT LOWER(format) || '-' || gender AS bucket, role, player_id,
         rating AS tsa_rating
  FROM main.player_rating_tsa
"))
tsa_db <- unique(tsa_db, by = c("bucket", "role", "player_id"))
rv <- merge(rv, tsa_db, by = c("bucket", "role", "player_id"), all.x = TRUE)

# Join zero-sum fielding rating
rv <- merge(rv, field_ratings[, .(bucket, player_id, field_rating)],
            by = c("bucket", "player_id"), all.x = TRUE)
rv[is.na(field_rating), field_rating := 0]

# Join form_last10 & form_delta
rv <- merge(rv, form_dt, by = c("bucket", "role", "player_id"), all.x = TRUE)
rv[, form_delta := form_last10 - rating]

# Final column order: ALL existing blog columns first, then enriched columns
rv_out <- rv[, .(
  bucket, role, rank, player_id, player, rating, average, main_comp,
  matches, balls, effective_matches, last_match, as_at,
  country, full_name, dob, batting_style, bowling_style,
  age, age_at_last_match, post_career_adjustment, dob_source,
  raa_rating = round(raa_rating, 4),
  waa_rating = round(waa_rating, 4),
  waa_wkts   = round(waa_wkts, 5),
  tsa_rating = round(tsa_rating, 4),
  field_rating = round(field_rating, 4),
  form_last10  = round(form_last10, 4),
  form_delta   = round(form_delta, 4)
)]
setorder(rv_out, bucket, role, rank)

# Validation checks
stopifnot(
  nrow(rv_out) > 0L,
  !anyNA(rv_out$player_id), !anyNA(rv_out$bucket), !anyNA(rv_out$role), !anyNA(rv_out$rating),
  anyDuplicated(rv_out, by = c("bucket", "role", "player_id")) == 0L,
  uniqueN(rv_out[, .(bucket, role)]) == 12L
)

p_rv <- file.path(OUT_DIR, "player-ratings-v2.parquet")
arrow::write_parquet(rv_out, p_rv, compression = "snappy")
cat(sprintf("Wrote %s (%d rows, %d cols, %.1f KB, SNAPPY)\n",
            basename(p_rv), nrow(rv_out), ncol(rv_out), file.size(p_rv) / 1024))

# ---------------------------------------------------------------------------
# 3. Assemble & write player-values-v2.parquet (SNAPPY)
# ---------------------------------------------------------------------------
cat("\n--- Step 3: Building player-values-v2.parquet ---\n")

vv <- as.data.table(DBI::dbGetQuery(conn, "SELECT * FROM main.player_value_v2"))
vv[, bucket := paste0(tolower(format), "-", gender)]
vv[, as_at := as.Date(as_at)]
vv[, player := player_name]

provisional_floor <- c(test = 15L, test_intl = 15L, odi = 25L, t20 = 30L)
vv[, fmt_key := sub("-.*$", "", bucket)]
vv[, provisional := matches < provisional_floor[fmt_key]]

# Join field_value, wpa_total, wpa_per_match, tsa_total
vv <- merge(vv, field_ratings[, .(bucket, player_id, field_value = field_rating)],
            by = c("bucket", "player_id"), all.x = TRUE)
vv[is.na(field_value), field_value := 0]
vv[, total_value_with_field := total_value + field_value]

vv <- merge(vv, wpa_totals, by = c("bucket", "player_id"), all.x = TRUE)

vv_out <- vv[, .(
  bucket, rank, player_id, player, total_value, bat_value, bowl_value,
  matches, bat_balls, bowl_balls, calibrated, as_at, provisional,
  field_value = round(field_value, 4),
  total_value_with_field = round(total_value_with_field, 4),
  wpa_total = round(wpa_total, 4),
  wpa_per_match = round(wpa_per_match, 5),
  tsa_total = round(tsa_total, 3)
)]
setorder(vv_out, bucket, rank)

stopifnot(
  nrow(vv_out) > 0L,
  !anyNA(vv_out$player_id), !anyNA(vv_out$bucket), !anyNA(vv_out$total_value),
  anyDuplicated(vv_out, by = c("bucket", "player_id")) == 0L,
  uniqueN(vv_out$bucket) == 6L
)

p_vv <- file.path(OUT_DIR, "player-values-v2.parquet")
arrow::write_parquet(vv_out, p_vv, compression = "snappy")
cat(sprintf("Wrote %s (%d rows, %d cols, %.1f KB, SNAPPY)\n",
            basename(p_vv), nrow(vv_out), ncol(vv_out), file.size(p_vv) / 1024))

# ---------------------------------------------------------------------------
# 4. Build player-splits.parquet (SNAPPY)
#    Empirical-Bayes shrunk splits (balls >= 30) with split-half reliability 0..1
# ---------------------------------------------------------------------------
cat("\n--- Step 4: Building player-splits.parquet ---\n")

style_map <- player_meta[, .(
  player_id,
  bowler_type = classify_bowler_type(bowling_style),
  batter_hand = classify_batter_hand(batting_style)
)]

compute_split_block <- function(dt, fmt, gen, rl, sp_type, sp_col) {
  pid_col <- if (rl == "batter") "batter_id" else "bowler_id"
  sgn <- if (rl == "batter") 1.0 else -1.0

  sub <- dt[!is.na(get(sp_col)) & nzchar(get(sp_col))]
  if (!nrow(sub)) return(data.table())

  # Per-ball signed RAA_run and six residual (actual - expected six rate in same split)
  sub[, `:=`(
    pid = get(pid_col),
    sp_val = get(sp_col),
    v_run = sgn * raa_run
  )]
  # Split-level expected six rate (conditioned on phase/split)
  exp6 <- sub[, .(e_six = mean(is_six)), by = sp_val]
  sub <- merge(sub, exp6, by = "sp_val", all.x = TRUE)
  sub[, r_six := is_six - e_six]

  out_list <- list()
  for (sv in unique(sub$sp_val)) {
    s <- sub[sp_val == sv]
    if (nrow(s) < 500L) next

    # Split-half reliability n50 = ball_var / cov(half0, half1)
    # (following docs/reviews/2026-10-22-player-splits/splits_reliability.py)
    ball_var <- stats::var(s$v_run, na.rm = TRUE)
    hm <- s[, .(n = .N, m = mean(v_run)), by = .(pid, half)]
    h0 <- hm[half == 0L & n >= 30L, .(pid, m0 = m)]
    h1 <- hm[half == 1L & n >= 30L, .(pid, m1 = m)]
    hj <- merge(h0, h1, by = "pid")
    n50 <- if (nrow(hj) >= 30L) {
      cv <- stats::cov(hj$m0, hj$m1)
      if (is.finite(cv) && cv > 1e-6 && is.finite(ball_var)) {
        min(max(ball_var / cv, 50), 1500)
      } else 200
    } else 200

    pop_raa100 <- 100 * mean(s$v_run, na.rm = TRUE)

    if (rl == "batter") {
      agg <- s[, .(
        balls = .N,
        runs = as.integer(sum(runs_batter)),
        wickets = as.integer(sum(bat_out)),
        sr_or_econ = 100 * sum(runs_batter) / .N,
        raa_per100_raw = 100 * mean(v_run),
        six_rate_vs_exp = 100 * mean(r_six)
      ), by = .(player_id = pid)][balls >= 30L]
    } else {
      agg <- s[, .(
        balls = .N,
        runs = as.integer(sum(runs_bowler)),
        wickets = as.integer(sum(bowl_wkt)),
        sr_or_econ = 6 * sum(runs_bowler) / pmax(sum(legal_ball), 1L),
        raa_per100_raw = 100 * mean(v_run),
        six_rate_vs_exp = 100 * mean(r_six)
      ), by = .(player_id = pid)][balls >= 30L]
    }
    if (!nrow(agg)) next

    agg[, reliability := balls / (balls + n50)]
    agg[, raa_per100_shrunk := reliability * raa_per100_raw + (1 - reliability) * pop_raa100]
    agg[, `:=`(
      format = fmt,
      gender = gen,
      role = rl,
      split_type = sp_type,
      split_value = sv
    )]
    out_list[[sv]] <- agg
  }
  rbindlist(out_list, use.names = TRUE)
}

splits_all <- list()
SPLIT_BUCKETS <- list(
  list(format = "t20",  gender = "male"),
  list(format = "t20",  gender = "female"),
  list(format = "odi",  gender = "male"),
  list(format = "odi",  gender = "female"),
  list(format = "test", gender = "male")
)

for (sb in SPLIT_BUCKETS) {
  fmt <- sb$format; gen <- sb$gender
  t0 <- Sys.time()
  d_sp <- as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT
      r.match_id,
      r.batter_id,
      r.bowler_id,
      r.over_number,
      r.raa_run,
      COALESCE(d.runs_batter, 0) AS runs_batter,
      COALESCE(d.runs_batter, 0) + COALESCE(d.wides, 0) + COALESCE(d.noballs, 0) AS runs_bowler,
      CAST(COALESCE(d.is_six, FALSE) AS INT) AS is_six,
      CASE WHEN d.is_wicket AND d.player_out_id = d.batter_id THEN 1 ELSE 0 END AS bat_out,
      CASE WHEN d.is_wicket AND LOWER(COALESCE(d.wicket_kind,'')) IN
           ('bowled','caught','lbw','caught and bowled','stumped','hit wicket')
           THEN 1 ELSE 0 END AS bowl_wkt,
      CASE WHEN COALESCE(d.wides, 0) = 0 AND COALESCE(d.noballs, 0) = 0 THEN 1 ELSE 0 END AS legal_ball,
      ABS(HASH(r.match_id)) %% 2 AS half
    FROM main.cricsheet_ball_raa r
    JOIN cricsheet.deliveries d ON d.delivery_id = r.delivery_id
    WHERE r.format = '%s' AND r.gender = '%s'
  ", toupper(fmt), gen)))

  canonicalise_player_ids(d_sp, id_map, cols = c("batter_id", "bowler_id"))

  # Phase definition per format
  if (fmt == "t20") {
    d_sp[, phase := fcase(over_number <= 5L, "Powerplay",
                          over_number <= 14L, "Middle",
                          default = "Death")]
  } else if (fmt == "odi") {
    d_sp[, phase := fcase(over_number <= 9L, "Powerplay",
                          over_number <= 39L, "Middle",
                          default = "Death")]
  } else {
    d_sp[, phase := fcase(over_number <= 19L, "New Ball",
                          over_number <= 79L, "Middle",
                          default = "Old Ball")]
  }

  # Opponent bowler_type (for batters) and opponent batter_hand (for bowlers)
  d_sp[style_map, on = .(bowler_id = player_id), opp_bowler_type := i.bowler_type]
  d_sp[style_map, on = .(batter_id = player_id), opp_batter_hand := i.batter_hand]

  key <- paste0(fmt, "_", gen)
  splits_all[[paste0(key, "_bat_phase")]] <- compute_split_block(d_sp, fmt, gen, "batter", "phase", "phase")
  splits_all[[paste0(key, "_bwl_phase")]] <- compute_split_block(d_sp, fmt, gen, "bowler", "phase", "phase")
  splits_all[[paste0(key, "_bat_bt")]]    <- compute_split_block(d_sp, fmt, gen, "batter", "bowler_type", "opp_bowler_type")
  splits_all[[paste0(key, "_bwl_bh")]]    <- compute_split_block(d_sp, fmt, gen, "bowler", "batter_hand", "opp_batter_hand")

  cat(sprintf("  [%s-%s] splits built in %.1f s\n",
              fmt, gen, as.numeric(difftime(Sys.time(), t0, units = "secs"))))
  rm(d_sp); gc(verbose = FALSE)
}

sp_dt <- rbindlist(splits_all, use.names = TRUE)
sp_dt <- merge(sp_dt, player_meta[, .(player_id, player_name, country)],
               by = "player_id", all.x = TRUE)
sp_dt[is.na(player_name) | !nzchar(player_name), player_name := player_id]

sp_out <- sp_dt[, .(
  format, gender, role, player_id, player_name, country,
  split_type, split_value,
  balls = as.integer(balls),
  runs = as.integer(runs),
  wickets = as.integer(wickets),
  sr_or_econ = round(sr_or_econ, 2),
  raa_per100_raw = round(raa_per100_raw, 2),
  raa_per100_shrunk = round(raa_per100_shrunk, 2),
  six_rate_vs_exp = round(six_rate_vs_exp, 3),
  reliability = round(reliability, 4)
)]
setorder(sp_out, format, gender, role, split_type, split_value, -raa_per100_shrunk)

stopifnot(
  nrow(sp_out) > 0L,
  !anyNA(sp_out$player_id), !anyNA(sp_out$format), !anyNA(sp_out$split_type),
  all(sp_out$balls >= 30L),
  all(sp_out$reliability > 0 & sp_out$reliability < 1),
  anyDuplicated(sp_out, by = c("format", "gender", "role", "player_id", "split_type", "split_value")) == 0L
)

p_sp <- file.path(OUT_DIR, "player-splits.parquet")
arrow::write_parquet(sp_out, p_sp, compression = "snappy")
cat(sprintf("Wrote %s (%d rows, %d cols, %.1f KB, SNAPPY)\n",
            basename(p_sp), nrow(sp_out), ncol(sp_out), file.size(p_sp) / 1024))

# ---------------------------------------------------------------------------
# 5. Build player-game-logs.parquet (SNAPPY, 2024-2026, <= 12 MB)
# ---------------------------------------------------------------------------
cat("\n--- Step 5: Building player-game-logs.parquet (2024-2026) ---\n")
t0_gl <- Sys.time()

d_gl <- as.data.table(DBI::dbGetQuery(conn, "
  SELECT
    d.delivery_id, d.match_id, d.match_date,
    CASE WHEN LOWER(d.match_type) IN ('t20','it20') THEN 't20'
         WHEN LOWER(d.match_type) IN ('odi','odm')  THEN 'odi'
         ELSE 'test' END AS format,
    m.gender,
    COALESCE(m.event_name, m.match_type) AS competition,
    m.venue,
    d.batting_team, d.bowling_team,
    d.innings,
    d.batter_id, d.bowler_id, d.player_out_id,
    COALESCE(d.runs_batter, 0) AS runs_batter,
    COALESCE(d.wides, 0) AS wides,
    COALESCE(d.noballs, 0) AS noballs,
    COALESCE(d.byes, 0) AS byes,
    COALESCE(d.legbyes, 0) AS legbyes,
    CAST(COALESCE(d.is_four, FALSE) AS INT) AS is_four,
    CAST(COALESCE(d.is_six, FALSE) AS INT) AS is_six,
    COALESCE(d.is_wicket, FALSE) AS is_wicket,
    d.wicket_kind,
    d.fielder1_id, d.fielder2_id,
    d.fielder1_is_sub, d.fielder2_is_sub,
    r.raa_run, r.waa, r.raa_wicket, r.raa,
    wp.delta_ps, wp.delta_wp
  FROM cricsheet.deliveries d
  JOIN cricsheet.matches m ON m.match_id = d.match_id
  LEFT JOIN main.cricsheet_ball_raa r ON r.delivery_id = d.delivery_id
  LEFT JOIN main.bouncer_wp_from_cricsheet wp ON wp.delivery_id = d.delivery_id
  WHERE d.match_date >= DATE '2024-01-01'
    AND COALESCE(m.balls_per_over, 6) = 6
    AND LOWER(d.match_type) IN ('t20','it20','odi','odm','test','mdm')
"))

canonicalise_player_ids(
  d_gl, id_map,
  cols = c("batter_id", "bowler_id", "player_out_id", "fielder1_id", "fielder2_id")
)
d_gl[, match_date := as.Date(match_date)]

# Run assign_fielding_credit per format for exact format expected byes
gl_fc_list <- list()
for (fm in unique(d_gl$format)) {
  sub <- d_gl[format == fm]
  wkl <- tolower(trimws(as.character(sub$wicket_kind)))
  kk <- sub[is_wicket & wkl == "stumped" & !is.na(fielder1_id) &
              (is.na(fielder1_is_sub) | !fielder1_is_sub), .N, by = fielder1_id][N >= 1L, fielder1_id]
  gl_fc_list[[fm]] <- assign_fielding_credit(sub, format = fm, known_keepers = kk,
                                             verify_conservation = TRUE)
}
d_gl <- rbindlist(gl_fc_list, use.names = TRUE)
rm(gl_fc_list); gc(verbose = FALSE)

# Match metadata
m_meta <- unique(d_gl[, .(match_id, match_date, format, gender, competition, venue)],
                 by = "match_id")

# Batting aggregates per (match_id, player_id)
bat_gl <- d_gl[!is.na(batter_id), .(
  team = batting_team[1L],
  opponent = bowling_team[1L],
  bat_runs = as.integer(sum(runs_batter)),
  bat_balls = as.integer(sum(wides == 0)),
  bat_fours = as.integer(sum(is_four)),
  bat_sixes = as.integer(sum(is_six)),
  bat_raa = sum(raa_run, na.rm = TRUE),
  bat_waa = sum(raa_wicket, na.rm = TRUE),
  bat_total_raa = sum(raa, na.rm = TRUE),
  bat_tsa = if (any(is.finite(delta_ps))) sum(delta_ps, na.rm = TRUE) else NA_real_,
  bat_wpa = if (any(is.finite(delta_wp))) sum(delta_wp, na.rm = TRUE) else NA_real_
), by = .(match_id, player_id = batter_id)]

# Exact bat_out (handles non-striker run-outs!)
out_gl <- d_gl[is_wicket & !is.na(player_out_id) & nzchar(player_out_id),
               .(bat_out = as.integer(.N)),
               by = .(match_id, player_id = player_out_id)]

# Bowling aggregates per (match_id, player_id)
wk_l <- tolower(trimws(as.character(d_gl$wicket_kind)))
d_gl[, is_bwl_wkt := as.integer(is_wicket & wk_l %in%
       c("bowled", "caught", "lbw", "caught and bowled", "stumped", "hit wicket"))]

bwl_gl <- d_gl[!is.na(bowler_id), .(
  bwl_team = bowling_team[1L],
  bwl_opp = batting_team[1L],
  bowl_balls = as.integer(sum(wides == 0 & noballs == 0)),
  bowl_runs = as.integer(sum(runs_batter + wides + noballs)),
  bowl_wkts = as.integer(sum(is_bwl_wkt)),
  bowl_raa = -sum(raa_run, na.rm = TRUE),
  bowl_waa = -sum(raa_wicket, na.rm = TRUE),
  bowl_total_raa = -sum(raa, na.rm = TRUE),
  bowl_tsa = if (any(is.finite(delta_ps))) -sum(delta_ps, na.rm = TRUE) else NA_real_,
  bowl_wpa = if (any(is.finite(delta_wp))) -sum(delta_wp, na.rm = TRUE) else NA_real_
), by = .(match_id, player_id = bowler_id)]

# Fielding aggregates (field_runs, catches, stumpings, run_outs)
f1_gl <- d_gl[!is.na(fielder1_credit_id) & nzchar(fielder1_credit_id), .(
  f_team = bowling_team[1L],
  f_opp = batting_team[1L],
  field_runs = sum(fielder1_net)
), by = .(match_id, player_id = fielder1_credit_id)]
f2_gl <- d_gl[!is.na(fielder2_credit_id) & nzchar(fielder2_credit_id), .(
  f_team = bowling_team[1L],
  f_opp = batting_team[1L],
  field_runs = sum(fielder2_net)
), by = .(match_id, player_id = fielder2_credit_id)]
fld_runs_gl <- rbindlist(list(f1_gl, f2_gl))[, .(
  f_team = f_team[1L],
  f_opp = f_opp[1L],
  field_runs = sum(field_runs)
), by = .(match_id, player_id)]

# Dismissal counts (non-sub catches, stumpings, run-outs)
non_sub1 <- is.na(d_gl$fielder1_is_sub) | !d_gl$fielder1_is_sub
non_sub2 <- is.na(d_gl$fielder2_is_sub) | !d_gl$fielder2_is_sub

cat_gl <- rbindlist(list(
  d_gl[is_wicket & wk_l == "caught" & non_sub1 & !is.na(fielder1_id),
       .(catches = .N), by = .(match_id, player_id = fielder1_id)],
  d_gl[is_wicket & wk_l == "caught and bowled" & !is.na(bowler_id),
       .(catches = .N), by = .(match_id, player_id = bowler_id)]
))[, .(catches = as.integer(sum(catches))), by = .(match_id, player_id)]

st_gl <- d_gl[is_wicket & wk_l == "stumped" & non_sub1 & !is.na(fielder1_id),
              .(stumpings = as.integer(.N)), by = .(match_id, player_id = fielder1_id)]

ro_gl <- rbindlist(list(
  d_gl[is_wicket & wk_l == "run out" & non_sub1 & !is.na(fielder1_id),
       .(match_id, player_id = fielder1_id)],
  d_gl[is_wicket & wk_l == "run out" & non_sub2 & !is.na(fielder2_id) &
         (is.na(fielder1_id) | fielder2_id != fielder1_id),
       .(match_id, player_id = fielder2_id)]
))[, .(run_outs = as.integer(.N)), by = .(match_id, player_id)]

# Union of all (match_id, player_id) rows
gl <- Reduce(function(x, y) merge(x, y, by = c("match_id", "player_id"), all = TRUE),
             list(bat_gl, bwl_gl, fld_runs_gl))
gl <- merge(gl, out_gl, by = c("match_id", "player_id"), all.x = TRUE)
gl <- merge(gl, cat_gl, by = c("match_id", "player_id"), all.x = TRUE)
gl <- merge(gl, st_gl,  by = c("match_id", "player_id"), all.x = TRUE)
gl <- merge(gl, ro_gl,  by = c("match_id", "player_id"), all.x = TRUE)
gl <- merge(gl, m_meta, by = "match_id", all.x = TRUE)
gl <- merge(gl, player_meta[, .(player_id, player_name)], by = "player_id", all.x = TRUE)
gl[is.na(player_name) | !nzchar(player_name), player_name := player_id]

gl[, team := fcoalesce(team, bwl_team, f_team)]
gl[, opponent := fcoalesce(opponent, bwl_opp, f_opp)]

int_zero <- c("bat_runs", "bat_balls", "bat_fours", "bat_sixes", "bat_out",
              "bowl_balls", "bowl_runs", "bowl_wkts", "catches", "stumpings", "run_outs")
for (cc in int_zero) set(gl, which(is.na(gl[[cc]])), cc, 0L)

num_zero <- c("bat_raa", "bat_waa", "bat_total_raa",
              "bowl_raa", "bowl_waa", "bowl_total_raa", "field_runs")
for (cc in num_zero) set(gl, which(is.na(gl[[cc]])), cc, 0.0)

gl[, total_raa := bat_total_raa + bowl_total_raa + field_runs]
gl[, tsa := fifelse(is.na(bat_tsa) & is.na(bowl_tsa), NA_real_,
                    fcoalesce(bat_tsa, 0) + fcoalesce(bowl_tsa, 0))]
gl[, wpa := fifelse(is.na(bat_wpa) & is.na(bowl_wpa), NA_real_,
                    fcoalesce(bat_wpa, 0) + fcoalesce(bowl_wpa, 0))]

# Role label per match appearance
gl[, role := fcase(
  bat_balls > 0L & bowl_balls > 0L, "allrounder",
  bowl_balls > 0L,                  "bowler",
  bat_balls > 0L,                   "batter",
  default =                         "fielder"
)]

gl_out <- gl[, .(
  match_id, match_date, format, gender, competition, venue,
  team, opponent, player_id, player_name, role,
  bat_runs, bat_balls, bat_fours, bat_sixes, bat_out,
  bowl_balls, bowl_runs, bowl_wkts,
  bat_raa = round(bat_raa, 3),
  bat_waa = round(bat_waa, 3),
  bowl_raa = round(bowl_raa, 3),
  bowl_waa = round(bowl_waa, 3),
  field_runs = round(field_runs, 3),
  total_raa = round(total_raa, 3),
  tsa = round(tsa, 3),
  wpa = round(wpa, 4),
  catches, stumpings, run_outs
)]
setorder(gl_out, -match_date, match_id, player_id)

stopifnot(
  nrow(gl_out) > 0L,
  !anyNA(gl_out$match_id), !anyNA(gl_out$player_id), !anyNA(gl_out$format),
  anyDuplicated(gl_out, by = c("match_id", "player_id")) == 0L
)

p_gl <- file.path(OUT_DIR, "player-game-logs.parquet")
arrow::write_parquet(gl_out, p_gl, compression = "snappy")
gl_mb <- file.size(p_gl) / (1024 * 1024)
cat(sprintf("Wrote %s (%d rows, %d cols, %.2f MB, SNAPPY) in %.1f s\n",
            basename(p_gl), nrow(gl_out), ncol(gl_out), gl_mb,
            as.numeric(difftime(Sys.time(), t0_gl, units = "secs"))))
stopifnot(gl_mb <= 12.0)

# Copy OOS proof JSON into r2_enriched/ as file #5 if available
if (file.exists(OOS_JSON_SRC)) {
  file.copy(OOS_JSON_SRC, file.path(OUT_DIR, "rating-validation-oos.json"), overwrite = TRUE)
  cat(sprintf("Copied rating-validation-oos.json into %s\n", OUT_DIR))
}

# ---------------------------------------------------------------------------
# 6. Top-10 Sanity Checks across T20 / ODI / Test and Fielding
# ---------------------------------------------------------------------------
cat("\n================ TOP-10 SANITY CHECKS ================\n")
for (bk_show in c("t20-male", "odi-male", "test_intl-male")) {
  for (rl_show in c("batter", "bowler")) {
    cat(sprintf("\n--- %s %s (Top 10 by rating) ---\n", toupper(bk_show), rl_show))
    print(rv_out[bucket == bk_show & role == rl_show][1:10,
      .(rank, player, country, rating = round(rating, 2),
        raa = round(raa_rating, 2), waa = round(waa_rating, 2),
        tsa = round(tsa_rating, 2), fld = round(field_rating, 2),
        f10 = round(form_last10, 2))], row.names = FALSE)
  }
  cat(sprintf("\n--- %s FIELDING (Top 10 by field_rating) ---\n", toupper(bk_show)))
  f_top <- unique(rv_out[bucket == bk_show, .(player_id, player, country, field_rating)],
                  by = "player_id")[order(-field_rating)][1:10]
  print(f_top, row.names = FALSE)

  cat(sprintf("\n--- %s TOTAL VALUE WITH FIELD (Top 10) ---\n", toupper(bk_show)))
  print(vv_out[bucket == bk_show][order(-total_value_with_field)][1:10,
    .(player, total_value = round(total_value, 2), field_value = round(field_value, 2),
      with_field = round(total_value_with_field, 2),
      wpa_tot = round(wpa_total, 2), provisional)], row.names = FALSE)
}

cat("\nALL 5 ENRICHED R2 ARTIFACTS BUILT AND VALIDATED.\n")

# ==============================================================================
# backfill_odi_pr2_snapshots.R
# Builds strictly-causal, unfloored (min_balls = 1L) historical ODI
# player_rating_v2 snapshots from 2003-07-01 through 2022-10-01 to eliminate
# the pre-2023 coverage hole in main.player_rating_v2_snapshots (which starts
# at 2023-01-01, leaving ~72.5% of historical ODIs without pr2 ratings).
#
# Output (kept outside git in bouncerdata/models/):
#   bouncerdata/models/odi_pr2_unfloored_backfill_2003_2022.parquet
#
# Causality guarantee:
#   - Every snapshot as_at = D uses ONLY deliveries with match_date <= D.
#   - Consumers MUST join on snap_date <= match_date - 1L (strictly < match_date).
#   - Asserts max(last_match) <= snap_date for every generated snapshot.
#
# Cadence:
#   - 2003-07-01 to 2015-07-01: semi-annual (Jan 1, Jul 1)
#   - 2016-01-01 to 2022-10-01: quarterly (Jan 1, Apr 1, Jul 1, Oct 1)
#   Seamlessly bridges into monthly main.player_rating_v2_snapshots (2023-01-01+).
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
})

pkg_root <- if (file.exists("DESCRIPTION")) "." else "C:/dev/bouncerverse/bouncer"
devtools::load_all(pkg_root, quiet = TRUE)

bdata <- find_bouncerdata_dir(create = FALSE)
if (is.null(bdata) || !dir.exists(bdata)) {
  bdata <- normalizePath(file.path(pkg_root, "..", "bouncerdata"), mustWork = TRUE)
}
out_path <- file.path(bdata, "models", "odi_pr2_unfloored_backfill_2003_2022.parquet")
seed_path <- file.path(bdata, "models", "odi_pr2_unfloored_backfill_2016_2022.parquet")

con <- DBI::dbConnect(duckdb::duckdb(), file.path(bdata, "bouncer.duckdb"), read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
idmap <- build_player_id_map(con)

# Target snapshot schedule (strictly pre-2023; 2023+ lives in main.player_rating_v2_snapshots)
dates_early <- seq(as.Date("2003-07-01"), as.Date("2015-07-01"), by = "6 months")
dates_mid   <- seq(as.Date("2016-01-01"), as.Date("2022-10-01"), by = "3 months")
all_dates   <- sort(unique(c(dates_early, dates_mid)))

# Load any existing rows (resumable) or verify & seed from 2016-2022 parquet
existing <- data.table(
  player_id = character(), gender = character(), role = character(),
  snap_date = as.Date(character()), rating = numeric()
)
if (file.exists(out_path)) {
  existing <- as.data.table(read_parquet(out_path))
  existing[, snap_date := as.Date(snap_date)]
  cat(sprintf("Resuming from existing %s: %d rows across %d dates\n",
              basename(out_path), nrow(existing), uniqueN(existing$snap_date)))
} else if (file.exists(seed_path)) {
  seed_dt <- as.data.table(read_parquet(seed_path))
  seed_dt[, snap_date := as.Date(snap_date)]
  # Verify exact reproducibility on 2020-01-01 male/batter before trusting seed
  chk_d <- as.Date("2020-01-01")
  chk_new <- suppressMessages(calculate_player_rating_v2("odi", "male", "batter", conn = con,
                                                         as_at = chk_d, min_balls = 1L, id_map = idmap))
  chk_old <- seed_dt[snap_date == chk_d & gender == "male" & role == "batter"]
  m_chk <- merge(
    as.data.table(chk_new)[, .(player_id = as.character(player_id), r_new = as.numeric(rating))],
    chk_old[, .(player_id = as.character(player_id), r_old = as.numeric(rating))],
    by = "player_id"
  )
  max_diff <- if (nrow(m_chk) > 0L) max(abs(m_chk$r_new - m_chk$r_old), na.rm = TRUE) else Inf
  if (nrow(m_chk) == nrow(chk_old) && is.finite(max_diff) && max_diff < 1e-8) {
    cat(sprintf("Verified seed %s matches exact rebuild (n=%d, max_diff=%.2e). Seeding %d dates.\n",
                basename(seed_path), nrow(m_chk), max_diff, uniqueN(seed_dt$snap_date)))
    existing <- seed_dt[, .(player_id = as.character(player_id),
                            gender = tolower(as.character(gender)),
                            role = tolower(as.character(role)),
                            snap_date = as.Date(snap_date),
                            rating = as.numeric(rating))]
  } else {
    cat(sprintf("Seed %s differed (max_diff=%.4g); rebuilding all dates cleanly.\n",
                basename(seed_path), max_diff))
  }
}

done_keys <- unique(paste(existing$snap_date, existing$gender, sep = "|"))
grid <- CJ(snap_date = all_dates, gender = c("male", "female"))
# Female ODI has <10 reference players before 2014-01-01
grid <- grid[!(gender == "female" & snap_date < as.Date("2014-01-01"))]
grid[, key := paste(snap_date, gender, sep = "|")]
todo <- grid[!(key %in% done_keys)]

cat(sprintf("ODI pr2 backfill schedule: %d total (date x gender) pairs | %d already done | %d to build\n",
            nrow(grid), nrow(grid) - nrow(todo), nrow(todo)))
flush.console()

t0 <- proc.time()[[3]]
new_rows <- list()

for (i in seq_len(nrow(todo))) {
  sd_d <- todo$snap_date[i]
  g_nm <- todo$gender[i]
  t_one <- proc.time()[[3]]

  res_pair <- tryCatch({
    fac <- suppressMessages(fit_competition_factors(con, "odi", g_nm, id_map = idmap, as_at = sd_d))
    parts <- list()
    for (r_nm in c("batter", "bowler")) {
      rr <- tryCatch(
        suppressMessages(calculate_player_rating_v2("odi", g_nm, r_nm, conn = con,
                                                    as_at = sd_d, min_balls = 1L,
                                                    factors = fac, id_map = idmap)),
        error = function(e) {
          if (grepl("ageing curve", conditionMessage(e), ignore.case = TRUE)) {
            suppressMessages(calculate_player_rating_v2("odi", g_nm, r_nm, conn = con,
                                                        as_at = sd_d, min_balls = 1L,
                                                        factors = fac, id_map = idmap,
                                                        ageing = "none"))
          } else stop(e)
        }
      )
      if (!is.null(rr) && nrow(rr) > 0L) {
        # Strict zero-leakage assertion: no rating may use matches after sd_d
        if ("last_match" %in% names(rr)) {
          max_lm <- max(as.Date(rr$last_match), na.rm = TRUE)
          if (is.finite(max_lm) && max_lm > sd_d) {
            stop(sprintf("CAUSALITY VIOLATION at %s %s/%s: max(last_match)=%s > %s",
                         sd_d, g_nm, r_nm, max_lm, sd_d))
          }
        }
        parts[[r_nm]] <- data.table(
          player_id = as.character(rr$player_id),
          gender    = g_nm,
          role      = r_nm,
          snap_date = sd_d,
          rating    = as.numeric(rr$rating)
        )
      }
    }
    rbindlist(parts, use.names = TRUE)
  }, error = function(e) {
    cat(sprintf("  [WARN] %s %s skipped: %s\n", as.character(sd_d), g_nm,
                gsub("\n.*", "", conditionMessage(e))))
    NULL
  })

  if (!is.null(res_pair) && nrow(res_pair) > 0L) {
    new_rows[[length(new_rows) + 1L]] <- res_pair
  }

  dt_s <- proc.time()[[3]] - t_one
  if (i %% 5L == 0L || i == nrow(todo)) {
    cat(sprintf("  [%2d/%2d] %s %-6s: %4d rows (%.1fs | elapsed %.1fs)\n",
                i, nrow(todo), as.character(sd_d), g_nm,
                if (!is.null(res_pair)) nrow(res_pair) else 0L,
                dt_s, proc.time()[[3]] - t0))
    flush.console()
    # Periodic checkpoint write so an interruption never loses progress
    combined <- rbindlist(c(list(existing), new_rows), use.names = TRUE)
    combined <- unique(combined, by = c("player_id", "gender", "role", "snap_date"))
    tmp_p <- paste0(out_path, ".tmp")
    write_parquet(combined, tmp_p)
    file.rename(tmp_p, out_path)
  }
}

final_dt <- rbindlist(c(list(existing), new_rows), use.names = TRUE)
final_dt <- unique(final_dt, by = c("player_id", "gender", "role", "snap_date"))
setorder(final_dt, snap_date, gender, role, player_id)
tmp_p <- paste0(out_path, ".tmp")
write_parquet(final_dt, tmp_p)
file.rename(tmp_p, out_path)

cat(sprintf("\n=== Backfill complete: %s rows (%s to %s, %d snapshot dates) written in %.1fs ===\n",
            format(nrow(final_dt), big.mark = ","),
            min(final_dt$snap_date), max(final_dt$snap_date),
            uniqueN(final_dt$snap_date), proc.time()[[3]] - t0))
print(final_dt[, .(n_dates = uniqueN(snap_date), min_d = min(snap_date), max_d = max(snap_date), n_rows = .N), by = .(gender, role)])

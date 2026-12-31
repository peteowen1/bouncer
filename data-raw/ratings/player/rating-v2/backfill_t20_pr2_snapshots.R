# ==============================================================================
# backfill_t20_pr2_snapshots.R
# Builds strictly-causal, unfloored (min_balls = 1L) historical T20
# player_rating_v2 snapshots from 2010-07-01 through 2022-10-01 to eliminate
# the pre-2023 coverage cliff in main.player_rating_v2_snapshots (which starts
# at 2023-01-01, leaving ~72% of <=2024 T20 training rows without pr2 ratings).
#
# Output (kept outside git in bouncerdata/models/):
#   bouncerdata/models/t20_pr2_unfloored_backfill_2010_2022.parquet
#
# Causality guarantee:
#   - Every snapshot as_at = D uses ONLY deliveries with match_date <= D.
#   - Consumers MUST join on snap_date <= match_date - 1L (strictly < match_date).
#   - Asserts max(last_match) <= snap_date for every generated snapshot.
#
# Cadence:
#   - 2010-07-01 to 2014-07-01: semi-annual (Jan 1, Jul 1; male only)
#   - 2015-01-01 to 2022-10-01: quarterly (Jan 1, Apr 1, Jul 1, Oct 1;
#     female starts 2016-01-01 once WBBL 2015 reference matches exist)
#   Seamlessly bridges into monthly main.player_rating_v2_snapshots (2023-01-01+).
#
# Optional flags:
#   --end-date 2026-10-01   Extend quarterly snapshots through 2026 (e.g. unified eval)
#   --out <path>            Explicit output parquet path
# ==============================================================================

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(arrow)
  library(data.table)
})

data.table::setDTthreads(4L)

args <- commandArgs(trailingOnly = TRUE)
get_flag <- function(flag, default = NULL) {
  idx <- which(args == flag)
  if (length(idx) == 0L || idx[1L] >= length(args)) return(default)
  args[idx[1L] + 1L]
}

pkg_root <- if (file.exists("DESCRIPTION")) "." else "C:/dev/bouncerverse/bouncer"
devtools::load_all(pkg_root, quiet = TRUE)

bdata <- find_bouncerdata_dir(create = FALSE)
if (is.null(bdata) || !dir.exists(bdata)) {
  bdata <- normalizePath(file.path(pkg_root, "..", "bouncerdata"), mustWork = TRUE)
}

end_date <- as.Date(get_flag("--end-date", "2022-10-01"))
out_path <- get_flag(
  "--out",
  file.path(bdata, "models", "t20_pr2_unfloored_backfill_2010_2022.parquet")
)
dir.create(dirname(out_path), recursive = TRUE, showWarnings = FALSE)

con <- DBI::dbConnect(duckdb::duckdb(), file.path(bdata, "bouncer.duckdb"), read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
idmap <- build_player_id_map(con)

# Target snapshot schedule
dates_early <- seq(as.Date("2010-07-01"), as.Date("2014-07-01"), by = "6 months")
dates_mid   <- seq(as.Date("2015-01-01"), end_date, by = "3 months")
all_dates   <- sort(unique(c(dates_early[dates_early <= end_date], dates_mid)))

# Load any existing rows (resumable)
existing <- data.table(
  player_id = character(), gender = character(), role = character(),
  snap_date = as.Date(character()), rating = numeric()
)
if (file.exists(out_path)) {
  existing <- as.data.table(read_parquet(out_path))
  existing[, `:=`(
    player_id = as.character(player_id),
    gender    = tolower(as.character(gender)),
    role      = tolower(as.character(role)),
    snap_date = as.Date(snap_date),
    rating    = as.numeric(rating)
  )]
  cat(sprintf("Resuming from existing %s: %d rows across %d dates\n",
              basename(out_path), nrow(existing), uniqueN(existing$snap_date)))
}

done_keys <- unique(paste(existing$snap_date, existing$gender, sep = "|"))
grid <- CJ(snap_date = all_dates, gender = c("male", "female"))
# Female T20 has no reference competitions before WBBL 2015 (Dec 2015)
grid <- grid[!(gender == "female" & snap_date < as.Date("2016-01-01"))]
grid[, key := paste(snap_date, gender, sep = "|")]
todo <- grid[!(key %in% done_keys)]

cat(sprintf("T20 pr2 backfill schedule: %d total (date x gender) pairs | %d already done | %d to build\n",
            nrow(grid), nrow(grid) - nrow(todo), nrow(todo)))
flush.console()

t0 <- proc.time()[[3]]
new_rows <- list()

for (i in seq_len(nrow(todo))) {
  sd_d <- todo$snap_date[i]
  g_nm <- todo$gender[i]
  t_one <- proc.time()[[3]]

  res_pair <- tryCatch({
    fac <- suppressMessages(fit_competition_factors(con, "t20", g_nm, id_map = idmap, as_at = sd_d))
    parts <- list()
    for (r_nm in c("batter", "bowler")) {
      rr <- tryCatch(
        suppressMessages(calculate_player_rating_v2("t20", g_nm, r_nm, conn = con,
                                                    as_at = sd_d, min_balls = 1L,
                                                    factors = fac, id_map = idmap)),
        error = function(e) {
          if (grepl("ageing curve|date of birth", conditionMessage(e), ignore.case = TRUE)) {
            suppressMessages(calculate_player_rating_v2("t20", g_nm, r_nm, conn = con,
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
    cat(sprintf("  [%2d/%2d] %s %-6s: %5d rows (%.1fs | elapsed %.1fs)\n",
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

cat(sprintf("\n=== T20 pr2 backfill complete: %s rows (%s to %s, %d snapshot dates) written to %s in %.1fs ===\n",
            format(nrow(final_dt), big.mark = ","),
            min(final_dt$snap_date), max(final_dt$snap_date),
            uniqueN(final_dt$snap_date), out_path, proc.time()[[3]] - t0))
print(final_dt[, .(n_dates = uniqueN(snap_date), min_d = min(snap_date), max_d = max(snap_date),
                   n_rows = .N, mean_r = round(mean(rating), 3), sd_r = round(sd(rating), 3)),
               by = .(gender, role)])

#!/usr/bin/env Rscript
# T-15m Post-Toss & Confirmed-XI Re-Pricer Runner
#
# Usage:
#   Rscript data-raw/models/pre-match/run_post_toss_update.R \
#     --preds path/to/pre_preds.parquet \
#     --live-dir path/to/live_toss_json_dir \
#     --out path/to/post_toss_preds.parquet
#
# Reads pre-match predictions plus any Cricinfo (__NEXT_DATA__ .json/.html) or
# Fox Sports (*_details.json + *_players.json) files in --live-dir, runs
# update_predictions_post_toss(), and writes the re-priced parquet.

suppressPackageStartupMessages({
  library(arrow)
  library(jsonlite)
  library(cli)
})

if (file.exists("DESCRIPTION")) {
  devtools::load_all(".", quiet = TRUE)
} else {
  library(bouncer)
}

args <- commandArgs(trailingOnly = TRUE)
get_arg <- function(flag, default = NULL) {
  idx <- which(args == flag)
  if (length(idx) == 0L || idx[1] >= length(args)) return(default)
  args[idx[1] + 1L]
}

preds_path <- get_arg("--preds")
live_dir <- get_arg("--live-dir")
out_path <- get_arg("--out")
ratings_path <- get_arg("--ratings", NULL)
venue_path <- get_arg("--venues", NULL)

if (is.null(preds_path) || is.null(live_dir) || is.null(out_path)) {
  cli_abort("Required args: --preds <parquet> --live-dir <dir> --out <parquet>")
}

pre_preds <- arrow::read_parquet(preds_path)
live_files <- list.files(live_dir, pattern = "\\.(json|html)$", full.names = TRUE)
live_records <- list()

for (f in live_files) {
  bn <- basename(f)
  if (grepl("_players\\.json$", bn)) next
  tryCatch({
    if (grepl("_details\\.json$", bn)) {
      mid <- sub("_details\\.json$", "", bn)
      det <- jsonlite::fromJSON(f, simplifyVector = FALSE)
      pl_f <- file.path(live_dir, paste0(mid, "_players.json"))
      pl <- if (file.exists(pl_f)) jsonlite::fromJSON(pl_f, simplifyVector = FALSE) else NULL
      live_records[[length(live_records) + 1L]] <- parse_fox_live_toss(det, pl, match_id = mid)
    } else {
      raw_txt <- paste(readLines(f, warn = FALSE), collapse = "\n")
      live_records[[length(live_records) + 1L]] <- parse_cricinfo_live_toss(raw_txt)
    }
  }, error = function(e) {
    cli_alert_warning("Skipping {bn}: {e$message}")
  })
}

player_ratings <- if (!is.null(ratings_path) && file.exists(ratings_path)) arrow::read_parquet(ratings_path) else NULL
venue_stats <- if (!is.null(venue_path) && file.exists(venue_path)) arrow::read_parquet(venue_path) else NULL

updated <- update_predictions_post_toss(
  pre_preds = pre_preds,
  live_info = live_records,
  player_ratings = player_ratings,
  venue_stats = venue_stats
)

arrow::write_parquet(updated, out_path)
cli_alert_success(
  "Re-priced {nrow(updated)} matches ({sum(updated$toss_applied)} toss applied, {sum(updated$xi_confirmed)} XIs confirmed) -> {out_path}"
)

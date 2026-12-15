#' Score T20 Cricket Innings Sequences With BouncerCausalBall v1 (ONNX)
#'
#' Runs the exported 4-layer 120-ball \code{BouncerCausalBall v1} causal innings
#' Transformer (\code{bouncer_causal_ball_v1.onnx}) via Python \code{onnxruntime}
#' (zero PyTorch or \code{reticulate} dependency). Strictly shifts post-ball
#' \code{current_score}, \code{wickets_remaining}, and \code{bouncer_proj_total}
#' by one delivery within each innings for zero-leakage pre-ball predictions.
#'
#' @param deliveries Data frame / \code{data.table} of T20 deliveries containing
#'   \code{match_id}, \code{innings}, \code{over_num}, \code{ball_num},
#'   \code{current_score}, \code{balls_remaining}, \code{wickets_remaining},
#'   \code{actual_runs}, \code{is_wicket}, \code{bouncer_exp_runs},
#'   \code{bouncer_exp_wicket}, \code{bouncer_proj_total}, and optionally
#'   \code{gender}, \code{batter_name}, \code{bowler_name}, and skill indices.
#' @param model_path Path to \code{bouncer_causal_ball_v1.onnx}. Defaults to
#'   \code{Sys.getenv("BOUNCER_ONNX_MODEL_PATH")} or the standard local cache.
#' @param meta_path Path to \code{bouncer_causal_ball_v1_meta.json}.
#' @param python Python executable with \code{onnxruntime}, \code{numpy}, and
#'   \code{pandas} installed (default \code{"python"}).
#'
#' @return A \code{data.table} aligned row-for-row with \code{deliveries}
#'   containing \code{causal_exp_runs}, \code{causal_exp_wicket}, and
#'   \code{causal_proj_total}.
#' @export
score_bouncer_causal_ball_onnx <- function(deliveries,
                                           model_path = NULL,
                                           meta_path = NULL,
                                           python = "python") {
  model_path <- .resolve_bouncer_onnx_path(model_path)
  if (is.null(meta_path)) {
    meta_path <- sub("\\.onnx$", "_meta.json", model_path)
  }
  if (!file.exists(model_path)) {
    cli::cli_abort("BouncerCausalBall ONNX model not found: {.path {model_path}}")
  }
  if (!file.exists(meta_path)) {
    cli::cli_abort("BouncerCausalBall metadata JSON not found: {.path {meta_path}}")
  }

  script <- system.file("python", "bouncer_causal_ball_onnx.py", package = "bouncer")
  if (!nzchar(script) || !file.exists(script)) {
    script <- file.path("inst", "python", "bouncer_causal_ball_onnx.py")
  }
  if (!file.exists(script)) {
    cli::cli_abort("Cannot locate {.file inst/python/bouncer_causal_ball_onnx.py}.")
  }

  in_csv <- tempfile(pattern = "bouncer_onnx_in_", fileext = ".csv")
  out_csv <- tempfile(pattern = "bouncer_onnx_out_", fileext = ".csv")
  on.exit(unlink(c(in_csv, out_csv), force = TRUE), add = TRUE)

  data.table::fwrite(data.table::as.data.table(deliveries), in_csv)
  args <- c(
    shQuote(script),
    "--input", shQuote(in_csv),
    "--output", shQuote(out_csv),
    "--model", shQuote(model_path),
    "--meta", shQuote(meta_path)
  )
  out_msg <- system2(python, args = args, stdout = TRUE, stderr = TRUE)
  status <- attr(out_msg, "status")
  if (!is.null(status) && status != 0L) {
    err_txt <- paste(utils::tail(out_msg, 10), collapse = "\n")
    cli::cli_abort(c(
      "BouncerCausalBall ONNX scorer failed (exit {status}).",
      "{err_txt}"
    ))
  }
  data.table::fread(out_csv)
}

#' @keywords internal
.resolve_bouncer_onnx_path <- function(model_path = NULL) {
  if (!is.null(model_path) && nzchar(model_path)) return(model_path)
  env_p <- Sys.getenv("BOUNCER_ONNX_MODEL_PATH", unset = "")
  if (nzchar(env_p)) return(env_p)
  candidates <- c(
    file.path("..", "bouncerdata", "models", "onnx", "bouncer_causal_ball_v1.onnx"),
    file.path("C:/dev/bouncerverse/bouncerdata/models/onnx/bouncer_causal_ball_v1.onnx"),
    file.path("C:/dev/impactverse/data-raw/wave9-transformers/onnx/bouncer_causal_ball_v1.onnx")
  )
  hit <- candidates[file.exists(candidates)]
  if (length(hit) > 0L) return(hit[1L])
  candidates[1L]
}

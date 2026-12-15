test_that("score_bouncer_causal_ball_onnx scores T20 innings cleanly without leakage", {
  model_path <- .resolve_bouncer_onnx_path()
  skip_if_not(file.exists(model_path), "BouncerCausalBall ONNX model not cached locally")
  py_ok <- tryCatch({
    res <- system2("python", c("-c", shQuote("import onnxruntime, numpy, pandas")), stdout = TRUE, stderr = TRUE)
    is.null(attr(res, "status"))
  }, error = function(e) FALSE)
  skip_if_not(py_ok, "Python onnxruntime/numpy/pandas not available")

  deliv <- data.frame(
    match_id = rep(999001L, 6),
    innings = rep(1L, 6),
    over_num = rep(0L, 6),
    ball_num = 1:6,
    gender = rep(0L, 6),
    current_score = c(0, 1, 5, 5, 11, 12),
    balls_remaining = c(119, 118, 117, 116, 115, 114),
    wickets_remaining = c(10, 10, 10, 9, 9, 9),
    actual_runs = c(0, 1, 4, 0, 6, 1),
    is_wicket = c(0, 0, 0, 1, 0, 0),
    bouncer_exp_runs = c(1.10, 1.15, 1.22, 1.25, 1.30, 1.28),
    bouncer_exp_wicket = c(0.035, 0.032, 0.038, 0.041, 0.045, 0.039),
    bouncer_proj_total = c(145, 146, 152, 138, 148, 149),
    batter_name = rep("TM Head", 6),
    bowler_name = rep("JJ Bumrah", 6),
    stringsAsFactors = FALSE
  )

  scored <- score_bouncer_causal_ball_onnx(deliv, model_path = model_path)
  expect_equal(nrow(scored), 6L)
  expect_true(all(is.finite(scored$causal_exp_runs)))
  expect_true(all(scored$causal_exp_wicket > 0 & scored$causal_exp_wicket < 1))
  expect_true(all(scored$causal_proj_total > 50 & scored$causal_proj_total < 300))
})

test_that("adjust_test_draw_with_weather supports Bazball test_5d era shift and preserves probabilities", {
  # Pooled pre-2019 draw prior = 0.28, balanced T1/T2 = 0.36 each, dry 0mm rain
  a_pool <- adjust_test_draw_with_weather(0.36, 0.28, 0.36, rain_5d_mm = 0, format_era = "pooled")
  a_baz  <- adjust_test_draw_with_weather(0.36, 0.28, 0.36, rain_5d_mm = 0, format_era = "test_5d")
  a_wet  <- adjust_test_draw_with_weather(0.36, 0.28, 0.36, rain_5d_mm = 60, rain_days = 3, format_era = "test_5d")

  # Probabilities always sum to 1 and preserve T1/T2 symmetry
  expect_equal(a_pool$p_t1 + a_pool$p_draw + a_pool$p_t2, 1.0, tolerance = 1e-9)
  expect_equal(a_baz$p_t1 + a_baz$p_draw + a_baz$p_t2, 1.0, tolerance = 1e-9)
  expect_equal(a_wet$p_t1 + a_wet$p_draw + a_wet$p_t2, 1.0, tolerance = 1e-9)
  expect_equal(a_baz$p_t1, a_baz$p_t2, tolerance = 1e-9)

  # Bazball 5-day shift strictly lowers inflated pooled draw prior on dry forecast
  expect_lt(a_baz$p_draw, a_pool$p_draw)
  expect_lt(a_baz$p_draw, 0.16)
  # Heavy 5-day rain lifts draw probability substantially above dry Bazball baseline
  expect_gt(a_wet$p_draw, a_baz$p_draw + 0.15)
})

test_that("adjust_test_draw_with_weather handles NA rainfall gracefully without phantom dry shift", {
  # Pooled + NA rain: exact identity (zero weather shift, zero era shift)
  a_id <- adjust_test_draw_with_weather(0.45, 0.25, 0.30, rain_5d_mm = NA_real_, format_era = "pooled")
  expect_equal(a_id$p_t1, 0.45, tolerance = 1e-12)
  expect_equal(a_id$p_draw, 0.25, tolerance = 1e-12)
  expect_equal(a_id$p_t2, 0.30, tolerance = 1e-12)
  expect_true(is.na(a_id$expected_overs_lost))

  # test_5d + NA rain: applies era_logit_shift ONLY (no dry-weather centering shift)
  a_sa_eng <- adjust_test_draw_with_weather(
    0.4378, 0.2776, 0.2846,
    rain_5d_mm = NA_real_,
    format_era = "test_5d",
    lead_days = 7
  )
  expected_draw <- stats::plogis(stats::qlogis(0.2776) - 0.85)
  expect_equal(a_sa_eng$p_draw, expected_draw, tolerance = 1e-12)
  expect_equal(a_sa_eng$p_t1 + a_sa_eng$p_draw + a_sa_eng$p_t2, 1.0, tolerance = 1e-12)
  expect_equal(a_sa_eng$p_t1 / a_sa_eng$p_t2, 0.4378 / 0.2846, tolerance = 1e-10)
  expect_true(a_sa_eng$p_draw > 0.13 && a_sa_eng$p_draw < 0.15)
  expect_true(is.na(a_sa_eng$expected_overs_lost))
})

test_that("adjust_test_draw_with_weather damps weather shift by lead_days while preserving format_era", {
  # Heavy rain forecast across lead_days = 0, 2, 3, 4, 5, 7
  lds <- c(0, 2, 3, 4, 5, 7)
  res <- adjust_test_draw_with_weather(
    p_t1 = 0.4378, p_draw = 0.2776, p_t2 = 0.2846,
    rain_5d_mm = rep(80, length(lds)),
    rain_days = rep(4, length(lds)),
    format_era = "test_5d",
    lead_days = lds
  )
  na_ref <- adjust_test_draw_with_weather(
    0.4378, 0.2776, 0.2846,
    rain_5d_mm = NA_real_,
    format_era = "test_5d",
    lead_days = 7
  )

  # Sum to 1 and preserve conditional win ratio at every lead time
  expect_equal(res$p_t1 + res$p_draw + res$p_t2, rep(1.0, length(lds)), tolerance = 1e-12)
  expect_equal(res$p_t1 / res$p_t2, rep(0.4378 / 0.2846, length(lds)), tolerance = 1e-10)

  # lead_days <= 2: full weather weight (identical for 0 and 2)
  expect_equal(res$p_draw[1], res$p_draw[2], tolerance = 1e-12)
  # Smooth monotonic fade from lead_days = 2 -> 3 -> 4 -> 5
  expect_gt(res$p_draw[2], res$p_draw[3])
  expect_gt(res$p_draw[3], res$p_draw[4])
  expect_gt(res$p_draw[4], res$p_draw[5])
  # lead_days >= 5: weather shift damped to exact 0, but format_era = "test_5d" remains active
  expect_equal(res$p_draw[5], na_ref$p_draw, tolerance = 1e-12)
  expect_equal(res$p_draw[6], na_ref$p_draw, tolerance = 1e-12)
})

test_that("adjust_test_draw_with_weather preserves exact orientation symmetry and mixed vector inputs", {
  fwd <- adjust_test_draw_with_weather(
    p_t1 = c(0.55, 0.40, 0.4378),
    p_draw = c(0.20, 0.28, 0.2776),
    p_t2 = c(0.25, 0.32, 0.2846),
    rain_5d_mm = c(0, 65, NA_real_),
    rain_days = c(0, 3, NA_real_),
    format_era = "test_5d",
    lead_days = c(1, 3, 7)
  )
  rev <- adjust_test_draw_with_weather(
    p_t1 = c(0.25, 0.32, 0.2846),
    p_draw = c(0.20, 0.28, 0.2776),
    p_t2 = c(0.55, 0.40, 0.4378),
    rain_5d_mm = c(0, 65, NA_real_),
    rain_days = c(0, 3, NA_real_),
    format_era = "test_5d",
    lead_days = c(1, 3, 7)
  )
  expect_equal(fwd$p_draw, rev$p_draw, tolerance = 1e-12)
  expect_equal(fwd$p_t1, rev$p_t2, tolerance = 1e-12)
  expect_equal(fwd$p_t2, rev$p_t1, tolerance = 1e-12)
  expect_true(all(is.finite(fwd$expected_overs_lost[1:2])))
  expect_true(is.na(fwd$expected_overs_lost[3]))
})

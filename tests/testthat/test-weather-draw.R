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

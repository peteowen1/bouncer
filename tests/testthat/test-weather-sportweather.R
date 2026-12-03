test_that("bouncer geocode_venue resolves canonical cricket venues via sportweather offline", {
  skip_if_not_installed("sportweather")
  g <- bouncer:::geocode_venue("Wankhede", max_retries = 1)
  expect_equal(g$lat, 18.9388, tolerance = 1e-4)
  expect_equal(g$lon, 72.8258, tolerance = 1e-4)
})

test_that("add_sportweather_cricket_features computes altitude carry, dew/swing, and Test overs lost", {
  skip_if_not_installed("sportweather")
  df <- data.frame(
    venue = c("The Wanderers Stadium", "Wankhede Stadium", "Lord's"),
    match_type = c("t20", "t20", "test"),
    temp_avg = c(24, 28, 17),
    humidity_avg = c(45, 90, 82),
    cloud_cover = c(20, 40, 85),
    precipitation_total = c(0, 0, 55),
    rain_days = c(0, 0, 3),
    stringsAsFactors = FALSE
  )
  out <- add_sportweather_cricket_features(df)

  # High-altitude Johannesburg (~1753m) has noticeably higher aerodynamic carry than sea-level Mumbai
  expect_gt(out$carry_index[1], out$carry_index[2] + 0.15)
  # High-humidity Mumbai has much higher evening dew index than dry Johannesburg
  expect_gt(out$dew_index[2], out$dew_index[1])
  # Test match rain pressure only applies to Test format
  expect_equal(out$expected_overs_lost[1:2], c(0, 0))
  expect_gt(out$expected_overs_lost[3], 100)
  expect_gt(out$rain_draw_index[3], 0.4)
})

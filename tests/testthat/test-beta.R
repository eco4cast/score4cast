test_that("beta forecasts are scored with both shape parameters", {
  # Both shapes used to be passed as `shape1`, which made scoringRules fail and the
  # score silently NA.
  y <- 0.3
  parameter <- c("shape1", "shape2")
  prediction <- c(2, 5)
  crps <- generic_crps("beta", parameter, prediction, y)
  logs <- generic_logs("beta", parameter, prediction, y)
  expect_false(is.na(crps))
  expect_false(is.na(logs))
  expect_equal(unname(crps), scoringRules::crps_beta(y, shape1 = 2, shape2 = 5))
  expect_equal(unname(logs), scoringRules::logs_beta(y, shape1 = 2, shape2 = 5))
  # The order of the rows must not matter: parameters are found by name.
  expect_equal(unname(generic_crps("beta", rev(parameter), rev(prediction), y)), unname(crps))
})

test_that("crps_logs_score() scores a beta forecast", {
  forecast <- data.frame(
    model_id = "m", reference_datetime = as.POSIXct("2024-03-01", tz = "UTC"),
    site_id = "a", datetime = as.POSIXct("2024-03-02", tz = "UTC"), variable = "v",
    family = "beta", parameter = c("shape1", "shape2"), prediction = c(2, 5)
  )
  target <- data.frame(datetime = as.POSIXct("2024-03-02", tz = "UTC"), site_id = "a",
                       variable = "v", observation = 0.3)
  scores <- crps_logs_score(forecast, target)
  expect_equal(unname(scores$crps), scoringRules::crps_beta(0.3, shape1 = 2, shape2 = 5))
  expect_equal(unname(scores$logs), scoringRules::logs_beta(0.3, shape1 = 2, shape2 = 5))
})

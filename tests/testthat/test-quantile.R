hub_levels <- c(0.01, 0.025, seq(0.05, 0.95, by = 0.05), 0.975, 0.99)

quantile_forecast <- function(levels, values, site = "a", datetime = "2024-03-02") {
  data.frame(
    model_id = "m", reference_datetime = as.POSIXct("2024-03-01", tz = "UTC"),
    site_id = site, datetime = as.POSIXct(datetime, tz = "UTC"), variable = "v",
    family = "quantile", parameter = as.character(levels), prediction = values
  )
}

test_that("crps_quantile() is the weighted sum of quantile scores", {
  levels <- c(0.1, 0.5, 0.9)
  values <- c(1, 2, 4)
  y <- 3
  # Each level's share of [0, 1]: 0 to 0.3, 0.3 to 0.7, 0.7 to 1.
  pinball <- ((y < values) - levels) * (values - y)
  expect_equal(crps_quantile(y, levels, values), 2 * sum(c(0.3, 0.4, 0.3) * pinball))
  # The order of the rows and text levels do not matter.
  expect_equal(crps_quantile(y, as.character(rev(levels)), rev(values)),
               crps_quantile(y, levels, values))
  # Twice scoringRules' quantile scores (the pinball loss), weighted.
  expect_equal(crps_quantile(y, levels, values),
               2 * sum(c(0.3, 0.4, 0.3) * mapply(scoringRules::qs_quantiles, x = values, alpha = levels,
                                             MoreArgs = list(y = y))))
})

test_that("crps_quantile() approaches the exact CRPS with dense levels", {
  set.seed(1)
  y <- rnorm(500, 20, 1.2)
  exact <- mean(scoringRules::crps_norm(y, 20, 1))
  approx <- mean(vapply(y, crps_quantile, numeric(1), levels = hub_levels,
                        values = stats::qnorm(hub_levels, 20, 1)))
  expect_lt(abs(approx / exact - 1), 0.005)
  dense <- seq(0.001, 0.999, by = 0.001)
  approx <- mean(vapply(y, crps_quantile, numeric(1), levels = dense,
                        values = stats::qnorm(dense, 20, 1)))
  expect_lt(abs(approx / exact - 1), 0.0005)
})

test_that("invalid quantile forecasts score NA", {
  expect_true(is.na(crps_quantile(1, 0.5, 1)))                       # one level
  expect_true(is.na(crps_quantile(1, c(0, 0.5), c(0, 1))))           # level 0
  expect_true(is.na(crps_quantile(1, c(0.5, 1), c(0, 1))))           # level 1
  expect_true(is.na(crps_quantile(1, c(0.5, 0.5), c(0, 1))))         # a level twice
  expect_true(is.na(crps_quantile(1, c("0.1", "mu"), c(0, 1))))      # not a number
  expect_true(is.na(crps_quantile(1, c(0.1, 0.9), c(2, 1))))         # values decrease
  expect_true(is.na(crps_quantile(NA, c(0.1, 0.9), c(1, 2))))        # no observation
  expect_true(all(is.na(quantile_summary(c(0.1, 0.9), c(2, 1)))))
  # Equal values at neighbouring levels are allowed (a point mass).
  expect_false(is.na(crps_quantile(1, c(0.1, 0.5, 0.9), c(1, 1, 2))))
})

test_that("quantile summaries match the distribution the quantiles come from", {
  # A normal: the normal tails make the moments exact; the interpolation between levels
  # is close.
  s <- quantile_summary(hub_levels, stats::qnorm(hub_levels, 20, 1))
  expect_equal(s[["median"]], 20)
  expect_equal(s[["quantile02.5"]], stats::qnorm(0.025, 20, 1))
  expect_equal(s[["quantile97.5"]], stats::qnorm(0.975, 20, 1))
  expect_equal(s[["quantile10"]], stats::qnorm(0.05, 20, 1))     # ends of the 90% interval,
  expect_equal(s[["quantile90"]], stats::qnorm(0.95, 20, 1))     # as for the other families
  expect_equal(s[["mean"]], 20, tolerance = 1e-6)
  expect_equal(s[["sd"]], 1, tolerance = 0.01)
  # A skewed distribution: the mean is above the median, as it should be.
  s <- quantile_summary(hub_levels, stats::qlnorm(hub_levels, 0, 0.5))
  expect_equal(s[["median"]], 1)
  expect_equal(s[["mean"]], exp(0.125), tolerance = 0.01)
  expect_equal(s[["sd"]], sqrt((exp(0.25) - 1) * exp(0.25)), tolerance = 0.03)
  # A level between submitted ones is interpolated; the median need not be submitted.
  s <- quantile_summary(c(0.25, 0.75), c(1, 3))
  expect_equal(s[["median"]], 2)
})

test_that("quantile moments are exact for the reconstructed quantile function", {
  levels <- c(0.05, 0.3, 0.5, 0.8, 0.95)
  values <- c(2, 4, 5, 7, 11)
  p <- quantile_points(levels, values)
  grid <- (seq_len(2e5) - 0.5) / 2e5
  q <- quantile_at(p, grid)
  s <- quantile_summary(levels, values)
  expect_equal(s[["mean"]], mean(q), tolerance = 1e-4)
  expect_equal(s[["sd"]], sqrt(mean(q^2) - mean(q)^2), tolerance = 1e-3)
  # Large values with a small spread lose no precision.
  s2 <- quantile_summary(levels, values + 1e7)
  expect_equal(s2[["mean"]] - 1e7, s[["mean"]], tolerance = 1e-6)
  expect_equal(s2[["sd"]], s[["sd"]], tolerance = 1e-6)
})

test_that("crps_logs_score() scores and summarises quantile forecasts", {
  values <- stats::qnorm(hub_levels, 20, 1)
  forecast <- quantile_forecast(hub_levels, values)
  target <- data.frame(datetime = as.POSIXct("2024-03-02", tz = "UTC"), site_id = "a",
                       variable = "v", observation = 20.4)
  scores <- crps_logs_score(forecast, target)
  expect_equal(nrow(scores), 1)
  expect_equal(scores$crps, crps_quantile(20.4, hub_levels, values))
  expect_true(is.na(scores$logs))
  expect_equal(scores$median, 20)
  expect_equal(scores$mean, 20, tolerance = 1e-6)
  expect_equal(scores$quantile97.5, stats::qnorm(0.975, 20, 1))
})

test_that("quantile and other families are scored together", {
  values <- stats::qnorm(hub_levels, 20, 1)
  forecast <- rbind(
    quantile_forecast(hub_levels, values),
    data.frame(model_id = "m", reference_datetime = as.POSIXct("2024-03-01", tz = "UTC"),
               site_id = "b", datetime = as.POSIXct("2024-03-02", tz = "UTC"), variable = "v",
               family = "normal", parameter = c("mu", "sigma"), prediction = c(20, 1)))
  target <- data.frame(datetime = as.POSIXct("2024-03-02", tz = "UTC"), site_id = c("a", "b"),
                       variable = "v", observation = 20.4)
  scores <- crps_logs_score(forecast, target)
  expect_equal(nrow(scores), 2)
  normal <- scores[scores$family == "normal", ]
  quantile <- scores[scores$family == "quantile", ]
  expect_equal(unname(normal$crps), scoringRules::crps_norm(20.4, 20, 1))
  expect_equal(unname(normal$logs), scoringRules::logs_norm(20.4, 20, 1))
  expect_equal(normal$mean, 20)
  # The two describe the same distribution, so their scores and summaries are close.
  expect_equal(unname(quantile$crps), unname(normal$crps), tolerance = 0.01)
  expect_equal(quantile$sd, normal$sd, tolerance = 0.01)
  # Without summaries too.
  plain <- crps_logs_score(forecast, target, include_summaries = FALSE)
  expect_equal(sort(plain$crps), sort(scores$crps))
})

test_that("summarize_forecast() summarises quantile forecasts", {
  forecast <- rbind(quantile_forecast(hub_levels, stats::qnorm(hub_levels, 20, 1)),
                    quantile_forecast(hub_levels, stats::qnorm(hub_levels, 10, 2), site = "b"))
  summaries <- summarize_forecast(forecast)
  expect_equal(nrow(summaries), 2)
  expect_equal(summaries$median[summaries$site_id == "b"], 10)
  expect_equal(summaries$sd[summaries$site_id == "b"], 2, tolerance = 0.01)
  # Mixed with an ensemble.
  ensemble <- data.frame(model_id = "m", reference_datetime = as.POSIXct("2024-03-01", tz = "UTC"),
                         site_id = "c", datetime = as.POSIXct("2024-03-02", tz = "UTC"),
                         variable = "v", family = "ensemble", parameter = as.character(1:5),
                         prediction = c(1, 2, 3, 4, 5))
  summaries <- summarize_forecast(rbind(forecast, ensemble))
  expect_equal(nrow(summaries), 3)
  expect_equal(summaries$mean[summaries$site_id == "c"], 3)
})

test_that("a quantile forecast is not turned into a distributional object", {
  dist <- infer_dist("quantile", c("0.1", "0.5", "0.9"), c(1, 2, 3))
  expect_true(is.na(mean(dist)))
})

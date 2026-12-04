## Forecasts given as quantiles: `family = "quantile"`, `parameter` the level as text in (0, 1)
## (e.g. "0.025", "0.5"), `prediction` the value at that level. One row per level.
##
## CRPS. The CRPS is twice the quantile (pinball) score integrated over all levels,
##   CRPS(F, y) = 2 * integral_0^1 QS_tau(F^-1(tau), y) d tau,
##   QS_tau(q, y) = (1{y < q} - tau) (q - y)
## (Laio and Tamea 2007, Hydrol. Earth Syst. Sci. 11:1267-1277; Gneiting and Ranjan 2011,
## J. Bus. Econ. Stat. 29:411-422). With a finite set of levels, the integral becomes a weighted
## sum of the quantile scores at the submitted levels, each level weighted by its share of [0, 1]
## (from the midpoint to its lower neighbour to the midpoint to its upper one, the outer levels
## out to 0 and 1). A sum of quantile scores with positive weights is a proper score, so the
## forecaster's best submission is the true quantiles; the closer and wider the levels, the
## closer it is to the CRPS (within 0.25% for 21 or 23 levels from 0.01 to 0.99; about +5% for
## 0.1 to 0.9 by 0.1; about -10% for five levels). This is the discretisation used by the
## weighted interval score (Bracher et al. 2021, PLoS Comput. Biol. 17:e1008618).
##
## Log score. A set of quantiles has no density, so the log score is NA.
##
## Summaries. The forecast's distribution is taken as the quantile function that is linear in the
## level between submitted levels, with a normal tail beyond each outer level (the normal through
## the two outermost levels on that side). The median and the 2.5, 5, 95 and 97.5% quantiles are
## read from it (exact when submitted), and the mean and standard deviation are its exact moments.
##
## Invalid forecasts (a level that is not a number in (0, 1), a level given twice, values that
## decrease as the level increases, or fewer than two levels) are scored and summarised as NA.

#' The levels of a quantile forecast, sorted, with their values; NULL if invalid
#' @noRd
quantile_points <- function(parameter, prediction) {
  levels <- suppressWarnings(as.numeric(as.character(parameter)))
  values <- as.numeric(prediction)
  if (length(levels) < 2 || anyNA(levels) || anyNA(values) ||
      any(levels <= 0 | levels >= 1) || anyDuplicated(levels)) {
    return(NULL)
  }
  o <- order(levels)
  levels <- levels[o]
  values <- values[o]
  if (any(diff(values) < 0)) return(NULL)
  list(levels = levels, values = values)
}

#' CRPS of a forecast given as quantiles
#'
#' The quantile (pinball) scores at the submitted levels, each weighted by the
#' level's share of \[0, 1\], times two: the discretisation of the CRPS as the
#' integral of the quantile score over all levels (Laio and Tamea 2007; Gneiting
#' and Ranjan 2011). Proper; approaches the CRPS as the levels get closer and
#' wider.
#'
#' @param y The observation.
#' @param levels Quantile levels in (0, 1), as numbers or text.
#' @param values The forecast's value at each level.
#' @return The score, or NA for a missing observation or an invalid forecast:
#'   fewer than two levels, a level that is not a number in (0, 1), a level
#'   given twice, or values that decrease as the level increases.
#' @references
#' Laio, F. and Tamea, S. (2007). Verification tools for probabilistic forecasts
#' of continuous hydrological variables. Hydrology and Earth System Sciences 11,
#' 1267-1277.
#'
#' Gneiting, T. and Ranjan, R. (2011). Comparing density forecasts using
#' threshold- and quantile-weighted scoring rules. Journal of Business and
#' Economic Statistics 29, 411-422.
#' @examples
#' crps_quantile(20.4, c(0.025, 0.25, 0.5, 0.75, 0.975), c(18, 19.3, 20, 20.7, 22))
#' @export
crps_quantile <- function(y, levels, values) {
  p <- quantile_points(levels, values)
  if (is.null(p) || length(y) != 1 || is.na(y)) return(NA_real_)
  k <- length(p$levels)
  edges <- c(0, (p$levels[-1] + p$levels[-k]) / 2, 1)
  weights <- diff(edges)
  pinball <- ((y < p$values) - p$levels) * (p$values - y)
  2 * sum(weights * pinball)
}

#' The slope (per standard normal unit) of the normal tail through two levels
#' @noRd
tail_slope <- function(levels, values) {
  z <- stats::qnorm(levels)
  max((values[2] - values[1]) / (z[2] - z[1]), 0)
}

#' The quantile function of a quantile forecast: linear between levels, normal tails
#' @noRd
quantile_at <- function(points, at) {
  t <- points$levels
  q <- points$values
  k <- length(t)
  lower <- tail_slope(t[1:2], q[1:2])
  upper <- tail_slope(t[(k - 1):k], q[(k - 1):k])
  out <- stats::approx(t, q, xout = pmin(pmax(at, t[1]), t[k]), ties = "ordered")$y
  below <- at < t[1]
  above <- at > t[k]
  out[below] <- q[1] + lower * (stats::qnorm(at[below]) - stats::qnorm(t[1]))
  out[above] <- q[k] + upper * (stats::qnorm(at[above]) - stats::qnorm(t[k]))
  out
}

#' Mean and standard deviation of a quantile forecast (exact, for its quantile function)
#' @noRd
quantile_moments <- function(points) {
  t <- points$levels
  k <- length(t)
  # Moments about a central value, so large values with a small spread lose no precision.
  centre <- points$values[ceiling(k / 2)]
  q <- points$values - centre
  # Between levels: Q is linear from a to b over a width d.
  d <- diff(t)
  a <- q[-k]
  b <- q[-1]
  m1 <- sum(d * (a + b) / 2)
  m2 <- sum(d * (a^2 + a * b + b^2) / 3)
  # Below the lowest level: Q(tau) = mu + s * qnorm(tau), so with z = qnorm(t1),
  # the integrals of qnorm and qnorm^2 from 0 to t1 are -dnorm(z) and t1 - z dnorm(z).
  s <- tail_slope(t[1:2], q[1:2])
  z <- stats::qnorm(t[1])
  mu <- q[1] - s * z
  m1 <- m1 + mu * t[1] - s * stats::dnorm(z)
  m2 <- m2 + mu^2 * t[1] - 2 * mu * s * stats::dnorm(z) + s^2 * (t[1] - z * stats::dnorm(z))
  # Above the highest level: from tk to 1 the integrals are dnorm(z) and (1 - tk) + z dnorm(z).
  s <- tail_slope(t[(k - 1):k], q[(k - 1):k])
  z <- stats::qnorm(t[k])
  mu <- q[k] - s * z
  m1 <- m1 + mu * (1 - t[k]) + s * stats::dnorm(z)
  m2 <- m2 + mu^2 * (1 - t[k]) + 2 * mu * s * stats::dnorm(z) + s^2 * ((1 - t[k]) + z * stats::dnorm(z))
  c(mean = centre + m1, sd = sqrt(max(m2 - m1^2, 0)))
}

#' Summaries of one quantile forecast, in the columns of crps_logs_score()
#' @noRd
quantile_summary <- function(parameter, prediction) {
  empty <- c(mean = NA_real_, median = NA_real_, sd = NA_real_, quantile97.5 = NA_real_,
             quantile02.5 = NA_real_, quantile90 = NA_real_, quantile10 = NA_real_)
  p <- quantile_points(parameter, prediction)
  if (is.null(p)) return(empty)
  # quantile90 and quantile10 are the ends of the 90% interval (5% and 95%), as for the
  # other families (distributional::hilo(dist, 90)).
  at <- quantile_at(p, c(0.5, 0.975, 0.025, 0.95, 0.05))
  m <- quantile_moments(p)
  c(mean = m[["mean"]], median = at[1], sd = m[["sd"]], quantile97.5 = at[2],
    quantile02.5 = at[3], quantile90 = at[4], quantile10 = at[5])
}

#' Summaries of the quantile forecasts in a long table, one row per forecast
#' @noRd
summarize_quantile_rows <- function(df, grouping) {
  df |>
    dplyr::group_by(dplyr::across(dplyr::any_of(grouping))) |>
    dplyr::summarise(summary = list(quantile_summary(parameter, prediction)), .groups = "drop") |>
    unpack_quantile_summary()
}

#' The `summary` list column (from quantile_summary()) as the summary columns
#' @noRd
unpack_quantile_summary <- function(df) {
  for (column in c("mean", "median", "sd", "quantile97.5", "quantile02.5", "quantile90", "quantile10")) {
    df[[column]] <- vapply(df$summary, function(x) x[[column]], numeric(1))
  }
  df$summary <- NULL
  df
}

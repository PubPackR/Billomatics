test_that("split_contract_into_days_per_month counts whole months for POSIXct input as for Dates", {
  from_dates <- split_contract_into_days_per_month(as.Date("2024-01-15"), as.Date("2024-03-10"))
  from_times <- split_contract_into_days_per_month(
    as.POSIXct("2024-01-15", tz = "Europe/Berlin"),
    as.POSIXct("2024-03-10", tz = "Europe/Berlin")
  )

  expect_equal(from_dates$ContractDaysInMonth, c(17, 29, 10))
  expect_equal(from_times$ContractDaysInMonth, from_dates$ContractDaysInMonth)
  expect_equal(from_times$Month, from_dates$Month)
  # The output keeps the dates as they were given
  expect_s3_class(from_times$StartDate, "POSIXct")
  expect_s3_class(from_dates$StartDate, "Date")
})

crm_headers <- c("X-apikey" = "dummy", "content-type" = "application/json", "Accept" = "*/*")

capture_requests <- function() {
  sent <- new.env()
  sent$urls <- character()
  sent$bodies <- character()
  sent$request <- function(url, headers, body = NULL, encode = "json") {
    sent$urls <- c(sent$urls, url)
    sent$bodies <- c(sent$bodies, body)
    structure(list(), class = "response")
  }
  sent
}

test_that("add_crm_custom_fields() escapes the value and keeps the IDs JSON numbers", {
  sent <- capture_requests()
  mockery::stub(add_crm_custom_fields, "crm_POST", sent$request)
  mockery::stub(add_crm_custom_fields, "httr::status_code", 201)
  mockery::stub(add_crm_custom_fields, "httr::content", '{"custom_field":{"id":1}}')

  value <- 'Müller "GmbH" \\ Co\nKG'
  add_crm_custom_fields(crm_headers, data.frame(
    attachable_id = 44000000,
    attachable_type = "people",
    # crm-tagging passes the type ID as character
    field_name = "123456",
    value = value,
    field_type = "custom_field",
    action = "add"
  ))

  body <- jsonlite::fromJSON(sent$bodies[1])$custom_field
  expect_equal(body$name, value)
  expect_identical(body$custom_fields_type_id, 123456L)
  expect_identical(body$attachable_id, 44000000L)
  expect_equal(body$attachable_type, "Person")
  expect_equal(sent$urls[1], "https://api.centralstationcrm.net/api/people/44000000/custom_fields")
})

test_that("update_crm_custom_fields() escapes the value and builds a full-ID URL", {
  sent <- capture_requests()
  mockery::stub(update_crm_custom_fields, "crm_PUT", sent$request)
  mockery::stub(update_crm_custom_fields, "httr::status_code", 200)

  update_crm_custom_fields(crm_headers, data.frame(
    attachable_id = 44000000,
    attachable_type = "people",
    custom_fields_id = 9000000,
    field_name = "123456",
    value = 'a "b"',
    field_type = "custom_field",
    action = "update"
  ))

  body <- jsonlite::fromJSON(sent$bodies[1])$custom_field
  expect_equal(body$name, 'a "b"')
  expect_identical(body$custom_fields_type_id, 123456L)
  expect_equal(sent$urls[1], "https://api.centralstationcrm.net/api/people/44000000/custom_fields/9000000")
})

test_that("manage_crm_custom_fields() stops on an invalid UPDATE or DELETE row before it adds anything", {
  base_rows <- data.frame(
    attachable_id = c(1234567, 1234568),
    attachable_type = "people",
    field_name = "123456",
    old_value = c(NA, "old"),
    new_value = c("new", "changed"),
    custom_fields_id = c(NA, NA)
  )

  add_mock <- mockery::mock()
  mockery::stub(manage_crm_custom_fields, "add_crm_custom_fields", add_mock)
  expect_error(manage_crm_custom_fields(crm_headers, base_rows), "required for UPDATE")
  mockery::expect_called(add_mock, 0)

  removing <- base_rows
  removing$new_value[2] <- NA
  expect_error(manage_crm_custom_fields(crm_headers, removing), "required for DELETE")
  mockery::expect_called(add_mock, 0)

  without_column <- base_rows[, setdiff(names(base_rows), "custom_fields_id")]
  expect_error(manage_crm_custom_fields(crm_headers, without_column), "custom_fields_id")
  mockery::expect_called(add_mock, 0)
})

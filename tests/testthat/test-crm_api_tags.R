crm_headers <- c("X-apikey" = "dummy", "content-type" = "application/json", "Accept" = "*/*")

test_that("add_crm_tag() sends a tag name with quotes, backslash and newline as valid JSON", {
  sent <- new.env()
  sent$bodies <- character()
  sent$urls <- character()
  post_mock <- function(url, headers, body, encode) {
    sent$urls <- c(sent$urls, url)
    sent$bodies <- c(sent$bodies, body)
    structure(list(), class = "response")
  }
  mockery::stub(add_crm_tag, "crm_POST", post_mock)
  mockery::stub(add_crm_tag, "httr::status_code", 201)
  mockery::stub(add_crm_tag, "httr::content", '{"tag":{"id":1,"name":"x"}}')

  tag_name <- 'W "Messe" \\ Nord\nneu'
  add_crm_tag(crm_headers, data.frame(
    attachable_id = 44000000,
    attachable_type = "people",
    field_name = tag_name,
    field_type = "tag",
    action = "add"
  ))

  body <- jsonlite::fromJSON(sent$bodies[1])$tag
  expect_equal(body$name, tag_name)
  expect_identical(body$attachable_id, 44000000L)
  expect_equal(body$attachable_type, "Person")
  expect_true(body$api_input)
})

test_that("get_central_station_single_tags() encodes the tag name in the URL", {
  get_mock <- mockery::mock(structure(list(), class = "response"), cycle = TRUE)
  mockery::stub(get_central_station_single_tags, "httr::GET", get_mock)
  mockery::stub(get_central_station_single_tags, "httr::content", mockery::mock(
    '[{"tag":{"id":1,"attachable_id":1234567,"name":"M&A Messe"}}]', "[]"
  ))

  # capture.output() swallows the function's "Exported 1 tags" print
  capture.output(tags <- get_central_station_single_tags("dummy", "M&A Messe"))

  url <- mockery::mock_args(get_mock)[[1]][[1]]
  expect_match(url, "filter%5Bname%5D[equal]=M%26A%20Messe", fixed = TRUE)
  expect_equal(tags$people_id, 1234567L)
})

test_that("get_central_station_single_tags() returns an empty tibble when no person has the tag", {
  mockery::stub(get_central_station_single_tags, "httr::GET", structure(list(), class = "response"))
  mockery::stub(get_central_station_single_tags, "httr::content", "[]")

  result <- get_central_station_single_tags("dummy", "W Nobody")

  expect_equal(nrow(result), 0L)
  expect_true("people_id" %in% names(result))
})

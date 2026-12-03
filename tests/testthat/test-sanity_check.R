# The Asana functions call httr2 without the `httr2::` prefix. A job on the
# server often loads only Billomatics, so these tests run without httr2 on the
# search path. httr2's mock answers every request; nothing reaches Asana.

expect_httr2_not_attached <- function() {
  expect_false("package:httr2" %in% search(), label = "httr2 on the search path")
}

test_that("report_sanity_check returns invisible(TRUE) when check passes", {
  # In interactive mode the function returns before check_passed is evaluated,
  # so we mock interactive() to FALSE to reach the check_passed guard.
  local_mocked_bindings(billomatics_interactive = function() FALSE)
  result <- report_sanity_check(
    check_passed      = TRUE,
    check_name        = "dummy",
    check_message     = "dummy",
    con               = NULL,
    asana_api_token   = "dummy",
    asana_project_gid = "dummy"
  )
  expect_true(isTRUE(result))
})

test_that("report_sanity_check returns invisible without action in interactive session", {
  local_mocked_bindings(billomatics_interactive = function() TRUE)
  withr::local_options(sanity_check_done_dummy = NULL)
  seen <- new.env()
  httr2::local_mocked_responses(function(req) {
    seen$req <- req
    httr2::response(status_code = 500)
  })
  result <- suppressMessages(report_sanity_check(
    check_passed      = FALSE,
    check_name        = "dummy",
    check_message     = "dummy",
    con               = NULL,
    asana_api_token   = "dummy",
    asana_project_gid = "dummy"
  ))
  # Function must return check_passed unchanged without touching con or Asana
  expect_false(isTRUE(result))
  expect_null(seen$req)
})

test_that("create_asana_task sends the task to Asana without httr2 attached", {
  expect_httr2_not_attached()
  seen <- new.env()
  httr2::local_mocked_responses(function(req) {
    seen$req <- req
    httr2::response_json(status_code = 201, body = list(data = list(gid = "123")))
  })
  logger <- log4r::logger("ERROR", appenders = log4r::console_appender())
  gid <- create_asana_task(
    project_gid = "1",
    task_name   = "Test task",
    api_token   = "test-token",
    logger      = logger
  )
  expect_equal(gid, "123")
  expect_equal(seen$req$url, "https://app.asana.com/api/1.0/tasks")
  expect_equal(seen$req$method, "POST")
  expect_equal(seen$req$body$data$data$name, "Test task")
})

test_that("create_asana_task returns NULL and logs it when Asana rejects the token", {
  expect_httr2_not_attached()
  httr2::local_mocked_responses(function(req) {
    httr2::response(status_code = 401, body = charToRaw('{"errors":[]}'))
  })
  expect_message(
    result <- create_asana_task(
      project_gid = "1",
      task_name   = "Test task",
      api_token   = "invalid_token",
      logger      = NULL
    ),
    "Unauthorized"
  )
  expect_null(result)
})

test_that("report_sanity_check creates an Asana task when a check fails on the server", {
  expect_httr2_not_attached()
  local_mocked_bindings(billomatics_interactive = function() FALSE)
  withr::local_options(sanity_check_done_row_count = NULL)
  seen <- new.env()
  httr2::local_mocked_responses(function(req) {
    seen$req <- req
    httr2::response_json(status_code = 201, body = list(data = list(gid = "456")))
  })
  # With con = NULL, reading and writing raw.metadata_sanity_check_log fail and
  # are only logged, so the function goes on to create a new task.
  result <- suppressMessages(report_sanity_check(
    check_passed      = FALSE,
    check_name        = "row_count",
    check_message     = "0 rows",
    con               = NULL,
    asana_api_token   = "test-token",
    asana_project_gid = "1"
  ))
  expect_false(result)
  expect_equal(seen$req$url, "https://app.asana.com/api/1.0/tasks")
  expect_match(seen$req$body$data$data$name, "| row_count", fixed = TRUE)
})

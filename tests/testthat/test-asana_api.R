# Asana client: log4r warnings, status checks, URL parsing and HTTP error handling.
# httr2 calls are answered by local_mocked_responses(), httr::GET() calls by a stub.

capture_logger <- function() {
  lines <- character()
  logger <- log4r::logger(threshold = "DEBUG", appenders = function(level, ...) {
    lines <<- c(lines, paste0(level, ": ", paste0(..., collapse = "")))
  })
  list(logger = logger, lines = function() lines)
}

httr_response <- function(status, json) {
  structure(list(url = "https://app.asana.com/api/1.0/x", status_code = as.integer(status),
                 headers = list(`Content-Type` = "application/json; charset=UTF-8"),
                 content = charToRaw(json)), class = "response")
}

httr2_answer <- function(status, json) {
  function(req) httr2::response(status_code = status, headers = list(`Content-Type` = "application/json"),
                                body = charToRaw(json))
}

test_that("a project without sections logs a warning and returns NULL", {
  log <- capture_logger()
  mockery::stub(get_asana_project_sections, "httr::GET", function(...) httr_response(200, '{"data": []}'))

  expect_null(get_asana_project_sections("1", "token", log$logger))
  expect_match(log$lines(), "^WARN: .*No sections found for project: 1")
})

test_that("create_asana_tag logs the tag name, workspace and id", {
  log <- capture_logger()
  httr2::local_mocked_responses(httr2_answer(201, '{"data": {"gid": "77"}}'))

  expect_equal(create_asana_tag("5", "Q1 Upsell", "token", log$logger), "77")
  expect_match(log$lines(), "created tag 'Q1 Upsell' in workspace 5 with ID 77", fixed = TRUE)
})

test_that("get_all_asana_tags stops when a later page fails", {
  pages <- list(httr_response(200, '{"data": [{"gid": "1"}], "next_page": {"offset": "abc"}}'),
                httr_response(429, '{"errors": [{"message": "Rate limited"}]}'))
  mockery::stub(get_all_asana_tags, "GET", mockery::mock(pages[[1]], pages[[2]]))

  expect_error(get_all_asana_tags("5", "token"), "HTTP 429 .*Rate limited")
})

test_that("get_asana_custom_field_gids stops on an error answer", {
  log <- capture_logger()
  httr2::local_mocked_responses(httr2_answer(403, '{"errors": [{"message": "Forbidden"}]}'))

  expect_error(get_asana_custom_field_gids("1", "token", log$logger), "HTTP 403 .*Forbidden")
})

test_that("get_asana_task_assignee_from_url finds the task GID in every URL form", {
  log <- capture_logger()
  requested <- character()
  mockery::stub(get_asana_task_assignee_from_url, "GET", function(url, ...) {
    requested <<- c(requested, url)
    httr_response(200, '{"data": {"assignee": {"gid": "9"}}}')
  })
  urls <- c("https://app.asana.com/0/123/456", "https://app.asana.com/0/123/456/f",
            "https://app.asana.com/0/0/456/f", "https://app.asana.com/1/111/project/123/task/456?focus=true")

  for (url in urls) expect_equal(get_asana_task_assignee_from_url("token", url, log$logger)$gid, "9")
  expect_equal(requested, rep("https://app.asana.com/api/1.0/tasks/456", 4))

  expect_null(get_asana_task_assignee_from_url("token", "https://app.asana.com/0/inbox", log$logger))
  expect_match(log$lines(), "No task GID found", all = FALSE)
})

test_that("HTTP errors reach the status handling and are logged with Asana's answer", {
  httr2::local_mocked_responses(httr2_answer(404, '{"errors": [{"message": "Not a recognized ID"}]}'))
  calls <- list(
    function(logger) get_asana_task_details("1", "token", logger),
    function(logger) post_asana_comment("1", "text", "token", logger),
    function(logger) get_asana_subtasks("1", "token", logger),
    function(logger) create_asana_subtask("1", "name", "token", logger),
    function(logger) update_asana_custom_field("1", "2", "value", "token", logger),
    function(logger) set_asana_due_date("1", "2026-12-31", "token", logger),
    function(logger) move_asana_task_to_section("1", "2", "token", logger)
  )

  for (call in calls) {
    log <- capture_logger()
    result <- call(log$logger)
    expect_true(is.null(result) || isFALSE(result))
    expect_match(log$lines(), "Not a recognized ID", all = FALSE)
    expect_no_match(paste(log$lines(), collapse = "\n"), "Network error")
  }
})

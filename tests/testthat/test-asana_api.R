# Asana client: HTTP error handling. The calls are answered by local_mocked_responses().

capture_logger <- function() {
  lines <- character()
  logger <- log4r::logger(threshold = "DEBUG", appenders = function(level, ...) {
    lines <<- c(lines, paste0(level, ": ", paste0(..., collapse = "")))
  })
  list(logger = logger, lines = function() lines)
}

httr2_answer <- function(status, json) {
  function(req) httr2::response(status_code = status, headers = list(`Content-Type` = "application/json"),
                                body = charToRaw(json))
}

test_that("HTTP errors reach the status handling and are logged with Asana's answer", {
  httr2::local_mocked_responses(httr2_answer(404, '{"errors": [{"message": "Not a recognized ID"}]}'))
  calls <- list(
    function(logger) get_asana_task_details("1", "token", logger),
    function(logger) post_asana_comment("1", "text", "token", logger),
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

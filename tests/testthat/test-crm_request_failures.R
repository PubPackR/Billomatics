# How the CRM writers that loop over IDs record each request: a 2xx, an HTTP error and a
# request that throws. A thrown error is recorded for its ID and the loop goes on.

crm_headers <- c("X-apikey" = "dummy", "content-type" = "application/json", "Accept" = "*/*")

test_that("move_crm_protocols() records a success, an HTTP error and a thrown error per protocol", {
  request <- mockery::mock(204L, 404L, stop("connection reset"))
  mockery::stub(move_crm_protocols, "crm_PUT2", request)
  mockery::stub(move_crm_protocols, "httr2::resp_status", function(response) response)

  result <- suppressMessages(move_crm_protocols(crm_headers, c(101, 102, 103), target_person_id = 999999))

  mockery::expect_called(request, 3)
  expect_equal(result$protocol_id, c("101", "102", "103"))
  expect_equal(result$success, c(TRUE, FALSE, FALSE))
  expect_equal(result$status_code, c(204L, 404L, NA_integer_))
  expect_equal(result$error_message, c(NA, "HTTP 404", "connection reset"))
})

test_that("delete_crm_protocols() records a success, an HTTP error and a thrown error per protocol", {
  request <- mockery::mock(200L, 500L, stop("connection reset"))
  mockery::stub(delete_crm_protocols, "crm_DELETE2", request)
  mockery::stub(delete_crm_protocols, "httr2::resp_status", function(response) response)

  result <- suppressMessages(delete_crm_protocols(crm_headers, c(101, 102, 103)))

  mockery::expect_called(request, 3)
  expect_equal(result$success, c(TRUE, FALSE, FALSE))
  expect_equal(result$status_code, c(200L, 500L, NA_integer_))
  expect_equal(result$error_message, c(NA, "HTTP 500", "connection reset"))
})

test_that("mark_crm_task_finished() records a success, an HTTP error and a thrown error per task", {
  request <- mockery::mock(200, 422, stop("timeout"))
  mockery::stub(mark_crm_task_finished, "crm_PUT", request)
  mockery::stub(mark_crm_task_finished, "httr::status_code", function(response) response)
  mockery::stub(mark_crm_task_finished, "httr::content", function(...) '{"errors":"closed"}')

  warnings <- capture_warnings(
    result <- suppressMessages(mark_crm_task_finished(
      headers = crm_headers,
      df = data.frame(task_id = c(1234567, 2345678, 3456789))
    ))
  )

  mockery::expect_called(request, 3)
  expect_equal(result$task_id, c(1234567, 2345678, 3456789))
  expect_equal(result$success, c(TRUE, FALSE, FALSE))
  expect_equal(result$status_code, c(200, 422, NA))
  expect_equal(result$error_message, c(NA, '{"errors":"closed"}', "timeout"))
  expect_equal(warnings, c(
    'Failed to mark task 2345678 as finished. Status: 422, Response: {"errors":"closed"}',
    "Error marking task 3456789 as finished: timeout",
    "Failed to mark 2 tasks as finished"
  ))
})

test_that("move_crm_protocols() stops before any request when the target is protected, NA or not one ID", {
  request <- mockery::mock(204L)
  mockery::stub(move_crm_protocols, "crm_PUT2", request)

  expect_error(move_crm_protocols(crm_headers, 101, PROTECTED_CRM_LEAD_IDS[1]), "protected test lead")
  expect_error(move_crm_protocols(crm_headers, 101, NA), "one positive CRM person ID")
  expect_error(move_crm_protocols(crm_headers, 101, c(123456, 654321)), "one positive CRM person ID")
  mockery::expect_called(request, 0)
})

# Billomat API helpers in call_billomat.R. No request leaves the test: each one
# is answered by a stub, which also records what the function would have sent.

fake_billomat_response <- function(status, body = "") {
  structure(
    list(status_code = status, content = charToRaw(body), headers = list()),
    class = "response"
  )
}

no_comments_xml <- paste0(
  '<?xml version="1.0" encoding="UTF-8"?>',
  '<confirmation-comments type="array" page="1" per_page="100" total="0"/>'
)

one_comment_xml <- paste0(
  '<?xml version="1.0" encoding="UTF-8"?>',
  '<confirmation-comments type="array" page="1" per_page="100" total="1">',
  "<confirmation-comment><id>11</id><created>2024-01-01T10:00:00+01:00</created>",
  "<comment>Debitor: 123</comment><actionkey>COMMENT</actionkey><public>0</public>",
  "<confirmation_id>2</confirmation_id></confirmation-comment>",
  "</confirmation-comments>"
)

test_that("fetch_all_entries sends the API key it is given", {
  sent_keys <- c()
  page <- '<?xml version="1.0" encoding="UTF-8"?><clients><client><id>1</id></client></clients>'
  mockery::stub(fetch_all_entries, "httr2::req_perform", function(req) {
    sent_keys <<- c(sent_keys, req$headers[["X-BillomatApiKey"]])
    httr2::response(
      status_code = 200,
      headers = list(`Content-Type` = "application/xml", `X-Total-Count` = "1",
                     `X-Rate-Limit-Remaining` = "99"),
      body = charToRaw(page)
    )
  })

  utils::capture.output(fetch_all_entries("test-id", "clients", billomatApiKey = "test-key", per_page = 100))

  expect_equal(unique(sent_keys), "test-key")
})

test_that("download_all_tables writes into the connection it is given and leaves it open", {
  skip_if_not_installed("RSQLite")
  con <- DBI::dbConnect(RSQLite::SQLite(), ":memory:")
  on.exit(DBI::dbDisconnect(con), add = TRUE)
  used_connections <- list()
  mockery::stub(download_all_tables, "retrieve_and_store_db", function(table, billomatApiKey, billomatID,
                                                                         billomatDB, encryption_key_db) {
    used_connections[[length(used_connections) + 1]] <<- billomatDB
  })

  download_all_tables(c("clients", "offers"), billomatApiKey = "key", billomatID = "id",
                      billomatDB = con, encryption_key_db = "enc")

  expect_length(used_connections, 2)
  expect_true(all(vapply(used_connections, identical, logical(1), con)))
  expect_true(DBI::dbIsValid(con))
})

test_that("set_status_endpoint completes each document with its own template when an id repeats", {
  bodies <- list()
  mockery::stub(set_status_endpoint, "httr::PUT", function(url, config, encode, body) {
    bodies[[url]] <<- body
    list(status_code = 200)
  })
  df <- data.frame(id = c(1, 1, 2), template_id = c(10, 10, 20))

  utils::capture.output(
    set_status_endpoint(df, endpoint = "invoices", status_to_set = "complete",
                        billomat_api_key = "key", billomat_id = "test-id")
  )

  expect_match(bodies[["https://test-id.billomat.net/api/invoices/1/complete"]], "<template_id>10</template_id>")
  expect_match(bodies[["https://test-id.billomat.net/api/invoices/2/complete"]], "<template_id>20</template_id>")
})

test_that("set_status_endpoint stops on an unsupported status before any request", {
  request <- mockery::mock(stop("a request was sent"))
  mockery::stub(set_status_endpoint, "httr::PUT", request)
  mockery::stub(set_status_endpoint, "httr::DELETE", request)

  expect_error(
    set_status_endpoint(data.frame(id = 1), status_to_set = "cancel",
                        billomat_api_key = "key", billomat_id = "test-id"),
    "status_to_set must be one of"
  )
  mockery::expect_called(request, 0)
})

test_that("get_comments skips a document without comments and keeps the others", {
  answers <- list(fake_billomat_response(200, no_comments_xml), fake_billomat_response(200, one_comment_xml))
  mockery::stub(get_comments, "httr::GET", mockery::mock(answers[[1]], answers[[2]]))

  utils::capture.output(
    comments <- get_comments(c(1, 2), endpoint = "confirmation", billomatApiKey = "key", billomatID = "test-id")
  )

  expect_equal(nrow(comments), 1)
  # The columns are lists, as before; the callers unnest them
  expect_equal(unlist(comments$comment), "Debitor: 123")
})

test_that("get_comments stops on a failed call and keeps the API key out of the message", {
  mockery::stub(get_comments, "httr::GET", function(url) fake_billomat_response(401, "Unauthorized"))

  err <- expect_error(
    get_comments(7, endpoint = "confirmation", billomatApiKey = "secret-key", billomatID = "test-id"),
    "HTTP 401 for the comments of confirmation 7"
  )
  expect_false(grepl("secret-key", conditionMessage(err), fixed = TRUE))
})

test_that("get_all_client_properties writes into the connection it is given and leaves it open", {
  skip_if_not_installed("RSQLite")
  skip_if_not_installed("shinymanager")
  con <- DBI::dbConnect(RSQLite::SQLite(), ":memory:")
  on.exit(DBI::dbDisconnect(con), add = TRUE)
  local_mocked_bindings(
    retrieveData = function(...) list(),
    create_entries_for_all_pages = function(data) data.frame(id = "1", value = "D1")
  )

  get_all_client_properties(billomatApiKey = "key", billomatID = "id",
                            billomatDB = con, encryption_key_db = "enc")

  expect_true(DBI::dbIsValid(con))
  expect_true(DBI::dbExistsTable(con, "client_property_values"))
})

test_that("post_client_value posts the value of the client in the loop, also when client_db has an id column", {
  bodies <- c()
  mockery::stub(post_client_value, "httr::POST", function(url, config, body) {
    bodies <<- c(bodies, body)
    list(status_code = 201)
  })
  client_db <- data.frame(id = c(100, 200), client_id = c(1, 2), debitor_jp5 = c("D1", "D2"))

  post_client_value(client_db = client_db, client_ids = 2, billomatApiKey = "key", billomatID = "test-id")

  expect_length(bodies, 1)
  expect_match(bodies, "<value>D2</value>")
})

test_that("post_resource shows Billomat's error when the post fails", {
  mockery::stub(post_resource, "POST", function(...) list(status_code = 400))
  mockery::stub(post_resource, "content", function(...) list(errors = list(error = "Client not found")))

  expect_output(
    post_resource("test-id", "key", "invoice", client_id = 1),
    "Client not found"
  )
})

test_that("post_complete_invoices sends a 0 EUR or missing item with reduction 0%", {
  sent_items <- NULL
  mockery::stub(post_complete_invoices, "post_all_invoices", function(...) {
    tibble::tibble(confirmation_id = "1", invoice_date = "2024-01-01", invoice_id = "50")
  })
  mockery::stub(post_complete_invoices, "post_all_invoice_items", function(df_items, billomatID, billomatApiKey) {
    sent_items <<- df_items
  })
  items <- tibble::tibble(
    confirmation_id = "1", invoice_date = "2024-01-01", description = c("a", "b", "c"),
    quantity = 1, total_net_unreduced = c(100, 0, NA), total_net = c(80, 0, NA)
  )

  post_complete_invoices("test-id", "test-key", confirmations2post_df = NULL, confirmations2post_items_df = items)

  expect_equal(sent_items$reduction, c("20%", "0%", "0%"))
  expect_false("reduction_percent" %in% names(sent_items))
})

test_that("post_complete_invoices posts the items with the API key it is given", {
  sent_key <- NULL
  mockery::stub(post_complete_invoices, "post_all_invoices", function(...) {
    tibble::tibble(confirmation_id = "1", invoice_date = "2024-01-01", invoice_id = "50")
  })
  mockery::stub(post_complete_invoices, "post_all_invoice_items", function(df_items, billomatID, billomatApiKey) {
    sent_key <<- billomatApiKey
  })
  items <- tibble::tibble(confirmation_id = "1", invoice_date = "2024-01-01", description = "a",
                          quantity = 1, total_net_unreduced = 100, total_net = 100)

  post_complete_invoices("test-id", "test-key", confirmations2post_df = NULL, confirmations2post_items_df = items)

  expect_equal(sent_key, "test-key")
})

test_that("post_all_invoice_items passes each item by the argument's full name", {
  argument_names <- list()
  mockery::stub(post_all_invoice_items, "post_single_invoice_item", function(...) {
    argument_names[[length(argument_names) + 1]] <<- names(list(...))
  })
  items <- tibble::tibble(position = 1, confirmation_id = "1", invoice_id = "50", id = "7", title = "t",
                          article_id = "3", quantity = 1, unit_price = 10, description = "d", reduction = "0%")

  post_all_invoice_items(items, billomatApiKey = "key", billomatID = "test-id")

  expect_equal(argument_names[[1]][1], "df_items")
})

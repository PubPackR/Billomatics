# Billomat API helpers in call_billomat.R. No request leaves the test: each one
# is answered by a stub, which also records what the function would have sent.

fake_billomat_response <- function(status, body = "", type = "application/json") {
  structure(
    list(status_code = status, content = charToRaw(body),
         headers = httr::insensitive(list(`content-type` = type))),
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

test_that("post_resource and post_comment return the response when Billomat creates the record", {
  created <- fake_billomat_response(201, '{"record":{"id":"1"}}')
  mockery::stub(post_resource, "POST", function(...) created)
  mockery::stub(post_comment, "POST", function(...) created)

  utils::capture.output({
    resource <- post_resource("test-id", "key", "invoice-payment", invoice_id = 1)
    comment <- post_comment("test-id", "key", "text", "confirmation", 7)
  })

  expect_identical(resource, created)
  expect_identical(comment, created)
})

test_that("post_resource stops with Billomat's error when the post fails", {
  mockery::stub(post_resource, "POST", function(...) {
    fake_billomat_response(400, '{"errors":{"error":"Client not found"}}')
  })

  err <- expect_error(
    utils::capture.output(post_resource("test-id", "secret-key", "invoice", client_id = 1)),
    "HTTP 400 when posting invoice: Client not found",
    fixed = TRUE
  )
  expect_false(grepl("secret-key", conditionMessage(err), fixed = TRUE))
})

test_that("post_comment stops on a failed call and names the document", {
  mockery::stub(post_comment, "POST", function(...) {
    fake_billomat_response(429, '{"errors":{"error":["Too many requests","Try again later"]}}')
  })

  err <- expect_error(
    utils::capture.output(post_comment("test-id", "secret-key", "text", "credit-note", 7)),
    "HTTP 429 when commenting on credit-note 7: Too many requests; Try again later",
    fixed = TRUE
  )
  expect_false(grepl("secret-key", conditionMessage(err), fixed = TRUE))
})

test_that("a failed post stops on any status but 201, also when the body is no JSON error", {
  answers <- list(
    fake_billomat_response(502, "<html><body>Bad Gateway</body></html>", "text/html"),
    fake_billomat_response(500),
    fake_billomat_response(500, "null"),
    fake_billomat_response(200, "<html>Login</html>", "text/html")
  )
  texts <- c("HTTP 502 when posting invoice: <html><body>Bad Gateway", "HTTP 500 when posting invoice: empty body",
             "HTTP 500 when posting invoice: null", "HTTP 200 when posting invoice: <html>Login")

  for (i in seq_along(answers)) {
    mockery::stub(post_resource, "POST", function(...) answers[[i]])
    expect_error(
      utils::capture.output(post_resource("test-id", "key", "invoice", client_id = 1)),
      texts[i],
      fixed = TRUE
    )
  }
})

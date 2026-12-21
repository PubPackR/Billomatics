test_that("crm_request: unsupported HTTP method throws error", {
  expect_error(
    crm_request("PATCH", "https://example.com", c("X-apikey" = "test")),
    "Unsupported HTTP method"
  )
})

test_that("crm_request wrapper functions exist and are callable", {
  # Test that wrapper functions are defined

expect_true(is.function(crm_POST))
  expect_true(is.function(crm_PUT))
  expect_true(is.function(crm_DELETE))
  expect_true(is.function(crm_GET))
})

test_that("crm_GET() keeps a query string that is already in the URL", {
  # crm-tagging calls crm_GET(".../people/1?includes=custom_fields", headers):
  # httr dropped the query string when crm_request passed query = NULL
  skip_if_not_installed("webfakes")
  app <- webfakes::local_app_process(webfakes::httpbin_app())

  response <- crm_GET(app$url("/get?includes=custom_fields"), c("X-apikey" = "dummy"))

  expect_equal(httr::content(response)$args$includes, "custom_fields")
})

test_that("crm_GET() still sends a query given as a list", {
  skip_if_not_installed("webfakes")
  app <- webfakes::local_app_process(webfakes::httpbin_app())

  response <- crm_GET(app$url("/get"), c("X-apikey" = "dummy"), query = list(includes = "tags", page = 2))

  expect_equal(httr::content(response)$args$includes, "tags")
  expect_equal(httr::content(response)$args$page, "2")
})

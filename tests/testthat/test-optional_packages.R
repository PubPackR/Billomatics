# shinymanager, ssh and xlsx are Suggests. Each function that calls one of them
# checks for it first, through billomatics_require(), before it fetches data,
# drops a table or touches the file system. The mock below stands in for an
# absent package: if a guard were missing or came later, the call would fail
# with a different message, or reach the mocked API call, and the test fails.

local_missing_package <- function(env = parent.frame()) {
  local_mocked_bindings(
    billomatics_require = function(pkg, purpose = "") stop("missing package: ", pkg, call. = FALSE),
    .env = env
  )
}

test_that("retrieve_and_store_db checks for shinymanager before any API call", {
  local_missing_package()
  local_mocked_bindings(retrieveData = function(...) stop("retrieveData was called"))
  expect_error(
    retrieve_and_store_db("clients", billomatApiKey = "key", billomatID = "id",
                          billomatDB = "db", encryption_key_db = "enc"),
    "missing package: shinymanager"
  )
})

test_that("get_all_client_properties checks for shinymanager before any API call", {
  local_missing_package()
  local_mocked_bindings(retrieveData = function(...) stop("retrieveData was called"))
  expect_error(
    get_all_client_properties(billomatApiKey = "key", billomatID = "id",
                              billomatDB = "db", encryption_key_db = "enc"),
    "missing package: shinymanager"
  )
})

test_that("create_new_database checks for shinymanager before it drops the table", {
  local_missing_package()
  # A character string is not a DBI connection: had the guard come after
  # dbExistsTable(), the error would be DBI's, not the guard's.
  expect_error(
    create_new_database(billomatDB = "not a connection", content = "clients",
                        data_db = data.frame(), keys_db = "enc"),
    "missing package: shinymanager"
  )
})

test_that("get_tables_billomat checks for shinymanager", {
  local_missing_package()
  expect_error(
    get_tables_billomat("confirmations", billomatDB = "db", encryption_key_db = "enc"),
    "missing package: shinymanager"
  )
})

test_that("establish_ssh_connection checks for ssh before the key file", {
  local_missing_package()
  expect_error(
    establish_ssh_connection(ssh_key_path = "a/key/file/that/does/not/exist",
                             remote_user = "user", remote_host = "host"),
    "missing package: ssh"
  )
})

test_that("save_downloadable_excel checks for xlsx before it writes anything", {
  local_missing_package()
  out_dir <- withr::local_tempdir()
  suppressWarnings(expect_error(
    save_downloadable_excel(data.frame(a = 1), billomat_key = "key", file_name = "f.xlsx",
                            shiny_download_files = out_dir),
    "missing package: xlsx"
  ))
  expect_length(list.files(out_dir, recursive = TRUE), 0)
})

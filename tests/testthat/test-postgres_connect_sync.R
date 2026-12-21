# The local sync of postgres_connect(), with SSH and the databases mocked.
# test-postgres_connect_sync_pg.R runs the same paths against a real PostgreSQL.

ssh_answer <- function(text) list(status = 0L, stdout = charToRaw(enc2utf8(text)), stderr = raw())

# psql's answers to the row count and to the chunk's \copy, with the NULL marker \N
mock_ssh_table <- function(env, count, csv) {
  testthat::skip_if_not_installed("ssh")
  commands <- character()
  local_mocked_bindings(
    ssh_exec_internal = function(session, command, ...) {
      commands <<- c(commands, command)
      if (grepl("COUNT(*)", command, fixed = TRUE)) ssh_answer(paste0(count, "\nEXIT_STATUS:0\n"))
      else ssh_answer(paste0(csv, "EXIT_STATUS:0\n"))
    },
    .package = "ssh", .env = env
  )
  function() commands
}

# The loader reports its progress with cat() and message()
quiet_load <- function(table) {
  loaded <- NULL
  utils::capture.output(loaded <- suppressMessages(
    load_postgres_table_via_ssh(table, list("session", "pass"), chunk_size = 10)
  ))
  loaded
}

text_types <- function(...) {
  cols <- c(...)
  data.frame(column_name = cols, data_type = "text", udt_name = "text")
}

test_that("a downloaded chunk keeps NULL and the empty string apart", {
  local_mocked_bindings(get_table_metadata = function(...) list(
    primary_keys = data.frame(column_name = "id"),
    data_types = data.frame(column_name = c("id", "note"), data_type = c("integer", "text"),
                            udt_name = c("int4", "text"))
  ))
  commands <- mock_ssh_table(environment(), 4, 'id,note\n1,\\N\n2,\n3,"x,y"\n4,""\n')

  loaded <- quiet_load("s.t")

  expect_identical(loaded$data$note, c(NA, "", "x,y", ""))
  expect_identical(loaded$data$id, 1:4)
  copy_command <- grep("copy", commands(), value = TRUE)
  expect_true(grepl("NULL '\\\\N'", copy_command, fixed = TRUE))
})

test_that("a downloaded chunk keeps its column names as they are", {
  local_mocked_bindings(get_table_metadata = function(...) list(
    primary_keys = data.frame(column_name = "_airbyte_raw_id"),
    data_types = text_types("_airbyte_raw_id", "Order ID")
  ))
  mock_ssh_table(environment(), 1, '_airbyte_raw_id,Order ID\nr1,A-1\n')

  loaded <- quiet_load("s.t")

  expect_identical(names(loaded$data), c("_airbyte_raw_id", "Order ID"))
  expect_identical(loaded$data[["Order ID"]], "A-1")
})

test_that("a one-column table keeps its empty strings, which psql writes as empty lines", {
  local_mocked_bindings(get_table_metadata = function(...) list(data_types = text_types("v")))
  mock_ssh_table(environment(), 5, "v\na\n\n\\N\nb\n\n")

  loaded <- quiet_load("s.t")

  expect_identical(loaded$data$v, c("a", "", NA, "b", ""))
})

# The mocks for one postgres_pull_production_tables() call, with the loader's answer per table
mock_pull <- function(env, loaded) {
  testthat::skip_if_not_installed("ssh")
  calls <- new.env()
  calls$connected <- 0
  calls$written <- character()
  local_mocked_bindings(
    connect_to_studyflix_ssh = function(...) {
      calls$connected <- calls$connected + 1
      list("session", "passphrase")
    },
    sync_schemas_to_local = function(...) NULL,
    get_all_functions = function(...) NULL,
    load_functions_to_new_db = function(...) NULL,
    test_view_or_table = function(...) FALSE,
    load_postgres_table_via_ssh = function(table, ssh_session, ...) loaded[[table]],
    write_table_with_metadata = function(schema, table_name, ...) {
      calls$written <- c(calls$written, paste0(schema, ".", table_name))
      NULL
    },
    .env = env
  )
  local_mocked_bindings(dbExecute = function(...) 0L, .package = "DBI", .env = env)
  local_mocked_bindings(ssh_disconnect = function(...) NULL, .package = "ssh", .env = env)
  calls
}

table_loaded <- function() {
  list(data = data.frame(v = "a"), metadata = list(), ssh_session = list("session", "passphrase"))
}

test_that("pulling a table runs in a session that is not interactive", {
  calls <- mock_pull(environment(), list(s.t = table_loaded()))

  passphrase <- postgres_pull_production_tables("s.t", local_con = "con", load_functions_to_db = FALSE)

  expect_identical(passphrase, "passphrase")
  expect_identical(calls$connected, 1)
  expect_identical(calls$written, "s.t")
})

test_that("a table that fails to download stops the pull and keeps the passphrase", {
  calls <- mock_pull(environment(), list(s.t = NULL))

  failure <- expect_error(
    postgres_pull_production_tables("s.t", local_con = "con", load_functions_to_db = FALSE),
    class = "billomatics_table_download_failed"
  )

  expect_identical(failure$table, "s.t")
  expect_identical(failure$passphrase, "passphrase")
  expect_identical(calls$written, character())
})

# postgres_connect() in interactive mode on a local connection, with the pull mocked
mock_sync <- function(env, database = "studyflix_local", tables_to_pull = character(),
                      pull = function(table, ...) "passphrase") {
  testthat::skip_if_not_installed("ssh")
  seen <- new.env()
  seen$pulls <- list()
  local_mocked_bindings(
    dbGetQuery = function(conn, statement, ...) {
      if (grepl("current_database", statement, fixed = TRUE)) return(data.frame(db = database))
      data.frame(schemaname = character(), viewname = character(), definition = character())
    },
    .package = "DBI", .env = env
  )
  local_mocked_bindings(ssh_disconnect = function(...) NULL, .package = "ssh", .env = env)
  local_mocked_bindings(
    connect_to_studyflix_ssh = function(...) list("session", "passphrase"),
    postgres_get_tables_to_pull = function(...) tables_to_pull,
    postgres_pull_production_tables = function(table, preset_ssh_key, available_tables, ...) {
      seen$pulls[[table]] <- list(preset_ssh_key = preset_ssh_key, available_tables = available_tables)
      pull(table)
    },
    postgres_restart_identities = function(...) NULL,
    .env = env
  )
  seen
}

sync <- function(...) {
  suppressMessages(postgres_connect(con = "local_con", force_interactive = TRUE, ...))
}

test_that("postgres_connect() syncs only into the local database", {
  mock_sync(environment(), database = "studyflix_prod")

  expect_error(sync(needed_tables = "s.t"), "would sync tables into the database 'studyflix_prod'")
})

test_that("postgres_connect() syncs into a passed connection to the local database", {
  seen <- mock_sync(environment(), tables_to_pull = "s.t")

  expect_identical(sync(needed_tables = "s.t"), "local_con")
  expect_named(seen$pulls, "s.t")
})

test_that("a table that is only present locally gets no foreign key from a pulled table", {
  seen <- mock_sync(environment(), tables_to_pull = "s.child")

  sync(needed_tables = c("s.parent", "s.child"), update_local_tables = FALSE)

  expect_identical(seen$pulls$s.child$available_tables, character())
})

test_that("a table checked to be up to date still gets foreign keys from a pulled table", {
  seen <- mock_sync(environment(), tables_to_pull = "s.child")

  sync(needed_tables = c("s.parent", "s.child"), update_local_tables = TRUE)

  expect_identical(seen$pulls$s.child$available_tables, "s.parent")
})

test_that("postgres_connect() loads the other tables and then names the one that failed", {
  seen <- mock_sync(environment(), tables_to_pull = c("s.a", "s.b"), pull = function(table) {
    if (table == "s.a") {
      rlang::abort("failed", class = "billomatics_table_download_failed", table = table, passphrase = "kept")
    }
    "kept"
  })

  expect_error(sync(needed_tables = c("s.a", "s.b")), "1 table\\(s\\) could not be downloaded: s\\.a\\.")
  expect_identical(seen$pulls$s.b$preset_ssh_key, "kept")
  expect_identical(seen$pulls$s.b$available_tables, character())
})

test_that("the CREATE TABLE of a one-column table gets a data frame", {
  local_mocked_bindings(dbExecute = function(...) 0L, .package = "DBI")
  captured <- NULL
  local_mocked_bindings(generate_pg_create_table_simple = function(con, df, ...) {
    captured <<- df
    stop("captured")
  })

  expect_error(
    write_table_with_metadata("con", "s", "t", list(data = data.frame(v = c("a", "b")), metadata = list()),
                              available_tables = character()),
    "captured"
  )
  expect_s3_class(captured, "data.frame")
  expect_named(captured, "v")
})

test_that("a function definition runs as it is, with its plus signs", {
  executed <- character()
  local_mocked_bindings(dbExecute = function(conn, statement, ...) {
    executed <<- c(executed, statement)
    0L
  }, .package = "DBI")
  code <- "CREATE OR REPLACE FUNCTION public.add_one(x integer)\n RETURNS integer\n LANGUAGE sql\nAS $$ SELECT x + 1 $$"

  load_functions_to_new_db(data.frame(function_name = "add_one", function_code = code), con = "con")

  expect_identical(executed, code)
})

test_that("a function that fails to load is counted", {
  local_mocked_bindings(dbExecute = function(conn, statement, ...) {
    if (grepl("broken", statement)) stop("syntax error")
    0L
  }, .package = "DBI")
  functions <- data.frame(function_name = c("works", "broken"),
                          function_code = c("CREATE FUNCTION works() ...", "CREATE FUNCTION broken("))

  output <- capture.output(messages <- capture_messages(
    load_functions_to_new_db(functions, con = "con", verbose = TRUE)
  ))

  expect_match(output, "broken: syntax error", all = FALSE)
  expect_match(messages, "1 PostgreSQL functions loaded", all = FALSE)
  expect_match(messages, "1 functions failed to load", all = FALSE)
})

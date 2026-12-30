# The local sync of postgres_connect(), with SSH and the databases mocked.
# test-postgres_connect_sync_pg.R runs the same paths against a real PostgreSQL.

# What the server writes to stderr after a command: psql's exit status, and dd's count of the sent bytes
server_report <- function(output, status = 0) {
  sprintf("billomatics psql status %d\n0+1 records in\n0+1 records out\n%d bytes (1 kB) copied, 0.1 s, 1 kB/s\n",
          status, nchar(enc2utf8(output), "bytes"))
}

# The server's answer to a remote command, sent in pieces of a few bytes; stderr and ssh's status as given.
# `esc_at` is the piece before which the user presses Esc. As in ssh, the interrupt then waits: ssh asks for
# one only in a gap of the data, here after every 50 pieces, and then ends early with NULL
mock_table_copy <- function(env, csv, errors = server_report(csv), status = 0L, esc_at = 0) {
  testthat::skip_if_not_installed("ssh")
  sent <- new.env()
  sent$commands <- character()
  asks_in_gap <- function() {
    tryCatch({
      allowInterrupts(for (i in 1:3000) identity(i))
      FALSE
    }, interrupt = function(e) TRUE)
  }
  local_mocked_bindings(
    ssh_exec_wait = function(session, command, std_out, std_err) {
      sent$commands <- c(sent$commands, command)
      bytes <- charToRaw(enc2utf8(csv))
      pieces <- split(bytes, ceiling(seq_along(bytes) / 5))
      suspendInterrupts({
        for (i in seq_along(pieces)) {
          if (i == esc_at) rlang::interrupt()
          std_out(pieces[[i]])
          sent$pieces <- i
          if (i %% 50 == 0 && asks_in_gap()) return(NULL)
        }
        if (nzchar(errors)) std_err(charToRaw(errors))
      })
      status
    },
    .package = "ssh", .env = env
  )
  function(what = "commands") sent[[what]]
}

test_that("a table is downloaded with one COPY into the file, with its names quoted", {
  path <- withr::local_tempfile()
  row <- paste0("\"r\u00fc1\",", null_in_table_file)
  commands <- mock_table_copy(environment(), paste0(row, "\n"))

  download_table_via_ssh("s.Order Items", c("_id", "Order \"ID\""), path, "session")

  expect_identical(readLines(path, encoding = "UTF-8"), row)
  expect_identical(commands(), paste0(
    "{ psql \"service=studyflix\" -X -q -v ON_ERROR_STOP=1 <<'BILLOMATICS_SQL'\n",
    "COPY (SELECT \"_id\", \"Order \"\"ID\"\"\" FROM \"s\".\"Order Items\") ",
    "TO STDOUT WITH (FORMAT csv, FORCE_QUOTE *, NULL E'\\x01', ENCODING 'UTF8');\nBILLOMATICS_SQL\n",
    "echo \"billomatics psql status $?\" >&2; } | LC_ALL=C dd bs=65536"
  ))
})

test_that("every column of a very wide table is downloaded", {
  commands <- mock_table_copy(environment(), "\"a\"\n")
  columns <- paste0("a_column_with_a_rather_long_name_", 1:400)

  download_table_via_ssh("s.t", columns, withr::local_tempfile(), "session")

  expect_true(all(vapply(paste0("\"", columns, "\""), grepl, logical(1), x = commands(), fixed = TRUE)))
})

test_that("a download that fails says why", {
  download <- function() download_table_via_ssh("s.t", "id", withr::local_tempfile(), "session")

  mock_table_copy(environment(), "", errors = paste0("ERROR:  permission denied for table t\n", server_report("", 3)))
  expect_error(download(), "^the download failed: ERROR:  permission denied for table t$")

  mock_table_copy(environment(), "", errors = server_report("", 2))
  expect_error(download(), "psql ended with status 2")

  # A connection that breaks has no exit status, ssh gives -1, and the server's report is missing
  mock_table_copy(environment(), "\"1\"\n", errors = "", status = -1L)
  expect_error(download(), "the connection ended early")

  local_mocked_bindings(ssh_exec_wait = function(...) stop("session is closed"), .package = "ssh")
  expect_error(download(), "session is closed")
})

test_that("Esc during a download is an interrupt, not a failed table", {
  # ssh catches the interrupt and gives NULL
  mock_table_copy(environment(), "\"1\"\n", status = NULL)

  expect_true(is_interrupted(download_table_via_ssh("s.t", "id", withr::local_tempfile(), "session")))
})

test_that("Esc ends a download also while the data arrives without a gap", {
  sent <- mock_table_copy(environment(), strrep("\"1234\"\n", 200), esc_at = 20)
  path <- withr::local_tempfile()

  expect_true(is_interrupted(download_table_via_ssh("s.t", "id", path, "session")))
  # It is noticed after at most 4 more pieces, and nothing is written from then on
  expect_lte(file.size(path), 5 * (20 + 4))
  # ssh hears of it in the next gap, so the rest is not sent
  expect_identical(sent("pieces"), 50L)
})

test_that("Esc shortly before the end of the data ends the download, and only that", {
  # No gap comes any more, so ssh gives the status as after a success
  mock_table_copy(environment(), strrep("\"1234\"\n", 30), esc_at = 20)

  suspendInterrupts({
    finished <- receive_from_server("session", "psql", function(bytes) NULL)
    still_waits <- stop_requested()
  })

  expect_false(finished)
  expect_false(still_waits)
})

test_that("a waiting interrupt is found once, and none is made up", {
  expect_false(stop_requested())
  # Within suspendInterrupts(), rlang::interrupt() waits, as Esc does
  found <- suspendInterrupts({
    rlang::interrupt()
    c(stop_requested(), stop_requested())
  })
  expect_identical(found, c(TRUE, FALSE))
})

test_that("a download with a piece missing counts as failed", {
  # ssh drops a piece when an interrupt ends its callback, and goes on
  csv <- "\"1\"\n\"2\"\n\"3\"\n"
  mock_table_copy(environment(), "\"1\"\n\"3\"\n", errors = server_report(csv))

  expect_error(download_table_via_ssh("s.t", "id", withr::local_tempfile(), "session"),
               "the download failed: only 8 of 12 bytes arrived")
  expect_error(run_remote("session", "psql"), "the command on the server failed: only 8 of 12 bytes arrived")
})

test_that("the exit status and the byte count that a real shell and dd report are read", {
  bash <- Sys.which("bash")
  # On Windows, a bash in these folders is the one of WSL, which may have no Linux installed
  skip_if(bash == "" || grepl("system32|windowsapps", bash, ignore.case = TRUE), "there is no bash")
  run <- function(command) {
    result <- run_in_bash(bash, reporting_command(command))
    c(sent = length(result$stdout), read_server_report(result$stderr))
  }

  expect_identical(run("true"), list(sent = 0L, status = 0, bytes = 0, cause = ""))
  expect_identical(run("printf x"), list(sent = 1L, status = 0, bytes = 1, cause = ""))
  expect_identical(run("cat <<'EOF'\nline\nEOF"), list(sent = 5L, status = 0, bytes = 5, cause = ""))
  expect_identical(run("head -c 3000000 /dev/zero"), list(sent = 3000000L, status = 0, bytes = 3000000, cause = ""))
  # The status is the command's own, not that of dd behind it
  expect_identical(run("echo half; echo 'ERROR:  it failed' >&2; (exit 3)"),
                   list(sent = 5L, status = 3, bytes = 5, cause = "ERROR:  it failed"))
})

# ssh's answer to every other remote command
mock_remote_answer <- function(env, status, errors = "") {
  mock_table_copy(env, "", errors = errors, status = status)
}

test_that("Esc during any other remote command is an interrupt too", {
  mock_remote_answer(environment(), status = NULL)
  local_mocked_bindings(dbExistsTable = function(...) TRUE, .package = "DBI")

  expect_true(is_interrupted(get_table_metadata("s.t", "session")))
  expect_true(is_interrupted(test_view_or_table("session", "s.t")))
  expect_true(is_interrupted(get_requested_views("session", "s.v")))
  expect_true(is_interrupted(get_all_functions("session")))
  expect_true(is_interrupted(sync_schemas_to_local("con", "session")))
  expect_true(is_interrupted(check_tables_needs_update_batched(c("s.t", "s.u"), "con", "session")))
  local_mocked_bindings(connect_to_studyflix_ssh = function(...) list("session", "passphrase"))
  local_mocked_bindings(ssh_disconnect = function(...) NULL, .package = "ssh")
  expect_true(is_interrupted(production_view_definitions("s.v", NULL, "passphrase")))
})

test_that("a remote command that fails gives psql's error", {
  mock_remote_answer(environment(), 0L, paste0("ERROR:  permission denied for schema s\n", server_report("", 1)))
  expect_error(run_remote("session", "psql"),
               "the command on the server failed: ERROR:  permission denied for schema s$")

  mock_remote_answer(environment(), status = -1L)
  expect_error(run_remote("session", "psql"), "the command on the server failed: the connection ended early")
})

test_that("a file that a full disk cut short counts as a failed download", {
  mock_table_copy(environment(), "\"1\"\n")
  local_mocked_bindings(file.size = function(...) 2, .package = "base")

  expect_error(download_table_via_ssh("s.t", "id", withr::local_tempfile(), "session"), "only 2 of 4 bytes fit")
})

# Writes the text as a downloaded file into a mocked table; gives the pieces that were written
written_pieces <- function(text, columns, chunk_size = 10, env = parent.frame()) {
  path <- withr::local_tempfile(.local_envir = env)
  writeBin(charToRaw(enc2utf8(text)), path)
  pieces <- list()
  local_mocked_bindings(dbAppendTable = function(conn, name, value, ...) {
    pieces[[length(pieces) + 1]] <<- value
    nrow(value)
  }, .package = "DBI", .env = env)
  rows <- append_table_file("con", path, columns, chunk_size = chunk_size)
  list(rows = rows, pieces = pieces)
}

test_that("the values of a downloaded file reach the table as they are", {
  values <- c(NA, "", " ", "NULL", "NA", "\\N", "00123", "a,\"b\"", "l1\nl2\r\n", "\t", "\u00fc\u20ac", "0.10")
  text <- paste0(ifelse(is.na(values), "\001", paste0("\"", gsub("\"", "\"\"", values), "\"")), "\n", collapse = "")

  written <- written_pieces(text, "Order ID", chunk_size = 5)

  expect_equal(written$rows, length(values))
  expect_identical(lengths(lapply(written$pieces, `[[`, 1)), c(5L, 5L, 2L))
  expect_identical(do.call(rbind, written$pieces), data.frame("Order ID" = values, check.names = FALSE))
})

test_that("a downloaded file with a broken row is not written", {
  expect_error(written_pieces("\"1\",\"a\"\n\"2\"\n", c("id", "v")), "does not have one value per column")
})

test_that("a table is created with the types production has", {
  sql <- generate_pg_create_table_simple(
    DBI::ANSI(), schema = "s", table_name = "Order Items",
    data_types = data.frame(column_name = c("id", "Order ID", "amount", "tags", "doubled"),
                            data_type = c("integer", "character varying(10)", "numeric(12,2)", "text[]", "numeric")),
    generated_cols = data.frame(column_name = "doubled", generation_expression = "(amount * 2)")
  )

  expect_identical(as.character(sql), paste(
    "CREATE TABLE \"s\".\"Order Items\" (",
    "  \"id\" integer,",
    "  \"Order ID\" character varying(10),",
    "  \"amount\" numeric(12,2),",
    "  \"tags\" text[],",
    "  \"doubled\" numeric GENERATED ALWAYS AS ((amount * 2)) STORED",
    ");", sep = "\n"
  ))
})

# The mocks for one postgres_pull_production_tables() call whose download works or fails
mock_pull <- function(env, downloads = TRUE) {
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
    get_table_metadata = function(...) {
      list(data_types = data.frame(column_name = c("id", "doubled"), data_type = "integer"),
           generated_columns = data.frame(column_name = "doubled", generation_expression = "(id * 2)"))
    },
    download_table_via_ssh = function(table, columns, path, ssh_session) {
      calls$columns <- columns
      if (!downloads) stop("the download failed: no space")
    },
    write_table_with_metadata = function(schema, table_name, ...) {
      calls$written <- c(calls$written, paste0(schema, ".", table_name))
    },
    .env = env
  )
  local_mocked_bindings(dbExecute = function(...) 0L, .package = "DBI", .env = env)
  local_mocked_bindings(ssh_disconnect = function(...) NULL, .package = "ssh", .env = env)
  calls
}

test_that("pulling a table runs in a session that is not interactive", {
  calls <- mock_pull(environment())

  pulled <- postgres_pull_production_tables("s.t", local_con = "con", load_functions_to_db = FALSE)

  expect_identical(pulled, list(passphrase = "passphrase"))
  expect_identical(calls$connected, 1)
  expect_identical(calls$written, "s.t")
  # PostgreSQL calculates a generated column itself
  expect_identical(calls$columns, "id")
})

test_that("a table that fails to download stops the pull and keeps the passphrase", {
  calls <- mock_pull(environment(), downloads = FALSE)

  expect_message(failure <- expect_error(
    postgres_pull_production_tables("s.t", local_con = "con", load_functions_to_db = FALSE),
    class = "billomatics_table_failed"
  ), "s.t could not be synced: the download failed: no space")

  expect_identical(failure$table, "s.t")
  expect_identical(failure$passphrase, "passphrase")
  expect_identical(calls$written, character())
})

# postgres_connect() in interactive mode on a local connection, with the pull mocked
mock_sync <- function(env, database = "studyflix_local", tables_to_pull = character(), has_lock = TRUE,
                      pull = function(table, ...) list(passphrase = "passphrase")) {
  testthat::skip_if_not_installed("ssh")
  seen <- new.env()
  seen$pulls <- list()
  local_mocked_bindings(
    dbGetQuery = function(conn, statement, ...) {
      if (grepl("current_database", statement, fixed = TRUE)) return(data.frame(db = database))
      data.frame(name = character(), definition = character())
    },
    .package = "DBI", .env = env
  )
  local_mocked_bindings(ssh_disconnect = function(...) NULL, .package = "ssh", .env = env)
  local_mocked_bindings(
    connect_to_studyflix_ssh = function(...) list("session", "passphrase"),
    postgres_get_tables_to_pull = function(...) tables_to_pull,
    postgres_pull_production_tables = function(table, preset_ssh_key, available_tables, keep_local_only, ...) {
      seen$pulls[[table]] <- list(preset_ssh_key = preset_ssh_key, available_tables = available_tables,
                                  keep_local_only = keep_local_only)
      pull(table)
    },
    postgres_restart_identities = function(...) NULL,
    create_local_copy_records = function(...) NULL,
    drop_new_table = function(...) NULL,
    try_sync_lock = function(...) TRUE,
    has_sync_lock = function(...) has_lock,
    has_dropped_views = function(...) FALSE,
    set_lock_timeout = function(...) NULL,
    .env = env
  )
  seen
}

sync <- function(...) {
  suppressMessages(postgres_connect(con = "local_con", force_interactive = TRUE, ...))
}

test_that("postgres_connect() connects to production with the certificate it is given", {
  seen <- new.env()
  local_mocked_bindings(postgres_connect_intern_function = function(ssl_cert_path, ...) {
    seen$ssl_cert_path <- ssl_cert_path
    "con"
  })

  quietly(postgres_connect(postgres_keys = list(), ssl_cert_path = "own.pem", force_interactive = FALSE))

  expect_identical(seen$ssl_cert_path, "own.pem")
})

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
  expect_true(seen$pulls$s.child$keep_local_only)
})

test_that("a table checked to be up to date still gets foreign keys from a pulled table", {
  seen <- mock_sync(environment(), tables_to_pull = "s.child")

  sync(needed_tables = c("s.parent", "s.child"), update_local_tables = TRUE)

  expect_identical(seen$pulls$s.child$available_tables, "s.parent")
  expect_false(seen$pulls$s.child$keep_local_only)
})

test_that("postgres_connect() loads the other tables and then names the one that failed", {
  seen <- mock_sync(environment(), tables_to_pull = c("s.a", "s.b"), pull = function(table) {
    if (table == "s.a") {
      rlang::abort("failed", class = "billomatics_table_failed", table = table, passphrase = "kept")
    }
    list(passphrase = "kept")
  })

  expect_error(sync(needed_tables = c("s.a", "s.b")), "1 table\\(s\\) could not be synced: s\\.a\\.")
  expect_identical(seen$pulls$s.b$preset_ssh_key, "kept")
  expect_identical(seen$pulls$s.b$available_tables, character())
})

test_that("a table that fails ends the call when the local connection, and the lock with it, is lost", {
  seen <- mock_sync(environment(), tables_to_pull = c("s.a", "s.b"), has_lock = FALSE, pull = function(table) {
    rlang::abort("failed", class = "billomatics_table_failed", table = table, passphrase = "kept")
  })

  expect_error(sync(needed_tables = c("s.a", "s.b")), "The connection to the local database was lost")
  expect_named(seen$pulls, "s.a")
})

test_that("a table that only a view reads can fail without stopping the call", {
  seen <- mock_sync(environment(), tables_to_pull = c("s.under_v", "s.b"), pull = function(table) {
    if (table == "s.under_v") {
      rlang::abort("failed", class = "billomatics_table_failed", table = table, passphrase = "kept")
    }
    list(passphrase = "kept")
  })

  expect_message(postgres_connect(con = "local_con", force_interactive = TRUE, needed_tables = c("s.v", "s.b")),
                 "s.under_v could not be renewed; its older local copy is kept")
  expect_named(seen$pulls, c("s.under_v", "s.b"))
  expect_identical(seen$pulls$s.b$preset_ssh_key, "kept")
  expect_identical(seen$pulls$s.b$available_tables, character())
})

# A local database whose views, all in the schema s, the sync has dropped. A statement with the word
# "broken" fails; the definitions that are kept, and the views that production is asked for, are recorded
mock_dropped_views <- function(env, definitions) {
  state <- new.env()
  state$relations <- state$kept <- state$asked <- character()
  local_mocked_bindings(
    dbGetQuery = function(conn, statement, ...) {
      if (grepl("current_database", statement, fixed = TRUE)) return(data.frame(db = "studyflix_local"))
      if (grepl("is_table", statement, fixed = TRUE)) {
        return(data.frame(name = state$relations, is_table = rep(FALSE, length(state$relations))))
      }
      views <- data.frame(name = paste0("s.", names(definitions)))
      views$definition <- sprintf("CREATE OR REPLACE VIEW \"s\".\"%s\" AS %s", names(definitions), definitions)
      # All views, or the one that the query names at its end
      if (!grepl("|| viewname = ", statement, fixed = TRUE)) return(views)
      views[endsWith(statement, paste0("'", views$name, "'")), ]
    },
    dbQuoteString = function(conn, x, ...) paste0("'", x, "'"),
    dbExecute = function(conn, statement, ...) {
      if (grepl("broken", statement)) stop("jsonb ~~ text")
      state$relations <- union(state$relations, sub("^CREATE OR REPLACE VIEW \"s\"\\.\"(\\w+)\" .*", "s.\\1", statement))
      0L
    },
    .package = "DBI", .env = env
  )
  local_mocked_bindings(
    keep_dropped_view = function(con, name, sql, ...) {
      is_new <- !name %in% state$kept
      state$kept <- union(state$kept, name)
      is_new
    },
    forget_dropped_view = function(con, name, sql) state$kept <- setdiff(state$kept, name),
    production_view_definitions = function(names, ssh_key_path, passphrase) {
      state$asked <- c(state$asked, names)
      data.frame(name = character(), sql = character())
    },
    local_copies_to_renew = function(...) character(),
    .env = env
  )
  state
}

test_that("a needed view that its local definition cannot bring back is taken from production", {
  seen <- mock_sync(environment(), tables_to_pull = "s.t", pull = function(table) {
    if (table == "s.only_local") {
      rlang::abort("failed", class = "billomatics_table_failed", table = table, passphrase = "passphrase")
    }
    list(passphrase = "passphrase",
         view_sql = if (table == "s.needed") "CREATE OR REPLACE VIEW \"s\".\"needed\" AS SELECT 2")
  })
  state <- mock_dropped_views(environment(), c(only_local = "broken", needed = "broken", own = "broken",
                                               fine = "SELECT 1"))

  messages <- capture_messages(expect_error(
    postgres_connect(con = "local_con", force_interactive = TRUE,
                     needed_tables = c("s.t", "s.only_local", "s.needed", "s.fine")),
    "1 view(s) could not be created: s.only_local. The other", fixed = TRUE
  ))

  expect_named(seen$pulls, c("s.t", "s.only_local", "s.needed"))
  expect_identical(seen$pulls$s.needed$preset_ssh_key, "passphrase")
  # Production is asked once for a view that is not listed, and only for its definition
  expect_identical(state$asked, "s.own")
  expect_setequal(state$relations, c("s.needed", "s.fine"))
  # No local definition gets lost, also when production's takes its place
  expect_setequal(state$kept, c("s.only_local", "s.needed", "s.own"))
  for (view in c("s.own", "s.only_local")) {
    expect_match(messages, sprintf("View %s could not be created: jsonb ~~ text", view), fixed = TRUE, all = FALSE)
  }
  expect_match(messages, "View s.needed: its local definition no longer fits", fixed = TRUE, all = FALSE)
})

test_that("an interrupted download stops the call and brings the dropped views back", {
  seen <- mock_sync(environment(), tables_to_pull = c("s.a", "s.b"), pull = function(table) {
    state$kept_at_download <- state$kept
    stop_interrupted()
  })
  state <- mock_dropped_views(environment(), c(own = "broken", fine = "SELECT 1"))

  messages <- capture_messages(tryCatch({
    postgres_connect(con = "local_con", force_interactive = TRUE, needed_tables = c("s.a", "s.b"))
    fail("The call went on")
  }, interrupt = function(e) NULL))

  expect_named(seen$pulls, "s.a")
  # Closing R runs no more code, so all definitions are kept before the first table is replaced
  expect_setequal(state$kept_at_download, c("s.own", "s.fine"))
  expect_identical(state$relations, "s.fine")
  expect_identical(state$kept, "s.own")
  expect_match(messages, "View s.own could not be created", all = FALSE)
})

test_that("a second Esc while the dropped views come back loses none of them", {
  mock_sync(environment(), tables_to_pull = c("s.a", "s.b"), pull = function(table) stop_interrupted())
  state <- mock_dropped_views(environment(), c(own = "broken", fine = "SELECT 1", last = "SELECT 2"))
  relations <- local_relations
  state$esc <- TRUE
  local_mocked_bindings(local_relations = function(con) {
    if (state$esc) {
      state$esc <- FALSE
      rlang::interrupt()
    }
    relations(con)
  })

  # The second Esc waits until the views are there; R lets it through while the call ends or at Sys.sleep().
  # Not is_interrupted(): an Esc while capture.output() ends would leave the output diverted
  tryCatch({
    tryCatch(sync(needed_tables = c("s.a", "s.b")), interrupt = function(e) NULL)
    Sys.sleep(0.1)
  }, interrupt = function(e) NULL)

  expect_false(state$esc)
  expect_setequal(state$relations, c("s.fine", "s.last"))
  expect_identical(state$kept, "s.own")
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

test_that("a statement that another program holds up is recognised, in English and in German", {
  expect_true(is_lock_timeout("Failed to prepare query : ERROR:  canceling statement due to lock timeout"))
  expect_true(is_lock_timeout(
    "Failed to prepare query : FEHLER:  storniere Anfrage wegen Zeit\u00fcberschreitung einer Sperre"
  ))
  expect_true(is_lock_timeout("Failed to fetch row : ERROR:  deadlock detected"))
  expect_true(is_lock_timeout("Failed to fetch row : FEHLER:  Verklemmung (Deadlock) entdeckt"))
  expect_true(is_lock_timeout(paste("ERROR: ", table_in_use)))

  expect_false(is_lock_timeout("ERROR:  canceling statement due to statement timeout"))
  expect_false(is_lock_timeout("FEHLER:  storniere Anfrage wegen Zeit\u00fcberschreitung der Anfrage"))
  expect_false(is_lock_timeout("ERROR:  relation \"s.deadlock\" does not exist"))
})

test_that("when_free() tries again until the statement goes through, and passes on every other error", {
  seen <- new.env()
  seen$pauses <- 0
  local_mocked_bindings(pause_for_sync = function() seen$pauses <- seen$pauses + 1)
  run <- function() if (seen$pauses < 2) stop("ERROR:  canceling statement due to lock timeout") else "done"

  messages <- testthat::capture_messages(expect_identical(when_free("con", run, reason = "Wait."), "done"))

  expect_length(messages, 1)
  expect_identical(seen$pauses, 2)
  expect_null(when_free("con", function() NULL))
  expect_error(when_free("con", function() stop("no such table")), "no such table")
})

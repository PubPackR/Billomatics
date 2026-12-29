# The local sync of postgres_connect() against a real PostgreSQL; see helper-postgres.R for the setup.
# For the download, the test server is also the production side: ssh::ssh_exec_internal() and
# ssh::ssh_exec_wait() run the remote psql command in a local bash, through a pg service file that
# points at the test server. So a pull reads a table and then replaces it with its own copy.

quietly <- function(expr) {
  utils::capture.output(result <- suppressMessages(expr))
  invisible(result)
}

# Runs a remote command in bash. `during` is called once after the first bytes of the output, while
# the command still runs: a table larger than the pipe's buffers is then in the middle of its COPY.
run_in_bash <- function(bash, command, during = NULL) {
  script <- tempfile(fileext = ".sh")
  wrapper <- tempfile(fileext = ".sh")
  errors <- tempfile()
  status <- tempfile()
  on.exit(unlink(c(script, wrapper, errors, status)))
  bash_path <- function(path) shQuote(normalizePath(path, winslash = "/", mustWork = FALSE), type = "sh")
  writeBin(charToRaw(enc2utf8(command)), script)
  writeBin(charToRaw(sprintf("bash %s 2> %s\necho $? > %s\n", bash_path(script), bash_path(errors),
                             bash_path(status))), wrapper)
  bash_call <- paste(shQuote(bash), shQuote(wrapper))
  # cmd.exe strips the first and the last quote of a command
  if (.Platform$OS.type == "windows") bash_call <- paste0("\"", bash_call, "\"")
  output <- pipe(bash_call, open = "rb")
  received <- list(readBin(output, "raw", 1000))
  if (!is.null(during) && length(received[[1]]) > 0) during()
  repeat {
    bytes <- readBin(output, "raw", 65536)
    if (length(bytes) == 0) break
    received[[length(received) + 1]] <- bytes
  }
  close(output)
  bytes <- unlist(received)
  # psql on Windows ends its lines with CRLF; the production host writes LF
  if (.Platform$OS.type == "windows" && length(bytes) > 1) {
    before_lf <- which(bytes == as.raw(10)) - 1
    before_lf <- before_lf[before_lf > 0]
    drop <- before_lf[bytes[before_lf] == as.raw(13)]
    if (length(drop) > 0) bytes <- bytes[-drop]
  }
  list(status = as.integer(readLines(status)), stdout = as.raw(bytes), stderr = readBin(errors, "raw", 1e5))
}

# Returns the commands sent so far. `during` runs once, inside the first COPY of a table's rows
local_remote_psql <- function(env = parent.frame(), during = NULL) {
  testthat::skip_if_not_installed("ssh")
  bash <- Sys.which("bash")
  psql <- Sys.which("psql")
  testthat::skip_if(bash == "" || psql == "", "bash and psql are not on the PATH")
  service_file <- withr::local_tempfile(fileext = ".conf", .local_envir = env)
  writeLines(c("[studyflix]", "host=localhost", paste0("port=", Sys.getenv("BILLOMATICS_TEST_PG_PORT")),
               "user=postgres", "dbname=postgres"), service_file)
  # The sessions on the production host run in UTC; the update check compares clock times
  withr::local_envvar(PGSERVICEFILE = service_file, PGCLIENTENCODING = "UTF8", PGTZ = "UTC", .local_envir = env)
  sent <- new.env()
  sent$commands <- character()
  run <- function(command) {
    sent$commands <- c(sent$commands, command)
    # Metadata queries are COPYs too; only the table's own rows count
    copies_rows <- grepl("copy \\(select", command, ignore.case = TRUE) && !grepl("information_schema", command)
    hook <- if (copies_rows) during
    if (copies_rows) during <<- NULL
    run_in_bash(bash, command, hook)
  }
  local_mocked_bindings(
    ssh_exec_internal = function(session, command, ...) {
      result <- run(command)
      if (result$status != 0) stop(rawToChar(result$stderr))
      result
    },
    ssh_exec_wait = function(session, command, std_out, std_err) {
      result <- run(command)
      starts <- seq(1, by = 30000, length.out = ceiling(length(result$stdout) / 30000))
      for (start in starts) std_out(result$stdout[start:min(start + 29999, length(result$stdout))])
      if (length(result$stderr) > 0) std_err(result$stderr)
      result$status
    },
    ssh_disconnect = function(...) NULL,
    .package = "ssh", .env = env
  )
  local_mocked_bindings(connect_to_studyflix_ssh = function(...) list("session", "passphrase"), .env = env)
  function() sent$commands
}

pull <- function(db, table, ...) {
  quietly(postgres_pull_production_tables(paste0(db$schema, ".", table), local_con = db$con,
                                          load_functions_to_db = FALSE, ...))
}

# Row count and checksum of a table's rows as text, whatever their order
table_content <- function(db, table) {
  DBI::dbGetQuery(db$con, glue::glue(
    "SELECT count(*)::int AS rows, md5(string_agg(t::text, '|' ORDER BY t::text)) AS content ",
    "FROM {db$schema}.\"{table}\" t"
  ))
}

column_types <- function(db, table) {
  DBI::dbGetQuery(db$con, glue::glue(
    "SELECT attname, format_type(atttypid, atttypmod) AS type FROM pg_attribute ",
    "WHERE attrelid = '{db$schema}.\"{table}\"'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum"
  ))
}

copy_files <- function() list.files(tempdir(), pattern = "^billomatics_copy_")

test_that("a pulled table has the same rows, values and column types as on production", {
  db <- local_test_schema()
  local_remote_psql()
  s <- db$schema
  DBI::dbExecute(db$con, glue::glue("
    CREATE TABLE {s}.all_types (
      id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, small smallint, whole integer, amount numeric(12,2),
      exact numeric, r real, d double precision, flag boolean, code varchar(10), fixed char(4), ref uuid,
      payload jsonb, raw_payload json, tags text[], numbers integer[], day date, at_time time, at_timetz timetz,
      valid_to timestamp, seen_at timestamptz, took interval, bytes bytea, address inet,
      doubled integer GENERATED ALWAYS AS (whole * 2) STORED, note text,
      labels text[] DEFAULT '{{}}'::text[])
  "))
  DBI::dbExecute(db$con, glue::glue("
    INSERT INTO {s}.all_types (small, whole, amount, exact, r, d, flag, code, fixed, ref, payload, raw_payload, tags,
      numbers, day, at_time, at_timetz, valid_to, seen_at, took, bytes, address, note) VALUES
    (3, 7, 1234567.10, 12345678901234567.89, 1.1, 0.1, true, '00123', 'ab', '6f0c7bde-2c5e-4c86-9c7e-0c3b1d3f2a11',
     '{{\"a\": [1, 2]}}', '{{\"b\":  1}}', '{{a,\"b,c\",NULL,\"\"}}', '{{1,2}}', '2026-12-29', '08:00:00.5',
     '08:00:00+02', '2026-12-31 23:59:59.999999', '2026-07-01 08:00:00.123456+02', '1 mon 2 days 03:04:05.6',
     '\\x00ff0a', '10.0.0.0/8', E'l1\\nl2\\r\\n\\ttab \\\\ \"quoted\"'),
    (-1, 0, 0.10, 'NaN', 'NaN', '-Infinity', false, '', '', NULL, 'null', '\"\\\\u00fc\"', '{{}}', NULL, 'infinity',
     NULL, NULL, 'infinity', '-infinity', '-1 day', '', NULL, ' '),
    (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
     NULL, NULL, NULL, NULL),
    (1, 1, 1, 1, 1, 1, true, 'NULL', 'NA', NULL, '1', '1', '{{NULL}}', '{{}}', '2024-02-29', '24:00', '00:00Z',
     '2026-03-29 02:30:00', '2026-03-29 02:30:00+00', '0', '\\x5c4e', '::1', E'\\\\N')
  "))
  before <- table_content(db, "all_types")
  types <- column_types(db, "all_types")

  pull(db, "all_types")

  expect_identical(table_content(db, "all_types"), before)
  expect_identical(column_types(db, "all_types"), types)
  added <- DBI::dbGetQuery(db$con, glue::glue(
    "INSERT INTO {s}.all_types (whole) VALUES (4) RETURNING id::int AS id, doubled, labels::text AS labels"
  ))
  expect_identical(added, data.frame(id = 5L, doubled = 8L, labels = "{}"))
})

test_that("a pulled table without a primary key has every row once", {
  db <- local_test_schema()
  commands <- local_remote_psql()
  DBI::dbExecute(db$con, glue::glue(
    "CREATE TABLE {db$schema}.no_pk AS SELECT (g % 7) AS grp, g AS val, repeat('x', 40) AS pad ",
    "FROM generate_series(1, 40000) g"
  ))
  before <- table_content(db, "no_pk")

  pull(db, "no_pk")

  expect_identical(table_content(db, "no_pk"), before)
})

test_that("rows added on production during the download do not change the copy", {
  db <- local_test_schema()
  s <- db$schema
  DBI::dbExecute(db$con, glue::glue(
    "CREATE TABLE {s}.calls (lead_id int, call_id int, pad text, PRIMARY KEY (lead_id, call_id))"
  ))
  DBI::dbExecute(db$con, glue::glue(
    "INSERT INTO {s}.calls SELECT g % 50, g, repeat('y', 200) FROM generate_series(1, 40000) g ORDER BY md5(g::text)"
  ))
  added <- 0
  local_remote_psql(during = function() {
    added <<- DBI::dbExecute(db$con, glue::glue(
      "INSERT INTO {s}.calls SELECT -1, 100000 + g, 'new' FROM generate_series(1, 500) g"
    ))
  })
  before <- table_content(db, "calls")

  pull(db, "calls")

  expect_equal(added, 500)
  expect_identical(table_content(db, "calls"), before)
})

test_that("a table and columns whose names need quotes are pulled", {
  db <- local_test_schema()
  local_remote_psql()
  DBI::dbExecute(db$con, glue::glue(
    "CREATE TABLE {db$schema}.\"Order Items\" (\"Order ID\" text PRIMARY KEY, \"select\" int, updated_at timestamptz)"
  ))
  DBI::dbExecute(db$con, glue::glue(
    "INSERT INTO {db$schema}.\"Order Items\" VALUES ('A-1', 1, '2026-12-29 08:00:00.999999+00'), ('A 2', NULL, NULL)"
  ))
  before <- table_content(db, "Order Items")

  pull(db, "Order Items")

  expect_identical(table_content(db, "Order Items"), before)
  table <- paste0(db$schema, ".Order Items")
  expect_identical(check_tables_needs_update_batched(table, db$con, "session"), stats::setNames(list(FALSE), table))
})

test_that("the downloaded file is deleted after a success and after each kind of failure", {
  db <- local_test_schema()
  local_remote_psql()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.people AS SELECT g AS id FROM generate_series(1, 50) g"))
  before <- table_content(db, "people")

  pull(db, "people")
  expect_identical(copy_files(), character())

  # The download fails: the table of the last sync stays
  local({
    local_mocked_bindings(remote_psql = function(psql_args) {
      if (grepl("COPY (SELECT \"id\"", psql_args, fixed = TRUE)) "echo half; echo 'ERROR: no connection' >&2; exit 2"
      else paste("psql \"service=studyflix\"", psql_args)
    })
    expect_error(pull(db, "people"), class = "billomatics_table_download_failed")
  })
  expect_identical(copy_files(), character())
  expect_identical(table_content(db, "people"), before)

  # Writing fails
  local({
    local_mocked_bindings(dbAppendTable = function(...) stop("disk full"), .package = "DBI")
    expect_error(pull(db, "people"), "people could not be written.*disk full")
  })
  expect_identical(copy_files(), character())
})

test_that("a pulled table keeps its NULLs, empty strings, column names and serial sequence", {
  db <- local_test_schema()
  local_remote_psql()
  s <- db$schema
  DBI::dbExecute(db$con, glue::glue("CREATE SEQUENCE {s}.legacy_counter_seq"))
  DBI::dbExecute(db$con, glue::glue(
    "CREATE TABLE {s}.orders (id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, \"Order ID\" text, ",
    "note text, nr integer NOT NULL DEFAULT nextval('{s}.legacy_counter_seq'::regclass))"
  ))
  DBI::dbExecute(db$con, glue::glue(
    "INSERT INTO {s}.orders (\"Order ID\", note, nr) VALUES ('A-1', NULL, 7), ('A-2', '', 8), ('A 3', 'x,y', 9)"
  ))
  read_orders <- function() DBI::dbGetQuery(db$con, glue::glue("SELECT * FROM {s}.orders ORDER BY id"))
  before <- read_orders()

  quietly(postgres_pull_production_tables(paste0(s, ".orders"), local_con = db$con, load_functions_to_db = FALSE))

  expect_equal(read_orders(), before)
  next_nr <- DBI::dbGetQuery(db$con, glue::glue("INSERT INTO {s}.orders (\"Order ID\") VALUES ('A-4') RETURNING nr"))
  expect_identical(next_nr$nr, 10L)
})

test_that("a pulled one-column table keeps its empty strings and NULLs", {
  db <- local_test_schema()
  local_remote_psql()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.tags (v text)"))
  DBI::dbExecute(db$con, glue::glue("INSERT INTO {db$schema}.tags VALUES ('a'), (''), (NULL), ('b'), ('')"))

  pull(db, "tags")

  pulled <- DBI::dbGetQuery(db$con, glue::glue("SELECT v FROM {db$schema}.tags ORDER BY v"))$v
  expect_identical(pulled, c("", "", "a", "b", NA))
})

test_that("a pulled empty table has its columns and no rows", {
  db <- local_test_schema()
  local_remote_psql()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.nothing (id int PRIMARY KEY, payload jsonb)"))
  types <- column_types(db, "nothing")

  pull(db, "nothing")

  expect_identical(table_content(db, "nothing")$rows, 0L)
  expect_identical(column_types(db, "nothing"), types)
})

tables_to_pull <- function(db, tables, ...) {
  quietly(postgres_get_tables_to_pull(paste0(db$schema, ".", tables), db$con, ...))
}

test_that("a table copied by an older version is downloaded once more, in both modes", {
  db <- local_test_schema()
  local_remote_psql()
  DBI::dbExecute(db$con, glue::glue(
    "CREATE TABLE {db$schema}.leads AS SELECT g AS id, timestamptz '2026-12-29 08:00:00.5+00' AS updated_at ",
    "FROM generate_series(1, 5) g"
  ))
  leads <- paste0(db$schema, ".leads")

  expect_identical(tables_to_pull(db, "leads", update_local_tables = FALSE), leads)
  expect_identical(tables_to_pull(db, "leads", update_local_tables = TRUE, ssh_session = "session"), leads)

  pull(db, "leads")

  expect_identical(tables_to_pull(db, "leads", update_local_tables = FALSE), character())
  expect_null(tables_to_pull(db, "leads", update_local_tables = TRUE, ssh_session = "session"))
})

test_that("a table whose writing was interrupted is downloaded again by the next call", {
  db <- local_test_schema()
  local_remote_psql()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.leads AS SELECT g AS id FROM generate_series(1, 5) g"))
  pull(db, "leads")

  local({
    local_mocked_bindings(dbAppendTable = function(...) stop("interrupted"), .package = "DBI")
    expect_error(pull(db, "leads"), "interrupted")
  })

  expect_identical(tables_to_pull(db, "leads", update_local_tables = FALSE), paste0(db$schema, ".leads"))
})

test_that("a local view is not downloaded again", {
  db <- local_test_schema()
  DBI::dbExecute(db$con, glue::glue("CREATE VIEW {db$schema}.v AS SELECT 1 AS n"))

  expect_identical(tables_to_pull(db, "v", update_local_tables = FALSE), character())
})

test_that("a table that is only local is kept when asked for, and is a failed download otherwise", {
  db <- local_test_schema()
  local_remote_psql()
  DBI::dbExecute(db$con, glue::glue("CREATE TABLE {db$schema}.not_deployed AS SELECT 1 AS id"))
  before <- table_content(db, "not_deployed")
  # Production answers with no columns for it
  answers <- get_table_metadata
  local_mocked_bindings(get_table_metadata = function(table, ssh_session) {
    answers(paste0(table, "_unknown"), ssh_session)
  })

  expect_error(pull(db, "not_deployed"), class = "billomatics_table_download_failed")
  expect_identical(tables_to_pull(db, "not_deployed", update_local_tables = FALSE), paste0(db$schema, ".not_deployed"))
  pull(db, "not_deployed", keep_local_only = TRUE)

  expect_identical(table_content(db, "not_deployed"), before)
  expect_identical(tables_to_pull(db, "not_deployed", update_local_tables = FALSE), character())
  expect_error(pull(db, "nowhere", keep_local_only = TRUE), class = "billomatics_table_download_failed")
})

# A file as download_table_via_ssh() writes it
local_table_file <- function(data, env = parent.frame()) {
  path <- withr::local_tempfile(fileext = ".csv", .local_envir = env)
  target <- file(path, open = "wb")
  utils::write.table(data, target, sep = ",", na = null_in_table_file, qmethod = "double",
                     row.names = FALSE, col.names = FALSE)
  close(target)
  path
}

# A table whose column nr takes its default from the sequence t_nr_seq
write_serial_table <- function(db, data) {
  metadata <- list(
    default_values = data.frame(column_name = "nr",
                                column_default = glue::glue("nextval('{db$schema}.t_nr_seq'::regclass)")),
    data_types = data.frame(column_name = c("nr", "label"), data_type = c("integer", "text"))
  )
  quietly(write_table_with_metadata(db$con, db$schema, "t", local_table_file(data), names(data), metadata,
                                    available_tables = character()))
}

next_value <- function(db) {
  as.numeric(DBI::dbGetQuery(db$con, glue::glue("SELECT nextval('{db$schema}.t_nr_seq') AS n"))$n)
}

test_that("a serial column's sequence continues after the highest written value", {
  db <- local_test_schema()

  write_serial_table(db, data.frame(nr = c(3L, 1L, 2L), label = "x"))

  expect_identical(next_value(db), 4)
})

test_that("a serial column's sequence starts at 1 in an empty table", {
  db <- local_test_schema()

  write_serial_table(db, data.frame(nr = integer(), label = character()))

  expect_identical(next_value(db), 1)
})

test_that("a function whose code has a plus sign is created", {
  db <- local_test_schema()
  code <- glue::glue("CREATE OR REPLACE FUNCTION {db$schema}.add_one(x integer)\n RETURNS integer\n LANGUAGE sql\n",
                     "AS $function$ SELECT x + 1 $function$")

  load_functions_to_new_db(data.frame(function_name = "add_one", function_code = code), con = db$con)

  expect_identical(DBI::dbGetQuery(db$con, glue::glue("SELECT {db$schema}.add_one(1) AS n"))$n, 2L)
})

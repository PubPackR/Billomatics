# postgres_connect() between two databases of a real PostgreSQL: older local copies with other column
# types, and the views on them; see helper-postgres.R and helper-remote_psql.R for the setup.

# Runs each statement in one of the databases; {s} is the test's schema
run_sql <- function(con, db, ...) {
  s <- db$schema
  for (statement in c(...)) DBI::dbExecute(con, glue::glue(statement))
}

# Calls postgres_connect() for tables of the test's schema; gives its messages
sync_both <- function(db, ...) {
  utils::capture.output(messages <- testthat::capture_messages(
    postgres_connect(con = db$con, local_dbname = "postgres", force_interactive = TRUE,
                     needed_tables = paste0(db$schema, ".", c(...)))
  ))
  messages
}

rows_of <- function(db, table) DBI::dbGetQuery(db$con, glue::glue("SELECT * FROM {db$schema}.{table}"))

ref_type <- function(db, table) {
  DBI::dbGetQuery(db$con, glue::glue("SELECT pg_typeof(ref)::text AS type FROM {db$schema}.{table}"))$type
}

local_views <- function(db) {
  DBI::dbGetQuery(db$con, sprintf("SELECT viewname FROM pg_views WHERE schemaname = '%s' ORDER BY 1", db$schema))$viewname
}

dropped_definitions <- function(db, view) {
  DBI::dbGetQuery(db$con, sprintf(
    "SELECT definition FROM billomatics_sync.dropped_views WHERE view_name = '%s.%s'", db$schema, view
  ))$definition
}

# leads and calls have a uuid and a jsonb column on production, which an older version copied as text
local_older_copies <- function(env = parent.frame()) {
  db <- local_test_schema(env)
  production <- local_production(db, env)
  row <- "VALUES (1, '6f0c7bde-2c5e-4c86-9c7e-0c3b1d3f2a11', '{{\"kind\": \"a\"}}')"
  for (table in c("leads", "calls")) {
    run_sql(production, db, paste0("CREATE TABLE {s}.", table, " (id int PRIMARY KEY, ref uuid, payload jsonb)"),
            paste0("INSERT INTO {s}.", table, " ", row))
    run_sql(db$con, db, paste0("CREATE TABLE {s}.", table, " (id int, ref text, payload text)"),
            paste0("INSERT INTO {s}.", table, " ", row))
  }
  list(local = db, production = production)
}

both_sides <- function(sides, ...) {
  run_sql(sides$production, sides$local, ...)
  run_sql(sides$local$con, sides$local, ...)
}

test_that("the older tables under a needed view are renewed with it", {
  sides <- local_older_copies()
  both_sides(sides, "CREATE VIEW {s}.pairs AS SELECT l.id FROM {s}.leads l JOIN {s}.calls c ON l.ref = c.ref",
             "CREATE VIEW {s}.pairs_top AS SELECT id FROM {s}.pairs")

  sync_both(sides$local, "leads", "pairs_top")

  expect_identical(rows_of(sides$local, "pairs_top")$id, 1L)
  expect_identical(ref_type(sides$local, "calls"), "uuid")
})

test_that("a table that only a local view reads is kept in both modes", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE TABLE {s}.mine AS SELECT 7 AS n",
          "CREATE VIEW {s}.pairs AS SELECT n AS id FROM {s}.mine")
  run_sql(sides$production, sides$local, "CREATE VIEW {s}.pairs AS SELECT id FROM {s}.leads")

  utils::capture.output(suppressMessages(
    postgres_connect(con = sides$local$con, local_dbname = "postgres", force_interactive = TRUE,
                     needed_tables = paste0(sides$local$schema, c(".leads", ".pairs")), update_local_tables = TRUE)
  ))

  expect_identical(rows_of(sides$local, "mine")$n, 7L)
  expect_identical(rows_of(sides$local, "pairs")$id, 1L)
})

test_that("a view that no longer fits gets production's definition, and the views on it come back", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local,
          "CREATE VIEW {s}.kind_a AS SELECT id FROM {s}.leads WHERE payload::text LIKE '%a%'")
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.kind_a AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'",
          "CREATE VIEW {s}.my_top AS SELECT count(*)::int AS n FROM {s}.kind_a")

  messages <- sync_both(sides$local, "leads", "kind_a")

  expect_identical(rows_of(sides$local, "my_top")$n, 1L)
  expect_match(messages, "kind_a: its local definition no longer fits", all = FALSE)
  expect_match(dropped_definitions(sides$local, "kind_a"), "payload ~~ '%a%'", fixed = TRUE)
  expect_identical(dropped_definitions(sides$local, "my_top"), character())
})

test_that("the definition of a local view that cannot come back is kept", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'")

  messages <- sync_both(sides$local, "leads")

  expect_identical(local_views(sides$local), character())
  expect_match(messages, "mine could not be created: .*jsonb ~~", all = FALSE)
  expect_match(messages, "definition is kept in billomatics_sync.dropped_views", all = FALSE)
  expect_match(dropped_definitions(sides$local, "mine"), "payload ~~ '%a%'", fixed = TRUE)
})

test_that("a needed view that cannot come back stops the call at the end", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'")

  expect_error(sync_both(sides$local, "leads", "mine", "calls"), "1 view\\(s\\) could not be created: .*mine")

  expect_identical(ref_type(sides$local, "calls"), "uuid")
})

test_that("lost views are named when production cannot be asked for them", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.kind_a AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'",
          "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads WHERE payload LIKE '%b%'")
  run_sql(sides$production, sides$local,
          "CREATE VIEW {s}.kind_a AS SELECT id FROM {s}.leads WHERE payload::text LIKE '%a%'")
  calls <- new.env()
  calls$n <- 0
  local_mocked_bindings(connect_to_studyflix_ssh = function(...) {
    calls$n <- calls$n + 1
    if (calls$n > 1) stop("no VPN")
    list("session", "passphrase")
  })

  messages <- testthat::capture_messages(utils::capture.output(expect_error(
    postgres_connect(con = sides$local$con, local_dbname = "postgres", force_interactive = TRUE,
                     needed_tables = paste0(sides$local$schema, c(".leads", ".kind_a"))),
    "no VPN"
  )))

  for (view in c("kind_a", "mine")) {
    expect_match(messages, paste(view, "could not be created"), all = FALSE)
    expect_length(dropped_definitions(sides$local, view), 1)
  }
})

test_that("a new view stays when a table it reads is renewed after it", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE VIEW {s}.ids AS SELECT id FROM {s}.leads")

  sync_both(sides$local, "ids", "leads")

  expect_identical(rows_of(sides$local, "ids")$id, 1L)
})

test_that("a local table that is a view on production is replaced by it, once", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE VIEW {s}.ids AS SELECT id FROM {s}.leads")
  run_sql(sides$local$con, sides$local, "CREATE TABLE {s}.ids AS SELECT 99 AS id",
          "CREATE VIEW {s}.my_ids AS SELECT id FROM {s}.ids")

  sync_both(sides$local, "leads", "ids")

  expect_identical(rows_of(sides$local, "my_ids")$id, 1L)
  expect_match(sync_both(sides$local, "leads", "ids"), "Kein Download", all = FALSE)
})

test_that("a local table is kept when production's view cannot be created here", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE TABLE {s}.elsewhere AS SELECT 1 AS id",
          "CREATE VIEW {s}.ids AS SELECT id FROM {s}.elsewhere")
  run_sql(sides$local$con, sides$local, "CREATE TABLE {s}.ids AS SELECT 99 AS id")

  messages <- sync_both(sides$local, "ids")

  expect_match(messages, "elsewhere\" does not exist.*The local table is kept", all = FALSE)
  expect_identical(rows_of(sides$local, "ids")$id, 99L)
  expect_match(sync_both(sides$local, "ids"), "Kein Download", all = FALSE)
})

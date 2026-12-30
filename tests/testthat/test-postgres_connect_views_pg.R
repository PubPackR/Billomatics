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

# The messages of such a call that Esc ends
sync_until_esc <- function(db, ...) {
  utils::capture.output(messages <- testthat::capture_messages(expect_true(tryCatch({
    postgres_connect(con = db$con, local_dbname = "postgres", force_interactive = TRUE,
                     needed_tables = paste0(db$schema, ".", c(...)))
    FALSE
  }, interrupt = function(e) TRUE))))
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
  mark_older_copies(db, "leads", "calls")
  list(local = db, production = production)
}

both_sides <- function(sides, ...) {
  run_sql(sides$production, sides$local, ...)
  run_sql(sides$local$con, sides$local, ...)
}

# Creates the views of view_rows() and reports them, as postgres_connect() does; gives their final state
restore_and_report <- function(db, views, wait = TRUE) {
  state <- new.env()
  state$views <- views
  restore_local_views(db$con, state, wait = wait)
  report_views(db$con, state$views)
  state$views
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
  mark_older_copies(sides$local, "mine")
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
  # Production was asked for the view and does not have it
  expect_false(any(grepl("list it in needed_tables", messages)))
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
  mark_older_copies(sides$local, "ids")

  sync_both(sides$local, "leads", "ids")

  expect_identical(rows_of(sides$local, "my_ids")$id, 1L)
  expect_match(sync_both(sides$local, "leads", "ids"), "Kein Download", all = FALSE)
})

test_that("a local table is kept when production's view cannot be created here", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE TABLE {s}.elsewhere AS SELECT 1 AS id",
          "CREATE VIEW {s}.ids AS SELECT id FROM {s}.elsewhere")
  run_sql(sides$local$con, sides$local, "CREATE TABLE {s}.ids AS SELECT 99 AS id")
  mark_older_copies(sides$local, "ids")

  messages <- sync_both(sides$local, "ids")

  expect_match(messages, "elsewhere\" does not exist.*The local table is kept", all = FALSE)
  expect_identical(rows_of(sides$local, "ids")$id, 99L)
  expect_match(sync_both(sides$local, "ids"), "Kein Download", all = FALSE)
})

test_that("a view under a needed view gets production's definition too", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local,
          "CREATE VIEW {s}.base_v AS SELECT id FROM {s}.leads WHERE payload::text LIKE '%a%'",
          "CREATE VIEW {s}.top_v AS SELECT id FROM {s}.base_v")
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.base_v AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'",
          "CREATE VIEW {s}.top_v AS SELECT id FROM {s}.base_v",
          "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads WHERE payload LIKE '%b%'")

  messages <- sync_both(sides$local, "leads", "top_v")

  expect_identical(rows_of(sides$local, "top_v")$id, 1L)
  expect_match(messages, "base_v: its local definition no longer fits", all = FALSE)
  expect_match(dropped_definitions(sides$local, "base_v"), "payload ~~ '%a%'", fixed = TRUE)
  # Production does not have mine: it is reported, and the call goes on
  expect_match(messages, "mine could not be created: .*jsonb ~~", all = FALSE)
})

test_that("a lost view that is not listed does not stop the call when production cannot be asked for it", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'")
  calls <- new.env()
  calls$n <- 0
  local_mocked_bindings(connect_to_studyflix_ssh = function(...) {
    calls$n <- calls$n + 1
    if (calls$n > 1) stop("no VPN")
    list("session", "passphrase")
  })

  messages <- sync_both(sides$local, "leads")

  expect_match(messages, "Production could not be asked for the views .*mine.*: no VPN", all = FALSE)
  expect_match(messages, "mine could not be created", all = FALSE)
  expect_identical(ref_type(sides$local, "leads"), "uuid")
})

test_that("a view that one call lost comes back with the next one, once its other table is renewed", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local,
          "CREATE VIEW {s}.mine AS SELECT l.id FROM {s}.leads l JOIN {s}.calls c ON l.ref = c.ref",
          "CREATE VIEW {s}.never AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'")

  first <- sync_both(sides$local, "leads")
  expect_match(first, "mine could not be created: .*uuid = text", all = FALSE)
  second <- sync_both(sides$local, "calls")

  expect_identical(rows_of(sides$local, "mine")$id, 1L)
  expect_match(second, "mine, which an earlier call had lost, is back", all = FALSE)
  expect_identical(dropped_definitions(sides$local, "mine"), character())
  # One that still does not fit stays kept, once
  expect_match(second, "never could not be created", all = FALSE)
  expect_length(dropped_definitions(sides$local, "never"), 1)
})

test_that("a needed view stays usable when an older table under it cannot be downloaded", {
  sides <- local_older_copies()
  both_sides(sides, "CREATE VIEW {s}.v AS SELECT id FROM {s}.calls")
  script <- remote_psql_script
  local_mocked_bindings(remote_psql_script = function(sql) {
    if (grepl("COPY (SELECT \"id\"", sql, fixed = TRUE)) "echo 'ERROR:  permission denied for table calls' >&2; exit 3"
    else script(sql)
  })

  messages <- sync_both(sides$local, "v")

  expect_match(messages, "calls could not be synced: the download failed: ERROR:  permission denied", all = FALSE)
  expect_match(messages, "calls could not be renewed; its older local copy is kept", all = FALSE)
  expect_identical(rows_of(sides$local, "v")$id, 1L)
  expect_error(sync_both(sides$local, "v", "calls"), "1 table\\(s\\) could not be synced: .*calls")
})

test_that("a local definition is kept when Esc comes after production's was fetched", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local,
          "CREATE VIEW {s}.kind_a AS SELECT l.id FROM {s}.leads l JOIN {s}.calls c ON l.id = c.id")
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.kind_a AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'")
  download <- download_table_via_ssh
  local_mocked_bindings(download_table_via_ssh = function(table, ...) {
    if (grepl("calls", table)) stop_interrupted()
    download(table, ...)
  })

  messages <- testthat::capture_messages(expect_true(tryCatch({
    sync_both(sides$local, "leads", "kind_a")
    FALSE
  }, interrupt = function(e) TRUE)))

  expect_identical(rows_of(sides$local, "kind_a")$id, 1L)
  expect_match(dropped_definitions(sides$local, "kind_a"), "payload ~~ '%a%'", fixed = TRUE)
})

test_that("the definition of a local view is kept when a table takes its name", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE TABLE {s}.x AS SELECT 5 AS id")
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.x AS SELECT id FROM {s}.leads")

  utils::capture.output(messages <- testthat::capture_messages(
    postgres_connect(con = sides$local$con, local_dbname = "postgres", force_interactive = TRUE,
                     needed_tables = paste0(sides$local$schema, c(".leads", ".x")), update_local_tables = TRUE)
  ))

  expect_identical(rows_of(sides$local, "x")$id, 5L)
  expect_match(messages, "x: it is a table on production", all = FALSE)
  expect_match(dropped_definitions(sides$local, "x"), "leads", fixed = TRUE)
})

test_that("a needed view that fails over a table created anew names that table", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local,
          "CREATE VIEW {s}.pairs AS SELECT l.id FROM {s}.leads l JOIN {s}.calls c ON l.ref = c.ref")
  sync_both(sides$local, "leads", "calls", "pairs")
  # An older version of the sync, or a script, which also drops the view
  run_sql(sides$local$con, sides$local, "DROP TABLE {s}.calls CASCADE",
          "CREATE TABLE {s}.calls AS SELECT 1 AS id, 'x'::text AS ref")
  connect <- function(update, ...) {
    postgres_connect(con = sides$local$con, local_dbname = "postgres", force_interactive = TRUE,
                     needed_tables = paste0(sides$local$schema, ".", c(...)), update_local_tables = update)
  }

  for (update in c(FALSE, TRUE)) {
    utils::capture.output(messages <- testthat::capture_messages(
      expect_error(connect(update, "pairs"), "1 view\\(s\\) could not be created: .*pairs")
    ))
    expect_match(messages, "has created these local tables; they are kept: \\S+\\.calls\\. To replace", all = FALSE)
  }

  # The message's advice helps
  quietly(connect(TRUE, "pairs", "calls"))
  expect_identical(rows_of(sides$local, "pairs")$id, 1L)
})

test_that("an own version of a view stays when only a view that it reads no longer fits", {
  sides <- local_older_copies()
  # top_a comes before base_v and does not read it on production, so it could be created at once
  run_sql(sides$production, sides$local,
          "CREATE VIEW {s}.base_v AS SELECT id FROM {s}.leads WHERE payload::text LIKE '%a%'",
          "CREATE VIEW {s}.top_a AS SELECT id FROM {s}.leads", "CREATE VIEW {s}.top_z AS SELECT id FROM {s}.base_v")
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.base_v AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'",
          "CREATE VIEW {s}.top_a AS SELECT id, 'mine' AS own FROM {s}.base_v",
          "CREATE VIEW {s}.top_z AS SELECT id, 'mine' AS own FROM {s}.base_v")

  # top_z is listed, the other two are not
  messages <- sync_both(sides$local, "leads", "top_z")

  for (view in c("top_a", "top_z")) {
    expect_identical(rows_of(sides$local, view)$own, "mine")
    expect_identical(dropped_definitions(sides$local, view), character())
    expect_false(any(grepl(paste0(view, ": its local definition no longer fits"), messages)))
  }
  expect_match(messages, "base_v: its local definition no longer fits", all = FALSE)
})

test_that("a listed view that only the laptop has does not stop the call once it is back", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local,
          "CREATE VIEW {s}.kind_a AS SELECT id FROM {s}.leads WHERE payload::text LIKE '%a%'")
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.kind_a AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'",
          "CREATE VIEW {s}.my_top AS SELECT id FROM {s}.kind_a",
          "CREATE VIEW {s}.my_pairs AS SELECT l.id FROM {s}.leads l JOIN {s}.calls c ON l.ref = c.ref")

  # Gone until kind_a is back
  sync_both(sides$local, "leads", "kind_a", "my_top")
  expect_identical(rows_of(sides$local, "my_top")$id, 1L)

  # Lost by the call before
  expect_false("my_pairs" %in% local_views(sides$local))
  sync_both(sides$local, "my_pairs", "calls")
  expect_identical(rows_of(sides$local, "my_pairs")$id, 1L)
})

test_that("a lost view comes back with the definition it had last", {
  db <- local_test_schema()
  view <- paste0(db$schema, ".mine")
  definition <- function(kind) sprintf("CREATE OR REPLACE VIEW %s AS SELECT '%s'::text AS kind", view, kind)

  for (kind in c("first", "second", "first")) keep_dropped_view(db$con, view, definition(kind))
  views <- add_dropped_views(db$con, local_view_definitions(db$con))

  expect_identical(views$local_sql[views$name == view], definition("first"))
  expect_length(dropped_definitions(db, "mine"), 2)
})

test_that("Esc while the views are created or reported loses no local definition", {
  # The function, with Esc pressed once after the first result for which `when` is TRUE
  esc_once <- function(real, when) {
    force(real)
    state <- new.env()
    state$pressed <- FALSE
    function(...) {
      result <- real(...)
      if (!state$pressed && when(result)) {
        state$pressed <- TRUE
        rlang::interrupt()
      }
      result
    }
  }
  after_stand_in <- function(relations) {
    any(grepl("\\.base_v$", relations$name)) && !any(grepl("\\.top_v$", relations$name))
  }
  moments <- list(
    created = list(local_relations = esc_once(local_relations, after_stand_in)),
    reported = list(report_views = local({
      report <- report_views
      esc <- esc_once(function(...) NULL, function(result) TRUE)
      function(...) {
        esc()
        report(...)
      }
    }))
  )

  for (moment in moments) {
    local({
      sides <- local_older_copies()
      run_sql(sides$production, sides$local,
              "CREATE VIEW {s}.base_v AS SELECT id FROM {s}.leads WHERE payload::text LIKE '%a%'",
              "CREATE VIEW {s}.top_v AS SELECT id FROM {s}.base_v")
      run_sql(sides$local$con, sides$local,
              "CREATE VIEW {s}.base_v AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'",
              "CREATE VIEW {s}.top_v AS SELECT id, 'mine' AS own FROM {s}.base_v")
      do.call(local_mocked_bindings, moment)

      expect_true(is_interrupted({
        sync_both(sides$local, "leads")
        Sys.sleep(0.1)
      }))

      expect_identical(rows_of(sides$local, "top_v")$own, "mine")
      expect_match(dropped_definitions(sides$local, "base_v"), "payload ~~ '%a%'", fixed = TRUE)
    })
  }
})

test_that("a call that ends without its last steps loses no local view", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id, 7 AS own FROM {s}.leads")
  # As when R is closed during the second download: nothing reaches the local database any more. RPostgres
  # opens a connection that the server ended again, so the test closes it
  sync_con <- DBI::dbConnect(RPostgres::Postgres(), host = "localhost", user = "postgres", dbname = "postgres",
                             port = as.integer(Sys.getenv("BILLOMATICS_TEST_PG_PORT")))
  download <- download_table_via_ssh
  local({
    local_mocked_bindings(download_table_via_ssh = function(table, ...) {
      if (grepl("calls", table)) DBI::dbDisconnect(sync_con)
      download(table, ...)
    })
    quietly(expect_error(
      postgres_connect(con = sync_con, local_dbname = "postgres", force_interactive = TRUE,
                       needed_tables = paste0(sides$local$schema, c(".leads", ".calls")))
    ))
  })
  expect_identical(ref_type(sides$local, "leads"), "uuid")
  expect_identical(local_views(sides$local), character())

  messages <- sync_both(sides$local, "leads", "calls")

  expect_identical(rows_of(sides$local, "mine")$own, 7L)
  expect_match(messages, "mine, which an earlier call had lost, is back", all = FALSE)
  expect_identical(dropped_definitions(sides$local, "mine"), character())
})

test_that("an old view does not take the place of a production table that replaced it", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE TABLE {s}.x AS SELECT 5 AS id")
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.x AS SELECT 99 AS id FROM {s}.leads")
  connect <- function(update, ...) {
    quietly(postgres_connect(con = sides$local$con, local_dbname = "postgres", force_interactive = TRUE,
                             needed_tables = paste0(sides$local$schema, ".", c(...)), update_local_tables = update))
  }
  connect(TRUE, "leads", "x")
  run_sql(sides$local$con, sides$local, "DROP TABLE {s}.x")

  # Without VPN, and when only this download fails
  local({
    local_mocked_bindings(connect_to_studyflix_ssh = function(...) stop("no VPN"))
    expect_error(connect(FALSE, "x"), "no VPN")
  })
  expect_identical(local_views(sides$local), character())
  local({
    local_mocked_bindings(download_table_via_ssh = function(...) stop("no answer"))
    expect_error(connect(FALSE, "x"), "1 table\\(s\\) could not be synced: .*x")
  })
  expect_identical(local_views(sides$local), character())

  connect(FALSE, "x")
  expect_identical(rows_of(sides$local, "x")$id, 5L)
  expect_match(dropped_definitions(sides$local, "x"), "99", fixed = TRUE)
})

test_that("a view that is lost again after a table had its name gets another try", {
  db <- local_test_schema()
  view <- paste0(db$schema, ".mine")
  definition <- sprintf("CREATE OR REPLACE VIEW %s AS SELECT 1 AS id", view)
  tried_again <- function() view %in% add_dropped_views(db$con, local_view_definitions(db$con))$name

  keep_dropped_view(db$con, view, definition, try_again = FALSE)
  expect_false(tried_again())
  keep_dropped_view(db$con, view, definition)
  expect_true(tried_again())
  expect_length(dropped_definitions(db, "mine"), 1)
})

# A second connection to the test server, which stands for another R session
local_other_session <- function(env = parent.frame()) {
  other <- DBI::dbConnect(RPostgres::Postgres(), host = "localhost", user = "postgres", dbname = "postgres",
                          port = as.integer(Sys.getenv("BILLOMATICS_TEST_PG_PORT")))
  withr::defer(DBI::dbDisconnect(other), envir = env)
  other
}

test_that("a call waits for the sync of another R session and uses its copy", {
  sides <- local_older_copies()
  other <- local_other_session()
  leads <- paste0(sides$local$schema, ".leads")
  expect_true(try_sync_lock(other))
  waits <- new.env()
  waits$n <- 0
  local_mocked_bindings(pause_for_sync = function() {
    waits$n <- waits$n + 1
    if (waits$n < 2) return(NULL)
    postgres_pull_production_tables(leads, local_con = other, load_functions_to_db = FALSE)
    free_sync_lock(other)
  })

  messages <- sync_both(sides$local, "leads")

  expect_identical(waits$n, 2)
  expect_match(messages, "Another R session is syncing", all = FALSE)
  expect_match(messages, "Kein Download", all = FALSE)
  expect_identical(rows_of(sides$local, "leads")$id, 1L)
  # The next call finds the lock free
  expect_true(try_sync_lock(other))
})

test_that("a call that needs no download does not wait, and leaves the definitions of the running sync", {
  sides <- local_older_copies()
  sync_both(sides$local, "calls")
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads")
  other <- local_other_session()
  expect_true(try_sync_lock(other))
  keep_local_definitions(other, local_view_definitions(other))
  local_mocked_bindings(pause_for_sync = function() stop("The call waits"))

  messages <- sync_both(sides$local, "calls")

  expect_match(messages, "Kein Download", all = FALSE)
  # The running sync has not dropped mine yet, but can do so at any time
  expect_match(messages, "Another R session is syncing the local database", all = FALSE)
  expect_false(any(grepl("mine", messages)))
  expect_length(dropped_definitions(sides$local, "mine"), 1)
  expect_error(sync_both(sides$local, "leads"), "The call waits")
})

test_that("a call that does not wait names the views that the running sync has dropped", {
  sides <- local_older_copies()
  sync_both(sides$local, "calls")
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads",
          "CREATE VIEW {s}.still_there AS SELECT id FROM {s}.calls")
  other <- local_other_session()
  expect_true(try_sync_lock(other))
  keep_local_definitions(other, local_view_definitions(other))
  run_sql(other, sides$local, "DROP VIEW {s}.mine")

  messages <- sync_both(sides$local, "calls")

  expect_match(messages, "Another R session is syncing .* Missing at the moment: \\S+\\.mine\\.", all = FALSE)
  expect_false(any(grepl("still_there", messages)))
  # The running sync creates it again, not this call
  expect_identical(local_views(sides$local), "still_there")
  expect_length(dropped_definitions(sides$local, "mine"), 1)
})

test_that("the lock is free after a call, after an error and after Esc, also with a pool of one connection", {
  sides <- local_older_copies()
  other <- local_other_session()
  pool <- local_test_pool(max_size = 1)
  is_free <- function() {
    free <- try_sync_lock(other)
    free_sync_lock(other)
    free
  }
  connect <- function(con, ...) {
    quietly(postgres_connect(con = con, local_dbname = "postgres", force_interactive = TRUE,
                             needed_tables = paste0(sides$local$schema, ".", c(...))))
  }

  for (con in list(sides$local$con, pool)) {
    mark_older_copies(sides$local, "leads")
    local({
      local_mocked_bindings(download_table_via_ssh = function(...) stop("no answer"))
      expect_error(connect(con, "leads"), "could not be synced")
    })
    expect_true(is_free())
    local({
      local_mocked_bindings(download_table_via_ssh = function(...) stop_interrupted())
      expect_true(is_interrupted(connect(con, "leads")))
    })
    expect_true(is_free())
    expect_identical(connect(con, "leads"), con)
    expect_true(is_free())
    # The pool has its connection back
    expect_identical(DBI::dbGetQuery(con, "SELECT 1 AS n")$n, 1L)
  }
})

test_that("a pool that the call has made itself is closed without a warning after a failed download", {
  sides <- local_older_copies()
  pool <- pool::dbPool(RPostgres::Postgres(), host = "localhost", user = "postgres", dbname = "postgres",
                       port = as.integer(Sys.getenv("BILLOMATICS_TEST_PG_PORT")))
  local_mocked_bindings(connect_with_retry = function(...) list(connection = pool, local_pw = "password"),
                        download_table_via_ssh = function(...) stop("no answer"))

  expect_no_warning(expect_error(
    quietly(postgres_connect(local_dbname = "postgres", local_pw = "password", force_interactive = TRUE,
                             needed_tables = paste0(sides$local$schema, ".leads"))),
    "could not be synced"
  ))

  expect_false(pool$valid)
})

test_that("a lost view comes back with a call that needs no download", {
  sides <- local_older_copies()
  sync_both(sides$local, "leads", "calls")
  # As a sync leaves them when R is closed after its last table
  view <- paste0(sides$local$schema, ".mine")
  keep_dropped_view(sides$local$con, view, sprintf("CREATE OR REPLACE VIEW %s AS SELECT 7 AS own", view))

  messages <- sync_both(sides$local, "leads")

  expect_match(messages, "Kein Download", all = FALSE)
  expect_match(messages, "mine, which an earlier call had lost, is back", all = FALSE)
  expect_identical(rows_of(sides$local, "mine")$own, 7L)
  expect_identical(dropped_definitions(sides$local, "mine"), character())
  expect_false(any(grepl("mine", sync_both(sides$local, "leads"))))
})

test_that("a lost view that only production's version can bring back is reported with what helps", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local,
          "CREATE VIEW {s}.kind_a AS SELECT id FROM {s}.leads WHERE payload::text LIKE '%a%'")
  sync_both(sides$local, "leads")
  # As a sync leaves it when R is closed after leads
  view <- paste0(sides$local$schema, ".kind_a")
  keep_dropped_view(sides$local$con, view, sprintf(
    "CREATE OR REPLACE VIEW %s AS SELECT id FROM %s.leads WHERE payload LIKE '%%a%%'", view, sides$local$schema
  ))

  messages <- sync_both(sides$local, "leads")

  expect_match(messages, "Kein Download", all = FALSE)
  expect_match(messages, "kind_a could not be created: .*list it in needed_tables to get production's version",
               all = FALSE)

  # The message's advice helps
  sync_both(sides$local, "leads", "kind_a")
  expect_identical(rows_of(sides$local, "kind_a")$id, 1L)
  expect_false(any(grepl("kind_a", sync_both(sides$local, "leads"))))
})

# Runs `action` once, right before the rows of the table are downloaded
before_download <- function(table, action, env = parent.frame()) {
  download <- download_table_via_ssh
  local_mocked_bindings(download_table_via_ssh = function(name, ...) {
    if (endsWith(name, paste0(".", table))) action()
    download(name, ...)
  }, .env = env)
}

test_that("a view that is created or changed while the sync runs is not lost", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.changed AS SELECT id, 1 AS version FROM {s}.calls")
  other <- local_other_session()
  before_download("leads", function() {
    run_sql(other, sides$local, "CREATE VIEW {s}.fresh AS SELECT id, 9 AS own FROM {s}.calls",
            "CREATE OR REPLACE VIEW {s}.changed AS SELECT id, 2 AS version FROM {s}.calls")
  })

  messages <- sync_both(sides$local, "leads", "calls")

  expect_identical(rows_of(sides$local, "fresh")$own, 9L)
  expect_identical(rows_of(sides$local, "changed")$version, 2L)
  expect_false(any(grepl("fresh|changed", messages)))
  expect_identical(dropped_definitions(sides$local, "fresh"), character())
  expect_identical(dropped_definitions(sides$local, "changed"), character())
})

test_that("a view that is created while the sync runs comes back also after R was closed", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE TABLE {s}.last AS SELECT 1 AS id")
  first <- DBI::dbConnect(RPostgres::Postgres(), host = "localhost", user = "postgres", dbname = "postgres",
                          port = as.integer(Sys.getenv("BILLOMATICS_TEST_PG_PORT")))
  local({
    before_download("leads", function() run_sql(sides$local$con, sides$local,
                                                "CREATE VIEW {s}.fresh AS SELECT id, 9 AS own FROM {s}.calls"))
    before_download("last", function() {
      DBI::dbDisconnect(first)
      stop("R is closed")
    })
    expect_error(suppressWarnings(sync_both(list(con = first, schema = sides$local$schema), "leads", "calls", "last")))
  })
  expect_identical(local_views(sides$local), character())

  messages <- sync_both(sides$local, "leads", "calls")

  expect_match(messages, "Kein Download", all = FALSE)
  expect_identical(rows_of(sides$local, "fresh")$own, 9L)
})

# A second program that has read the relations in a transaction it has not ended
local_open_transaction <- function(db, ..., env = parent.frame()) {
  other <- local_other_session(env)
  DBI::dbBegin(other)
  for (name in c(...)) DBI::dbGetQuery(other, glue::glue("SELECT count(*) FROM {db$schema}.{name}"))
  # A call that waits without an end would block the test run
  DBI::dbExecute(db$con, "SET statement_timeout = '8s'")
  other
}

test_that("a table that another program uses is replaced once that program is done", {
  sides <- local_older_copies()
  other <- local_open_transaction(sides$local, "leads")
  waits <- new.env()
  waits$n <- 0
  local_mocked_bindings(pause_for_sync = function() {
    waits$n <- waits$n + 1
    if (waits$n == 2) {
      run_sql(other, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads")
      DBI::dbCommit(other)
    }
  })

  messages <- sync_both(sides$local, "leads")

  expect_identical(waits$n, 2)
  expect_length(grep("leads cannot be replaced yet, because another program is using it", messages), 1)
  expect_identical(ref_type(sides$local, "leads"), "uuid")
  # Created in the transaction that the call waited for
  expect_identical(local_views(sides$local), "mine")
})

test_that("Esc while another program uses a table leaves the table and its views as they were", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads")
  other <- local_open_transaction(sides$local, "mine")
  local({
    local_mocked_bindings(pause_for_sync = function() rlang::interrupt())
    expect_true(is_interrupted(sync_both(sides$local, "leads")))
  })
  DBI::dbRollback(other)

  expect_identical(ref_type(sides$local, "leads"), "text")
  expect_identical(local_views(sides$local), "mine")
  expect_identical(dropped_definitions(sides$local, "mine"), character())

  sync_both(sides$local, "leads")
  expect_identical(ref_type(sides$local, "leads"), "uuid")
})

test_that("a local table in use that is a view on production is kept, and replaced by the next call", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE VIEW {s}.x AS SELECT 5 AS id")
  run_sql(sides$local$con, sides$local, "CREATE TABLE {s}.x AS SELECT 1 AS id")
  mark_older_copies(sides$local, "x")
  other <- local_open_transaction(sides$local, "x")

  messages <- sync_both(sides$local, "x")

  expect_match(messages, "x could not be created here: .*another program is using", all = FALSE)
  expect_identical(rows_of(sides$local, "x")$id, 1L)
  DBI::dbRollback(other)
  sync_both(sides$local, "x")
  expect_identical(rows_of(sides$local, "x")$id, 5L)
})

test_that("a view in use does not stop the sync from ending", {
  sides <- local_older_copies()
  both_sides(sides, "CREATE VIEW {s}.top AS SELECT 1 AS id")
  sync_both(sides$local, "calls")
  other <- local_open_transaction(sides$local, "top")
  DBI::dbExecute(sides$local$con, "SET lock_timeout = '1min'")

  utils::capture.output(messages <- testthat::capture_messages(
    postgres_connect(con = sides$local$con, local_dbname = "postgres", force_interactive = TRUE,
                     needed_tables = paste0(sides$local$schema, ".top"), update_local_tables = TRUE)
  ))

  expect_match(messages, "top could not be created here: .*another program is using.*The local view is kept", all = FALSE)
  # The setting of the user's connection is as before
  expect_identical(DBI::dbGetQuery(sides$local$con, "SHOW lock_timeout")$lock_timeout, "1min")
})

test_that("a table that the sync does not replace can be in use", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE TABLE {s}.own (id int GENERATED BY DEFAULT AS IDENTITY)",
          "INSERT INTO {s}.own VALUES (7)")
  other <- local_open_transaction(sides$local, "own")

  sync_both(sides$local, "leads")

  expect_identical(ref_type(sides$local, "leads"), "uuid")
  next_id <- DBI::dbGetQuery(other, glue::glue("INSERT INTO {sides$local$schema}.own DEFAULT VALUES RETURNING id"))
  expect_identical(next_id$id, 8L)
})

test_that("a local definition is kept when the sync drops production's version of the view once more", {
  db <- local_test_schema()
  s <- db$schema
  run_sql(db$con, db, "CREATE TABLE {s}.t (id int, payload jsonb)", "CREATE TABLE {s}.x AS SELECT 1 AS id")
  statement <- function(view, query) glue::glue("CREATE OR REPLACE VIEW \"{s}\".\"{view}\" AS SELECT {query}")
  no_longer_fits <- glue::glue("id FROM {s}.t WHERE payload LIKE 'a'")
  views <- view_rows(paste0(s, c(".v", ".y")), c(statement("v", no_longer_fits), statement("y", no_longer_fits)))
  views <- keep_local_definitions(db$con, views)
  # x is a table here. It becomes a view once y is back, and v, which has production's version by then, reads x
  views <- add_production_view(views, paste0(s, ".v"), statement("v", glue::glue("id FROM {s}.x")), first = FALSE)
  views <- add_production_view(views, paste0(s, ".y"), statement("y", "7 AS id"), first = FALSE)
  views <- add_production_view(views, paste0(s, ".x"), statement("x", glue::glue("id FROM {s}.y")), first = TRUE)


  messages <- testthat::capture_messages(restore_and_report(db, views))

  expect_identical(rows_of(db, "v")$id, 7L)
  expect_match(messages, "v: its local definition no longer fits", all = FALSE)
  expect_identical(dropped_definitions(db, "v"), as.character(statement("v", no_longer_fits)))
})

# A second program that has changed something in a transaction it has not ended
local_open_change <- function(db, statement, env = parent.frame()) {
  other <- local_other_session(env)
  DBI::dbBegin(other)
  run_sql(other, db, statement)
  # A call that waits without an end would block the test run
  DBI::dbExecute(db$con, "SET statement_timeout = '8s'")
  other
}

test_that("a kept definition that another program is deleting does not hold up a call", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'")
  sync_both(sides$local, "leads")
  other <- local_open_change(sides$local, "DELETE FROM billomatics_sync.dropped_views WHERE view_name = '{s}.mine'")
  local_mocked_bindings(pause_for_sync = function() stop("The call waits"))

  # Without a download, and with one
  expect_match(sync_both(sides$local, "leads"), "mine could not be created", all = FALSE)
  expect_match(sync_both(sides$local, "calls"), "mine could not be created", all = FALSE)

  DBI::dbCommit(other)
  expect_identical(dropped_definitions(sides$local, "mine"), character())
  expect_false(any(grepl("mine", sync_both(sides$local, "leads"))))
})

test_that("a view comes back also when another program is deleting its kept definition", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads")
  keep_local_definitions(sides$local$con, local_view_definitions(sides$local$con))
  other <- local_open_change(sides$local, "DELETE FROM billomatics_sync.dropped_views WHERE view_name = '{s}.mine'")
  seen <- new.env()
  before_download("calls", function() seen$definitions <- dropped_definitions(sides$local, "mine"))

  sync_both(sides$local, "leads", "calls")

  expect_identical(local_views(sides$local), "mine")
  # The one that is being deleted and, for the time that the view was away, one that stays
  expect_length(seen$definitions, 2)
})

test_that("a sync waits for a view that another program is changing, with a message", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.own AS SELECT id, 1 AS version FROM {s}.leads")
  other <- local_open_change(sides$local, "CREATE OR REPLACE VIEW {s}.own AS SELECT id, 2 AS version FROM {s}.leads")
  local({
    local_mocked_bindings(pause_for_sync = function() rlang::interrupt())
    expect_true(is_interrupted(sync_both(sides$local, "leads")))
  })
  local_mocked_bindings(pause_for_sync = function() DBI::dbCommit(other))

  messages <- sync_both(sides$local, "leads")

  expect_length(grep("Another program is using \\S+\\.own in a transaction that is still open", messages), 1)
  expect_identical(rows_of(sides$local, "own")$version, 2L)
  expect_identical(ref_type(sides$local, "leads"), "uuid")
})

test_that("a call waits for the records of the sync that another program is changing, with a message", {
  sides <- local_older_copies()
  sync_both(sides$local, "leads")
  other <- local_open_change(sides$local, "TRUNCATE billomatics_sync.dropped_views")
  local_mocked_bindings(pause_for_sync = function() DBI::dbRollback(other))

  messages <- sync_both(sides$local, "leads")

  expect_match(messages, "Another program is using billomatics_sync.dropped_views", all = FALSE)
  expect_match(messages, "Kein Download", all = FALSE)
})

test_that("the update check waits for a table that another program is changing, with a message", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE TABLE {s}.dated AS SELECT 1 AS id, now() AS updated_at")
  sync_both(sides$local, "dated")
  other <- local_open_change(sides$local, "TRUNCATE {s}.dated")
  local_mocked_bindings(pause_for_sync = function() DBI::dbRollback(other))

  utils::capture.output(messages <- testthat::capture_messages(
    postgres_connect(con = sides$local$con, local_dbname = "postgres", force_interactive = TRUE,
                     needed_tables = paste0(sides$local$schema, ".dated"), update_local_tables = TRUE)
  ))

  expect_match(messages, "Another program is using \\S+\\.dated", all = FALSE)
  expect_match(messages, "dated \u00fcbersprungen", all = FALSE)
  expect_identical(rows_of(sides$local, "dated")$id, 1L)
})

test_that("a table of its own that another program is changing does not hold up the sync", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE TABLE {s}.own (id int GENERATED BY DEFAULT AS IDENTITY)")
  other <- local_open_change(sides$local, "TRUNCATE {s}.own")
  local_mocked_bindings(pause_for_sync = function() stop("The call waits"))

  sync_both(sides$local, "leads")

  expect_identical(ref_type(sides$local, "leads"), "uuid")
})

# Another program does something right after a table was replaced, before the views on it come back
after_replacing <- function(action, env = parent.frame()) {
  write <- write_table_with_metadata
  local_mocked_bindings(write_table_with_metadata = function(...) {
    write(...)
    action()
  }, .env = env)
}

test_that("the rows of a table are written once when another program holds up the sync", {
  sides <- local_older_copies()
  other <- local_open_change(sides$local, "SELECT 1")
  append <- append_table_file
  local_mocked_bindings(
    append_table_file = function(...) {
      run_sql(other, sides$local, "LOCK TABLE {s}.leads IN SHARE MODE")
      append(...)
    },
    pause_for_sync = function() DBI::dbCommit(other)
  )

  messages <- sync_both(sides$local, "leads")

  expect_match(messages, "leads cannot be replaced yet", all = FALSE)
  expect_identical(rows_of(sides$local, "leads")$id, 1L)
  expect_identical(local_copy_states(sides$local$con, paste0(sides$local$schema, ".leads"))[[1]], "copied")
})

test_that("a foreign key is there also when another program was changing its parent table", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE TABLE {s}.parent (id int PRIMARY KEY)",
          "INSERT INTO {s}.parent VALUES (1)",
          "CREATE TABLE {s}.child (id int PRIMARY KEY, parent_id int REFERENCES {s}.parent (id))",
          "INSERT INTO {s}.child VALUES (1, 1)")
  other <- local_open_change(sides$local, "SELECT 1")
  before_download("child", function() run_sql(other, sides$local, "UPDATE {s}.parent SET id = 1"))
  local_mocked_bindings(pause_for_sync = function() DBI::dbCommit(other))

  messages <- sync_both(sides$local, "parent", "child")

  expect_match(messages, "Another program is using \\S+\\.parent", all = FALSE)
  keys <- DBI::dbGetQuery(sides$local$con, sprintf(
    "SELECT conname FROM pg_constraint WHERE contype = 'f' AND conrelid = '%s.child'::regclass", sides$local$schema
  ))
  expect_identical(nrow(keys), 1L)
})

test_that("Esc stops a call that waits at its end, and no view is lost", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads")
  other <- local_open_change(sides$local, "SELECT 1")
  report <- report_views
  local({
    local_mocked_bindings(
      report_views = function(...) {
        views <- list(...)[[2]]
        run_sql(other, sides$local, "LOCK TABLE billomatics_sync.dropped_views")
        report(sides$local$con, views)
      },
      pause_for_sync = function() rlang::interrupt()
    )
    expect_true(is_interrupted(sync_both(sides$local, "leads")))
  })
  DBI::dbRollback(other)

  expect_true(try_sync_lock(other))
  free_sync_lock(other)
  expect_identical(local_views(sides$local), "mine")
  expect_length(dropped_definitions(sides$local, "mine"), 1)
  sync_both(sides$local, "calls")
  expect_identical(dropped_definitions(sides$local, "mine"), character())
})

test_that("a call beside a running sync says that it waits for another program", {
  sides <- local_older_copies()
  sync_both(sides$local, "leads")
  expect_true(try_sync_lock(local_other_session()))
  other <- local_open_change(sides$local, "TRUNCATE billomatics_sync.table_copies")
  local_mocked_bindings(pause_for_sync = function() DBI::dbRollback(other))

  messages <- sync_both(sides$local, "leads")

  expect_match(messages, "Another program is using billomatics_sync.table_copies", all = FALSE)
  expect_match(messages, "Another R session is syncing the local database", all = FALSE)
})

test_that("a call leaves the lock_timeout of the connection as it was", {
  sides <- local_older_copies()
  limit <- function() DBI::dbGetQuery(sides$local$con, "SELECT current_setting('lock_timeout') AS value")$value
  seen <- new.env()
  before_download("leads", function() seen$limit <- limit())

  sync_both(sides$local, "leads")
  expect_identical(c(seen$limit, limit()), c("2s", "0"))

  DBI::dbExecute(sides$local$con, "SET lock_timeout = '7s'")
  sync_both(sides$local, "leads")
  expect_error(sync_both(sides$local, "not_there"))
  expect_identical(limit(), "7s")
})

test_that("Esc in a wait after production's view was created keeps the user's own definition", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE VIEW {s}.mine AS SELECT id, 2 AS production FROM {s}.leads")
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'",
          "CREATE VIEW {s}.top AS SELECT m.id FROM {s}.mine m JOIN {s}.calls c ON m.id = c.id")
  other <- local_open_change(sides$local, "SELECT 1")
  found <- production_view_definitions
  local_mocked_bindings(
    # Production's version of mine is created after that, and then top waits
    production_view_definitions = function(...) {
      run_sql(other, sides$local, "LOCK TABLE {s}.calls IN ACCESS EXCLUSIVE MODE")
      found(...)
    },
    pause_for_sync = function() rlang::interrupt()
  )

  messages <- sync_until_esc(sides$local, "leads")
  DBI::dbRollback(other)

  expect_match(messages, "mine: its local definition no longer fits, so it has production's now", all = FALSE)
  expect_identical(rows_of(sides$local, "mine")$production, 2L)
  expect_match(dropped_definitions(sides$local, "mine"), "payload ~~ '%a%'", fixed = TRUE)
})

test_that("views come back without a wait for one that the sync has not dropped", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE VIEW {s}.mine AS SELECT id, 2 AS production FROM {s}.leads")
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id FROM {s}.leads WHERE payload LIKE '%a%'",
          "CREATE VIEW {s}.unrelated AS SELECT id FROM {s}.calls")
  other <- local_open_change(sides$local, "SELECT 1")
  found <- production_view_definitions
  local_mocked_bindings(
    production_view_definitions = function(...) {
      run_sql(other, sides$local, "CREATE OR REPLACE VIEW {s}.unrelated AS SELECT id FROM {s}.calls WHERE id > 0")
      found(...)
    },
    pause_for_sync = function() stop("The call waits")
  )

  messages <- sync_both(sides$local, "leads")

  expect_identical(rows_of(sides$local, "mine")$production, 2L)
  expect_match(messages, "mine: its local definition no longer fits, so it has production's now", all = FALSE)
})

test_that("missing views are named also when a second Esc ends the clean-up", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id, 1 AS own FROM {s}.leads",
          "CREATE VIEW {s}.changed AS SELECT id, 1 AS version FROM {s}.leads",
          "CREATE VIEW {s}.untouched AS SELECT id FROM {s}.calls")
  other <- local_open_change(sides$local, "SELECT 1")
  third <- local_other_session()
  waits <- new.env()
  waits$n <- 0
  local({
    # Not in the list of the call, which has read all definitions before
    before_download("leads", function() {
      run_sql(third, sides$local, "CREATE OR REPLACE VIEW {s}.changed AS SELECT id, 2 AS version FROM {s}.leads")
    })
    after_replacing(function() {
      run_sql(other, sides$local, "LOCK TABLE billomatics_sync.dropped_views IN ACCESS EXCLUSIVE MODE")
    })
    local_mocked_bindings(
      # Esc in the sync and in its clean-up; the report then waits for nothing
      pause_for_sync = function() {
        waits$n <- waits$n + 1
        if (waits$n > 2) stop("The report waits")
        rlang::interrupt()
      }
    )
    messages <- sync_until_esc(sides$local, "leads")
    for (view in c("mine", "changed")) {
      expected <- paste(view, "could not be created: the call ended .*the next call tries it again")
      expect_match(messages, expected, all = FALSE)
    }
    expect_false(any(grepl("untouched|created it anew", messages)))
  })
  DBI::dbRollback(other)

  expect_identical(local_views(sides$local), "untouched")
  sync_both(sides$local, "leads")
  expect_identical(rows_of(sides$local, "mine")$own, 1L)
  expect_identical(rows_of(sides$local, "changed")$version, 2L)
  expect_identical(dropped_definitions(sides$local, "mine"), character())
})

test_that("a view that another program has created anew keeps the user's own definition after a second Esc", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT id, 1 AS own FROM {s}.leads")
  other <- local_open_change(sides$local, "SELECT 1")
  third <- local_other_session()
  waits <- new.env()
  waits$n <- 0
  after_replacing(function() {
    run_sql(other, sides$local, "LOCK TABLE billomatics_sync.dropped_views IN ACCESS EXCLUSIVE MODE")
  })
  local_mocked_bindings(
    pause_for_sync = function() {
      waits$n <- waits$n + 1
      if (waits$n == 1) run_sql(third, sides$local, "CREATE VIEW {s}.mine AS SELECT id, 2 AS own FROM {s}.calls")
      rlang::interrupt()
    }
  )

  messages <- sync_until_esc(sides$local, "leads")
  DBI::dbRollback(other)

  expect_match(messages, "mine: another program has created it anew while the sync ran", all = FALSE)
  expect_identical(rows_of(sides$local, "mine")$own, 2L)
  expect_match(dropped_definitions(sides$local, "mine"), "1 AS own")
})

test_that("a view waits for a table that another program has locked, and comes back as it was", {
  sides <- local_older_copies()
  run_sql(sides$production, sides$local, "CREATE VIEW {s}.mine AS SELECT id, 2 AS production FROM {s}.leads")
  run_sql(sides$local$con, sides$local,
          "CREATE VIEW {s}.mine AS SELECT l.id, 1 AS own FROM {s}.leads l JOIN {s}.calls c ON l.id = c.id")
  other <- local_open_change(sides$local, "SELECT 1")
  # By then, the sync has dropped the view
  after_replacing(function() run_sql(other, sides$local, "LOCK TABLE {s}.calls IN ACCESS EXCLUSIVE MODE"))
  local_mocked_bindings(pause_for_sync = function() DBI::dbCommit(other))

  messages <- sync_both(sides$local, "leads")

  expect_match(messages, "Another program is using \\S+\\.calls", all = FALSE)
  expect_false(any(grepl("mine", messages)))
  expect_identical(rows_of(sides$local, "mine")$own, 1L)
  expect_identical(dropped_definitions(sides$local, "mine"), character())
})

test_that("a call does not wait again after Esc in the wait for a view, and the next call brings it back", {
  sides <- local_older_copies()
  run_sql(sides$local$con, sides$local, "CREATE VIEW {s}.mine AS SELECT c.id FROM {s}.leads l, {s}.calls c",
          "CREATE VIEW {s}.other AS SELECT id FROM {s}.leads")
  other <- local_open_change(sides$local, "SELECT 1")
  waits <- new.env()
  waits$n <- 0
  local({
    after_replacing(function() run_sql(other, sides$local, "LOCK TABLE {s}.calls IN ACCESS EXCLUSIVE MODE"))
    local_mocked_bindings(pause_for_sync = function() {
      waits$n <- waits$n + 1
      rlang::interrupt()
    })
    messages <- sync_until_esc(sides$local, "leads")
    expect_match(messages, "mine could not be created: .*the next call tries it again", all = FALSE)
  })

  expect_identical(waits$n, 1)
  expect_identical(local_views(sides$local), "other")
  DBI::dbRollback(other)
  expect_match(sync_both(sides$local, "leads"), "mine, which an earlier call had lost, is back", all = FALSE)
  expect_identical(local_views(sides$local), c("mine", "other"))
  expect_identical(dropped_definitions(sides$local, "mine"), character())
})

test_that("production's version does not stand in for a view that another program holds up", {
  db <- local_test_schema()
  s <- db$schema
  run_sql(db$con, db, "CREATE TABLE {s}.t AS SELECT 1 AS id")
  statement <- function(view, query) glue::glue("CREATE OR REPLACE VIEW \"{s}\".\"{view}\" AS SELECT {query}")
  views <- view_rows(paste0(s, c(".base_v", ".top_v")),
                     c(statement("base_v", glue::glue("id, 1 AS own FROM {s}.t")),
                       statement("top_v", glue::glue("own FROM {s}.base_v"))))
  views <- keep_local_definitions(db$con, views)
  for (view in c("base_v", "top_v")) {
    views <- add_production_view(views, paste0(s, ".", view), statement(view, "2 AS production"), first = FALSE)
  }
  other <- local_open_change(db, "LOCK TABLE {s}.t IN ACCESS EXCLUSIVE MODE")
  set_lock_timeout(db$con, "200ms")

  messages <- testthat::capture_messages(restore_and_report(db, views, wait = FALSE))
  expect_identical(local_views(db), character())
  expect_match(messages, "base_v could not be created: .*lock timeout.*the next call tries it again", all = FALSE)

  local_mocked_bindings(pause_for_sync = function() DBI::dbCommit(other))
  quietly(restore_and_report(db, views))
  expect_identical(rows_of(db, "top_v")$own, 1L)
  expect_identical(dropped_definitions(db, "base_v"), character())
})

test_that("a view that another program creates while the sync waits is not replaced", {
  db <- local_test_schema()
  s <- db$schema
  name <- paste0(s, ".mine")
  before <- glue::glue("CREATE OR REPLACE VIEW \"{s}\".\"mine\" AS SELECT 1 AS version")
  views <- keep_local_definitions(db$con, view_rows(name, before))
  other <- local_open_change(db, "CREATE VIEW {s}.mine AS SELECT 2 AS version")
  set_lock_timeout(db$con, "200ms")
  local_mocked_bindings(pause_for_sync = function() DBI::dbCommit(other))

  messages <- testthat::capture_messages(views <- restore_and_report(db, views))

  expect_identical(rows_of(db, "mine")$version, 2L)
  expect_match(messages, "mine: another program has created it anew .* is kept in", all = FALSE)
  expect_identical(dropped_definitions(db, "mine"), as.character(before))

  # The other definition is kept too when the sync drops the view once more
  run_sql(db$con, db, "DROP VIEW {s}.mine")
  after <- glue::glue("CREATE OR REPLACE VIEW \"{s}\".\"mine\" AS SELECT 2 AS version")
  keep_dropped_view(db$con, name, after)
  quietly(restore_and_report(db, views))
  expect_identical(rows_of(db, "mine")$version, 2L)
  expect_identical(dropped_definitions(db, "mine"), as.character(before))
})

# Calls postgres_connect() with more arguments; gives its messages. The last one says how the call has ended,
# when that was not the normal way
sync_with <- function(db, tables, ...) {
  utils::capture.output(messages <- testthat::capture_messages(tryCatch(
    postgres_connect(con = db$con, local_dbname = "postgres", force_interactive = TRUE,
                     needed_tables = paste0(db$schema, ".", tables), ...),
    error = function(e) message("Error: ", conditionMessage(e)),
    interrupt = function(e) message("Esc")
  )))
  messages
}

# The second piece of rows that a call writes ends with an error or with Esc
stop_halfway <- function(stop_now, env = parent.frame()) {
  append <- DBI::dbAppendTable
  written <- new.env()
  written$pieces <- 0
  local_mocked_bindings(dbAppendTable = function(...) {
    written$pieces <- written$pieces + 1
    if (written$pieces == 2) stop_now()
    append(...)
  }, .package = "DBI", .env = env)
}

has_new_table <- function(db) DBI::dbExistsTable(db$con, DBI::Id(schema = "billomatics_sync", table = "new_table"))

test_that("a sync that stops while it writes a table keeps the old rows and views", {
  sides <- local_older_copies()
  db <- sides$local
  run_sql(sides$production, db, "INSERT INTO {s}.leads (id) SELECT generate_series(2, 5)")
  run_sql(db$con, db, "CREATE VIEW {s}.mine AS SELECT id, 1 AS own FROM {s}.leads")
  before <- rows_of(db, "leads")
  expect_unchanged <- function() {
    expect_identical(rows_of(db, "leads"), before)
    expect_identical(rows_of(db, "mine")$own, 1L)
    expect_identical(dropped_definitions(db, "mine"), character())
    expect_identical(local_copy_states(db$con, paste0(db$schema, ".leads"))[[1]], "old")
    expect_false(has_new_table(db))
  }

  stops <- list(
    list(run = function() stop("disk full"), last_message = "^Error: 1 table\\(s\\) could not be synced"),
    list(run = function() rlang::interrupt(), last_message = "^Esc\n$")
  )
  for (stop_now in stops) {
    # Not inside of expect_match(), which runs its argument twice
    messages <- local({
      stop_halfway(stop_now$run)
      sync_with(db, "leads", chunk_size = 2)
    })
    expect_match(tail(messages, 1), stop_now$last_message)
    expect_unchanged()
    # The old table is gone by then, and the new one has its name
    messages <- local({
      local_mocked_bindings(record_local_copy = function(...) stop_now$run())
      sync_with(db, "leads")
    })
    expect_match(tail(messages, 1), stop_now$last_message)
    expect_unchanged()
  }

  sync_with(db, "leads", chunk_size = 2)
  expect_identical(rows_of(db, "leads")$id, 1:5)
  expect_identical(ref_type(db, "leads")[1], "uuid")
  expect_identical(rows_of(db, "mine")$own, rep(1L, 5))
})

test_that("every table that fails is named at the end, and the others are synced", {
  sides <- local_older_copies()
  db <- sides$local
  run_sql(sides$production, db, "CREATE TABLE {s}.last AS SELECT 1 AS id")
  download <- download_table_via_ssh
  local_mocked_bindings(
    download_table_via_ssh = function(table, ...) {
      if (endsWith(table, ".leads")) stop("no answer")
      download(table, ...)
    }
  )
  append <- DBI::dbAppendTable
  local_mocked_bindings(dbAppendTable = function(conn, name, value, ...) {
    if ("payload" %in% names(value)) stop("disk full")
    append(conn, name, value, ...)
  }, .package = "DBI")

  messages <- sync_with(db, c("leads", "calls", "last"))

  expect_match(messages, "calls could not be synced: .*disk full", all = FALSE)
  expect_match(messages, "Error: 2 table\\(s\\) could not be synced: \\S+\\.leads, \\S+\\.calls\\.", all = FALSE)
  expect_identical(rows_of(db, "last")$id, 1L)
  expect_identical(ref_type(db, "calls"), "text")
})

test_that("another program can read the old table until the new one is complete", {
  sides <- local_older_copies()
  db <- sides$local
  other <- local_other_session()
  DBI::dbExecute(other, "SET lock_timeout = '1s'")
  append <- append_table_file
  seen <- new.env()
  local_mocked_bindings(append_table_file = function(...) {
    append(...)
    seen$type <- ref_type(list(con = other, schema = db$schema), "leads")
  })

  sync_with(db, "leads")

  expect_identical(seen$type, "text")
  expect_identical(ref_type(db, "leads"), "uuid")
})

test_that("a new table that a closed R session has left is removed by the next call", {
  sides <- local_older_copies()
  db <- sides$local
  sync_with(db, "leads")
  DBI::dbExecute(db$con, "CREATE TABLE billomatics_sync.new_table AS SELECT 1 AS id")

  expect_match(sync_with(db, "leads"), "Kein Download", all = FALSE)

  expect_false(has_new_table(db))
})

test_that("a call ends at once when the connection to the local database is lost", {
  sides <- local_older_copies()
  db <- sides$local
  first <- local_other_session()
  id <- DBI::dbGetQuery(first, "SELECT pg_backend_pid() AS id")$id
  before_download("leads", function() DBI::dbGetQuery(db$con, sprintf("SELECT pg_terminate_backend(%d)", id)))

  messages <- suppressWarnings(sync_with(list(con = first, schema = db$schema), c("leads", "calls")))

  expect_match(messages, "\\.leads\n$", all = FALSE)
  expect_false(any(grepl("^\U0001f4e5 .*\\.calls", messages)))
  expect_match(messages, "Error: The connection to the local database was lost", all = FALSE)
})

test_that("a table counts as failed when the local connection is lost while it gets its indexes", {
  sides <- local_older_copies()
  db <- sides$local
  run_sql(sides$production, db, "INSERT INTO {s}.leads (id) SELECT generate_series(2, 5)",
          "CREATE TABLE {s}.fresh (id int)", "CREATE INDEX idx_leads ON {s}.leads (ref)", "CREATE INDEX idx_fresh ON {s}.fresh (id)")
  execute <- DBI::dbExecute

  for (table in c("leads", "fresh")) {
    first <- local_other_session()
    id <- DBI::dbGetQuery(first, "SELECT pg_backend_pid() AS id")$id
    messages <- local({
      local_mocked_bindings(dbExecute = function(conn, statement, ...) {
        if (grepl(paste0("CREATE INDEX idx_", table), statement)) {
          DBI::dbGetQuery(db$con, sprintf("SELECT pg_terminate_backend(%d, 5000)", id))
        }
        execute(conn, statement, ...)
      }, .package = "DBI")
      suppressWarnings(sync_with(list(con = first, schema = db$schema), table))
    })
    expect_match(messages, "Error: The connection to the local database was lost", all = FALSE)
  }

  expect_identical(rows_of(db, "leads")$id, 1L)
  expect_identical(local_copy_states(db$con, paste0(db$schema, ".leads"))[[1]], "old")
})

test_that("a view whose columns have changed on production gets the new columns", {
  sides <- local_older_copies()
  db <- sides$local
  sync_with(db, "leads")
  run_sql(sides$production, db, "CREATE VIEW {s}.v AS SELECT id AS lead_id FROM {s}.leads")
  run_sql(db$con, db, "CREATE VIEW {s}.v AS SELECT id, ref FROM {s}.leads",
          "CREATE VIEW {s}.number AS SELECT count(*)::int AS n FROM {s}.v", "CREATE VIEW {s}.refs AS SELECT ref FROM {s}.v")

  messages <- sync_with(db, "v", update_local_tables = TRUE)

  expect_identical(rows_of(db, "v"), data.frame(lead_id = 1L))
  # The views on it come back, or are reported when they read a column that is gone
  expect_identical(rows_of(db, "number")$n, 1L)
  expect_match(messages, "refs could not be created", all = FALSE)
  expect_length(dropped_definitions(db, "refs"), 1)
  expect_identical(dropped_definitions(db, "number"), character())
  expect_false(any(grepl("^Error", messages)))
})

test_that("a view whose columns have changed stays when a materialized view or a function needs it", {
  sides <- local_older_copies()
  db <- sides$local
  sync_with(db, "leads")
  run_sql(sides$production, db, "CREATE VIEW {s}.v AS SELECT id AS lead_id FROM {s}.leads")
  run_sql(db$con, db, "CREATE VIEW {s}.v AS SELECT id, ref FROM {s}.leads", "CREATE VIEW {s}.top AS SELECT id FROM {s}.v",
          "CREATE MATERIALIZED VIEW {s}.mine AS SELECT count(*)::int AS n FROM {s}.top",
          "CREATE FUNCTION {s}.first_v() RETURNS SETOF {s}.v LANGUAGE sql AS 'SELECT * FROM {s}.v LIMIT 1'")

  messages <- sync_with(db, "v", update_local_tables = TRUE)

  kept <- grep("view \\S+\\.v could not be created here: .*The local view is kept", messages, value = TRUE)
  expect_match(kept, "materialized view \\S+\\.mine depends on")
  expect_match(kept, "function \\S+\\.first_v\\(\\) depends on")
  expect_named(rows_of(db, "v"), c("id", "ref"))
  expect_identical(rows_of(db, "mine")$n, 1L)
  expect_identical(rows_of(db, "first_v()")$id, 1L)
  expect_identical(rows_of(db, "top")$id, 1L)
  expect_length(dropped_definitions(db, "top"), 0)

  run_sql(db$con, db, "DROP MATERIALIZED VIEW {s}.mine", "DROP FUNCTION {s}.first_v()")
  sync_with(db, "v", update_local_tables = TRUE)
  expect_named(rows_of(db, "v"), "lead_id")
})

test_that("a pool that the call has made itself is closed after an error and after Esc, and open otherwise", {
  sides <- local_older_copies()
  connect <- function(during_download) {
    own <- pool::dbPool(RPostgres::Postgres(), host = "localhost", user = "postgres", dbname = "postgres",
                        port = as.integer(Sys.getenv("BILLOMATICS_TEST_PG_PORT")))
    local_mocked_bindings(connect_with_retry = function(...) list(connection = own, local_pw = "password"),
                          connect_to_studyflix_ssh = function(...) {
                            during_download()
                            list("session", "passphrase")
                          })
    expect_no_warning(messages <- sync_with(list(con = NULL, schema = sides$local$schema), "leads",
                                            local_pw = "password"))
    list(pool = own, messages = messages)
  }

  failed <- connect(function() stop("no VPN"))
  expect_match(failed$messages, "Error: no VPN", all = FALSE)
  expect_false(failed$pool$valid)
  stopped <- connect(function() rlang::interrupt())
  expect_match(stopped$messages, "Esc", all = FALSE)
  expect_false(stopped$pool$valid)
  ended <- connect(function() NULL)
  expect_identical(DBI::dbGetQuery(ended$pool, "SELECT 1 AS n")$n, 1L)
  pool::poolClose(ended$pool)
})

test_that("the connection that looks for the local database is closed after an error", {
  db <- local_test_schema()
  connect <- DBI::dbConnect
  opened <- new.env()
  local_mocked_bindings(
    dbConnect = function(...) {
      opened$con <- connect(...)
      opened$con
    },
    dbGetQuery = function(...) stop("no answer"), .package = "DBI"
  )

  expect_error(quietly(postgres_connect_intern_function(
    local_port = as.integer(Sys.getenv("BILLOMATICS_TEST_PG_PORT")), local_pw = "password", force_interactive = TRUE
  )), "no answer")

  expect_false(DBI::dbIsValid(opened$con))
})

# Every rule of the test's tables, as PostgreSQL writes it
table_rules <- function(con, db) {
  rules <- DBI::dbGetQuery(con, sprintf("
    WITH t AS (
      SELECT oid AS id, relname::text AS table_name FROM pg_class
      WHERE relnamespace = '%s'::regnamespace AND relkind = 'r'
    )
    SELECT table_name, 'NOT NULL ' || attname AS rule
      FROM t JOIN pg_attribute ON attrelid = id AND attnum > 0 AND attnotnull
    UNION ALL SELECT table_name, 'identity ' || attname FROM t JOIN pg_attribute ON attrelid = id AND attidentity <> ''
    UNION ALL SELECT table_name, pg_get_indexdef(indexrelid) FROM t JOIN pg_index ON indrelid = id
    UNION ALL SELECT table_name, conname || ' ' || pg_get_constraintdef(k.oid)
      FROM t JOIN pg_constraint k ON conrelid = id AND contype IN ('p', 'u', 'x', 'c', 'f')
    UNION ALL SELECT table_name, 'default ' || adnum || ' ' || pg_get_expr(adbin, adrelid)
      FROM t JOIN pg_attrdef ON adrelid = id
    UNION ALL SELECT table_name, 'comment ' || objsubid || ' ' || description
      FROM t JOIN pg_description ON objoid = id AND classoid = 'pg_class'::regclass
    UNION ALL SELECT table_name, pg_get_triggerdef(g.oid) FROM t JOIN pg_trigger g ON tgrelid = id AND NOT tgisinternal
  ", db$schema))
  sort(paste(rules$table_name, rules$rule), method = "radix")
}

test_that("a synced table has the same keys, NOT NULL rules, indexes, checks, defaults and comments", {
  sides <- local_older_copies()
  db <- sides$local
  # The table that a foreign key points to comes after it
  tables <- c("Order Items", "log", "parent")
  run_sql(
    sides$production, db, "DROP TABLE {s}.leads, {s}.calls",
    "CREATE FUNCTION {s}.touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
    "CREATE TABLE {s}.parent (a int, b int, CONSTRAINT pk_other PRIMARY KEY (b, a))",
    # Its first NOT NULL column is not in the key, and its identity column is not the key
    "CREATE TABLE {s}.\"Order Items\" (
      kind text NOT NULL, nr bigint GENERATED ALWAYS AS IDENTITY, \"Order ID\" text PRIMARY KEY, a int, b int,
      above text CONSTRAINT fk_above REFERENCES {s}.\"Order Items\",
      amount numeric(12,2) CHECK (amount > 0), doubled numeric GENERATED ALWAYS AS (amount * 2) STORED,
      v1 text DEFAULT 'x|y', v2 text DEFAULT E'two\\nlines', v3 text DEFAULT ' it''s \\ ', v4 serial, period int4range,
      CONSTRAINT fk_two FOREIGN KEY (b, a) REFERENCES {s}.parent ON DELETE SET NULL ON UPDATE CASCADE,
      CONSTRAINT uq_nulls UNIQUE NULLS NOT DISTINCT (v1, v4),
      CONSTRAINT uq_late UNIQUE (v2) DEFERRABLE INITIALLY DEFERRED,
      CONSTRAINT uq_include UNIQUE (v3) INCLUDE (kind), CONSTRAINT ex EXCLUDE USING gist (period WITH &&),
      CONSTRAINT pipe CHECK (v1 || '|' <> '|')
    )",
    "INSERT INTO {s}.parent VALUES (1, 2)",
    "INSERT INTO {s}.\"Order Items\" (kind, \"Order ID\", a, b, above, amount)
      VALUES ('UNIQUE', 'A 1', 1, 2, 'A 1', 5)",
    "ALTER TABLE {s}.\"Order Items\" ADD CONSTRAINT late CHECK (kind = 'new') NOT VALID",
    "CREATE UNIQUE INDEX uq_plain ON {s}.\"Order Items\" (kind)",
    "CREATE UNIQUE INDEX uq_partial ON {s}.\"Order Items\" (lower(kind)) WHERE a > 1",
    "CREATE INDEX idx_word ON {s}.\"Order Items\" ((v1 || '|')) WHERE kind = 'UNIQUE'",
    "COMMENT ON TABLE {s}.\"Order Items\" IS E'  a table\\nwith | and \\\\ '",
    "COMMENT ON COLUMN {s}.\"Order Items\".\"Order ID\" IS 'it''s x | y'",
    "CREATE TRIGGER trg BEFORE UPDATE ON {s}.\"Order Items\" FOR EACH ROW WHEN (NEW.v1 <> 'x|y')
      EXECUTE FUNCTION {s}.touch()",
    "CREATE TABLE {s}.log (id bigint GENERATED ALWAYS AS IDENTITY, note text)",
    "INSERT INTO {s}.log (note) VALUES ('a'), ('b')"
  )
  run_sql(db$con, db, "DROP TABLE {s}.leads, {s}.calls")
  on_production <- table_rules(sides$production, db)
  # Production does not use these two, so they stay out
  run_sql(sides$production, db, "CREATE INDEX idx_invalid ON {s}.log (note)",
          "UPDATE pg_index SET indisvalid = FALSE WHERE indexrelid = '{s}.idx_invalid'::regclass",
          "CREATE TRIGGER off BEFORE UPDATE ON {s}.log FOR EACH ROW EXECUTE FUNCTION {s}.touch()",
          "ALTER TABLE {s}.log DISABLE TRIGGER off")

  messages <- sync_with(db, tables)

  expect_no_match(messages, "could not be added|Error")
  expect_identical(table_rules(db$con, db), on_production)
  # The identity column and the sequence go on after the highest value, and ids from production are accepted
  run_sql(db$con, db, "INSERT INTO {s}.log (note) VALUES ('c')", "INSERT INTO {s}.log (id, note) VALUES (9, 'd')")
  expect_equal(as.numeric(rows_of(db, "log")$id), c(1, 2, 3, 9))
})

test_that("a foreign key comes back when only the table that it points to is renewed", {
  sides <- local_older_copies()
  db <- sides$local
  run_sql(sides$production, db, "CREATE TABLE {s}.parent (id int PRIMARY KEY, updated_at timestamptz DEFAULT now())",
          "CREATE TABLE {s}.child (id int REFERENCES {s}.parent, updated_at timestamptz DEFAULT now())",
          "INSERT INTO {s}.parent VALUES (1)", "INSERT INTO {s}.child VALUES (1)")
  sync_with(db, c("parent", "child"))
  run_sql(sides$production, db, "INSERT INTO {s}.parent VALUES (2)")

  messages <- sync_with(db, c("parent", "child"), update_local_tables = TRUE)

  expect_no_match(messages, "\\.child\n|Error")
  expect_identical(sort(rows_of(db, "parent")$id), 1:2)
  expect_identical(table_rules(db$con, db)[1], paste0(
    "child child_id_fkey FOREIGN KEY (id) REFERENCES ", db$schema, ".parent(id)"
  ))
})

test_that("a key or index gets another name when a local table has the name that production gives it", {
  sides <- local_older_copies()
  db <- sides$local
  # Production has renamed the table since, and its indexes have kept their names
  create <- c("CREATE TABLE {s}.\"My table\" (id int PRIMARY KEY, code text)",
              "CREATE UNIQUE INDEX \"My index\" ON {s}.\"My table\" (code)")
  both_sides(sides, create)
  run_sql(sides$production, db, "ALTER TABLE {s}.\"My table\" RENAME TO old_table")

  messages <- sync_with(db, "old_table")

  expect_no_match(messages, "could not be added|Error")
  indexes <- DBI::dbGetQuery(db$con, sprintf(
    "SELECT indexdef FROM pg_indexes WHERE schemaname = '%s' AND tablename = 'old_table' ORDER BY 1", db$schema
  ))$indexdef
  expect_match(indexes, "^CREATE UNIQUE INDEX old_table_(code_idx|pkey) ON ")
  expect_length(indexes, 2)
})

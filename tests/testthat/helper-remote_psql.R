# For the tests of the local sync, the throwaway PostgreSQL of helper-postgres.R is also the production
# side: ssh::ssh_exec_internal() and ssh::ssh_exec_wait() run the remote psql command in a local bash,
# through a pg service file that points at the test server.

quietly <- function(expr) {
  utils::capture.output(result <- suppressMessages(expr))
  invisible(result)
}

# Whether the code ends with an interrupt, as after Esc, and not with an error
is_interrupted <- function(expr) {
  tryCatch({
    quietly(expr)
    FALSE
  }, interrupt = function(e) TRUE)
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
local_remote_psql <- function(env = parent.frame(), during = NULL, dbname = "postgres") {
  testthat::skip_if_not_installed("ssh")
  bash <- Sys.which("bash")
  psql <- Sys.which("psql")
  testthat::skip_if(bash == "" || psql == "", "bash and psql are not on the PATH")
  service_file <- withr::local_tempfile(fileext = ".conf", .local_envir = env)
  writeLines(c("[studyflix]", "host=localhost", paste0("port=", Sys.getenv("BILLOMATICS_TEST_PG_PORT")),
               "user=postgres", paste0("dbname=", dbname)), service_file)
  # The sessions on the production host run in UTC; the update check compares clock times
  withr::local_envvar(PGSERVICEFILE = service_file, PGCLIENTENCODING = "UTF8", PGTZ = "UTC", .local_envir = env)
  sent <- new.env()
  sent$commands <- character()
  sent$during <- during
  run <- function(command) {
    sent$commands <- c(sent$commands, command)
    # Metadata queries are COPYs too, but only the table's own rows come with quoted column names
    copies_rows <- grepl("COPY (SELECT \"", command, fixed = TRUE)
    hook <- if (copies_rows) sent$during
    if (copies_rows) sent$during <- NULL
    run_in_bash(bash, command, hook)
  }
  local_mocked_bindings(
    ssh_exec_internal = function(session, command, error) {
      stopifnot(!error)
      run(command)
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

# A second database on the test server as the production side, for tests where the two sides differ.
# It has the test's schema and one function: psql's answer for a database without any is not readable
local_production <- function(db, env = parent.frame()) {
  name <- paste0(db$schema, "_prod")
  DBI::dbExecute(db$con, paste("CREATE DATABASE", name))
  con <- DBI::dbConnect(RPostgres::Postgres(), host = "localhost",
                        port = as.integer(Sys.getenv("BILLOMATICS_TEST_PG_PORT")), user = "postgres", dbname = name)
  withr::defer({
    DBI::dbDisconnect(con)
    DBI::dbExecute(db$con, paste("DROP DATABASE", name, "WITH (FORCE)"))
  }, envir = env)
  DBI::dbExecute(con, paste("CREATE SCHEMA", db$schema))
  DBI::dbExecute(con, sprintf("CREATE FUNCTION %s.one() RETURNS integer LANGUAGE sql AS 'SELECT 1'", db$schema))
  local_remote_psql(env, dbname = name)
  con
}

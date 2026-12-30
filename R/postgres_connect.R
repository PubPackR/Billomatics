#' Connect to Local PostgreSQL Database with Optional Table Synchronization
#'
#' This function establishes a connection to a local PostgreSQL database. Optionally, it can load specified tables
#' from the production environment—either always or only if they are not yet available locally.
#'
#' The function can be used interactively (e.g., in RStudio) or in a server context.
#'
#' @param needed_tables A character vector of fully qualified table names in the format `"schema.table"`, e.g.,
#'        `c("raw.crm_leads", "analytics.dashboard_metrics")`. If `NULL`, no synchronization is performed.
#' @param con An existing PostgreSQL connection object. If `NULL`, a new connection will be established.
#' @param postgres_keys A list of credentials for the production database (required if `con = NULL` in server mode).
#'        Required fields: `password`, `user`, `dbname`, `host`, `port`.
#' @param update_local_tables Logical. If `TRUE`, tables are intelligently updated: only tables with an `updated_at`
#'   column
#'        are checked, and updates occur only when max(updated_at) on server > local or row count differs.
#'        If `FALSE` (default), only missing local tables will be downloaded.
#'        In both cases a local table that a version before 0.0.0.9209 copied is downloaded once more, also one
#'        that only a view in `needed_tables` reads: those copies can miss rows and have other column types than
#'        production.
#' @param ssh_key_path Path to the SSH key used to access the production database.
#' @param ssl_cert_path Path to the SSL certificate file for the database connection.
#' @param local_dbname,local_host,local_port,local_user,local_pw Parameters for configuring the local database
#'   connection.
#' @param local_password_is_product Logical. No longer used: since 0.0.0.9179 the table sync needs no decrypt
#'        key. Kept so existing calls keep working.
#' @param load_in_memory Logical. Currently not used. Default is `FALSE`.
#' @param chunk_size Integer. Number of rows to write into the local table at a time. Default is `10000`.
#'        Smaller values use less memory but may be slower. The download itself goes into a temporary file.
#' @param verbose Logical. If `TRUE`, shows detailed output including function loading, foreign keys, ID ranges, etc.
#'        If `FALSE` (default), only shows table name and progress bar.
#' @param path_to_keys_db Character. No longer used: since 0.0.0.9179 the table sync reads no keys database.
#'        Kept so existing calls keep working.
#' @param path_to_user_db Character. No longer used, as `path_to_keys_db`.
#' @param force_interactive Logical. If `TRUE`, forces interactive mode (local database connection) even if
#'   `interactive()` returns `FALSE`.
#'        If `FALSE`, forces non-interactive mode (production database connection). If `NULL` (default), uses the result
#'        of `interactive()`.
#'
#' @return Returns a connection object to the local database if a new connection is established.
#'         If a connection is passed in via `con`, it is returned unchanged.
#'
#' @details
#' - In interactive mode, if no connection is passed, the user will be prompted to enter the local database password.
#' - In server mode, a connection will only be established if `con` is `NULL`.
#' - If tables are specified, the function checks whether they already exist locally (unless
#'   `update_local_tables = TRUE`).
#' - With `update_local_tables = TRUE`, an SSH connection is established to intelligently check which tables need
#'   updating:
#'   - Tables without an `updated_at` column are skipped
#'   - Tables are only updated if max(updated_at) differs or row count has changed
#' - Missing or outdated tables will be automatically synchronized from the production environment.
#' - A table is only replaced once all its rows are here. When it cannot be downloaded or written, the older local
#'   copy and the views on it stay as they were, the other tables are still synced, and the error at the end names
#'   every table that failed. For a moment, both copies need disk space.
#' - Replacing a table drops the local views that read it; they are created again at the end. A view whose local
#'   definition no longer fits gets production's one. The definition of a view that cannot be created again is
#'   kept in the local table `billomatics_sync.dropped_views`, and the next call tries it once more. While
#'   tables are downloaded, all local definitions are kept there, so closing R in the meantime loses no view.
#' - A local table that something else has created, such as a script or an older version of this package, is
#'   replaced if it is in `needed_tables` and `update_local_tables = TRUE`. Otherwise it is kept, with a message.
#' - Only one R session at a time syncs into a local database. While another one does, a call waits, unless all
#'   its tables are there and `update_local_tables = FALSE`.
#' - A call also waits, with a message, while another program has a transaction open that uses what the sync has to
#'   read or change, for example DBeaver in manual commit mode.
#'
#' @examples
#' \dontrun{
#'   # Connect and only download missing tables
#'   con <- postgres_connect(
#'     needed_tables = c("raw.crm_leads", "analytics.dashboard_metrics"),
#'     update_local_tables = FALSE
#'   )
#'
#'   # For tables with very long texts, reduce chunk size to use less memory
#'   con <- postgres_connect(
#'     needed_tables = c("raw.large_table"),
#'     chunk_size = 1000  # Write 1,000 rows at a time
#'   )
#'
#'   # Enable verbose output for detailed progress information
#'   con <- postgres_connect(
#'     needed_tables = c("raw.crm_leads"),
#'     verbose = TRUE  # Shows detailed output (functions loaded, ID ranges, etc.)
#'   )
#'
#'   # Force interactive mode (local DB) even when running from a script
#'   con <- postgres_connect(
#'     force_interactive = TRUE,
#'     local_pw = "your_password"
#'   )
#' }
#'
#' @export
postgres_connect <- function(postgres_keys = NULL,
                             ssl_cert_path = "../../metabase-data/postgres/eu-central-1-bundle.pem",
                             needed_tables = NULL,
                             con = NULL,
                             update_local_tables = FALSE,
                             ssh_key_path = NULL,
                             local_dbname = "studyflix_local",
                             local_host = "localhost",
                             local_port = 5432,
                             local_user = "postgres",
                             local_pw = NULL,
                             load_in_memory = FALSE,
                             local_password_is_product = FALSE,
                             chunk_size = 10000,
                             verbose = FALSE,
                             path_to_keys_db = NULL,
                             path_to_user_db = NULL,
                             force_interactive = NULL) {

  # Determine if we're in interactive mode
  is_interactive <- if (!is.null(force_interactive)) {
    force_interactive
  } else {
    interactive()
  }

  if (!is_interactive) { # Server Modus

    message("\u2139\ufe0f Server-Modus erkannt - Gebe nur Connection zur\u00fcck")
    if (is.null(con)) { # Wenn keine Connection übergeben wird, dann erstelle eine neue
      if (is.null(postgres_keys)) { # Wenn keine Keys übergeben werden, dann stoppe die Funktion
        stop("Bitte entweder eine bestehende Connection \u00fcbergeben ",
             "oder die Keys f\u00fcr eine neue Postgres-Verbindung.")
      }
      con <- postgres_connect_intern_function(postgres_keys = postgres_keys, force_interactive = force_interactive)
      return(con)
    }
    message("\u2139\ufe0f Server-Modus erkannt und bestehende Connection \u00fcbergeben. Gebe diese zur\u00fcck.")
    return(con)

  } else { # Interaktiver Modus

    message("\u2139\ufe0f Interaktiver Modus erkannt \u2013 verbinde mit lokaler PostgreSQL-Datenbank")
    if (is.null(con)) { # Wenn keine Connection übergeben wird, dann erstelle eine neue
      if (is.null(local_pw)) { # Wenn kein Passwort übergeben wird, dann frage es ab
        # Only the local database's password: since 0.0.0.9179 nothing else
        # (no keys database, no production credential) is unlocked with it.
        local_pw <- getPass::getPass(sprintf(
          "Password of your local PostgreSQL user '%s' (local database, not production):", local_user
        ))
        if (is.null(local_pw)) { # Wenn immer noch kein Passwort übergeben wird, dann stoppe die Funktion
          stop("Bitte entweder eine bestehende Connection \u00fcbergeben ",
               "oder das Passwort f\u00fcr die lokale DB angeben.")
        }
      }
      result <- connect_with_retry(postgres_keys = postgres_keys, local_pw = local_pw,
                                   local_host = local_host, local_port = local_port,
                                   local_user = local_user, local_dbname = local_dbname,
                                   ssl_cert_path = ssl_cert_path,
                                   force_interactive = force_interactive)

      con <- result$connection
      local_pw <- result$local_pw  # optional: updated password
      # After an error or Esc, nobody else has this pool. returnValue() is NULL then
      own_pool <- con
      on.exit(if (is.null(returnValue())) pool::poolClose(own_pool), add = TRUE)
    }

    # Wenn keine Tabellen angegeben sind, gebe nur die Verbindung zurück
    if (is.null(needed_tables)) {
      message("Keine Tabellen angegeben. Es werden keine Daten geladen.")
      return(con)
    }

    # The sync drops and recreates tables in the connection it gets, so it must be the local database
    connected_database <- DBI::dbGetQuery(con, "SELECT current_database() AS db")$db
    if (!identical(connected_database, local_dbname)) {
      stop(sprintf(paste0(
        "postgres_connect() would sync tables into the database '%s', but local_dbname is '%s'. ",
        "Pass a connection to the local database, or none, and set local_dbname to its name."
      ), connected_database, local_dbname), call. = FALSE)
    }

    # Two syncs at once would write into each other's tables and remove each other's kept view definitions.
    # The connection that runs the whole sync holds the lock, so PostgreSQL frees it when R is closed.
    # Everything that has to run before the lock is free needs on.exit(after = FALSE)
    con_to_return <- con
    timeout_before <- NULL
    if (inherits(con, "Pool")) con <- pool::poolCheckout(con)
    on.exit(suspendInterrupts(end_local_sync(con, con_to_return, timeout_before)), add = TRUE, after = FALSE)
    # Without a limit, a statement waits as long as another program has a transaction open that uses the same
    # table or view, without a message, and Esc has no effect on it. when_free() waits instead
    suspendInterrupts(timeout_before <- set_lock_timeout(con, "2s"))
    if (!try_sync_lock(con)) {
      # Not the time of a long download for a script that has all its tables
      only_waiting <- function(m) if (!inherits(m, "billomatics_waiting")) tryInvokeRestart("muffleMessage")
      if (!update_local_tables &&
            length(withCallingHandlers(postgres_get_tables_to_pull(needed_tables, con, FALSE),
                                       message = only_waiting)) == 0) {
        message("\u2705 Alle Tabellen bereits lokal vorhanden. Kein Download n\u00f6tig.")
        missing_views <- add_dropped_views(con, view_rows(character()))$name
        message(
          "\u2139\ufe0f Another R session is syncing the local database. Until it is done, a table that it renews ",
          "and the views on it can be missing.",
          if (length(missing_views) > 0) paste0(" Missing at the moment: ", paste(missing_views, collapse = ", "), ".")
        )
        return(con_to_return)
      }
      wait_for_sync_lock(con)
    }

    # Before anything is downloaded or built: the tables that are there now are older copies
    create_local_copy_records(con)
    # When R was closed during a sync, a new table can be left. try(): it does no harm, and the next call tries again
    try(drop_new_table(con), silent = TRUE)

    # Bei update_local_tables = TRUE: SSH-Verbindung für intelligente Prüfung aufbauen
    ssh_session_for_check <- NULL

    if (update_local_tables) {
      if (verbose) {
        message("\U0001f4e1 Baue SSH-Verbindung f\u00fcr intelligente Update-Pr\u00fcfung auf...")
      }

      # No credential is fetched: the remote psql calls connect through
      # application-user's pg service (see remote_psql()).
      ssh_session_for_check <- connect_to_studyflix_ssh(ssh_key_path = ssh_key_path, preset_ssh_key = "")

      # Automatisch trennen bei Funktionsende
      on.exit({
        try(ssh::ssh_disconnect(ssh_session_for_check[[1]]), silent = TRUE)
      }, add = TRUE)
    }

    # Bestimme zu downloadende Tabellen (mit intelligenter Prüfung falls update_local_tables = TRUE)
    tables_to_pull <- postgres_get_tables_to_pull(
      needed_tables, con, update_local_tables,
      ssh_session = if (!is.null(ssh_session_for_check)) ssh_session_for_check[[1]] else NULL,
      verbose = verbose
    )

    # Lade Tabellen aus der Produktion nacheinander, so wird der RAM nicht überlastet
    if (length(tables_to_pull) > 0) {
      first_table <- TRUE
      results <- ""  # Initialisiere results für den ersten Durchlauf
      # Tables of needed_tables that are not pulled count as loaded for foreign keys only when
      # update_local_tables checked that they are up to date. Otherwise a stale local parent would get
      # a foreign key from a child whose rows it lacks, and the child's insert would fail.
      available_tables <- if (update_local_tables) setdiff(needed_tables, tables_to_pull) else character()
      failed_tables <- character()

      # Verwende bestehende SSH-Session falls verfügbar
      if (!is.null(ssh_session_for_check)) {
        results <- ssh_session_for_check[[2]]  # SSH-Key für Wiederverwendung
      }

      # Replacing a table drops the views that read it, so the definitions of all local views are read first.
      # Those that an earlier call could not create again get another try
      views <- add_dropped_views(con, local_view_definitions(con))
      if (nrow(views) > 0 && verbose) {
        message(sprintf("\U0001f4be %d View(s) gesichert: %s", nrow(views), paste(views$name, collapse = ", ")))
      }
      # In an environment, so that what restore_local_views() has done is known also when Esc ends it
      state <- new.env()
      # When R is closed or the local connection breaks, nothing below runs any more: the next call then
      # brings the views back from the definitions kept here. report_views() removes those not needed
      state$views <- keep_local_definitions(con, views)
      # Esc or an error ends the call early: the views dropped until then come back, or are reported.
      # try(), so that the first error is the one the user sees. suspendInterrupts(), here and below: Esc
      # waits until the views are created and reported. After Esc, no view waits for another program again. The
      # list of the kept definitions can, and one more Esc ends that wait; the views are reported then too
      views_done <- FALSE
      on.exit(suspendInterrupts(if (!views_done) try({
        interrupted <- tryCatch({
          restore_local_views(con, state, wait = FALSE)
          FALSE
        }, interrupt = function(e) TRUE)
        report_views(con, state$views, interrupted = interrupted)
      })), add = TRUE, after = FALSE)

      queue <- tables_to_pull
      pulled_names <- character()
      view_tables <- list()  # The production tables under each view that is pulled
      repeat {
        while (length(queue) > 0) {
          table_name <- queue[1]
          queue <- queue[-1]
          pulled_names <- c(pulled_names, table_name)

          if (verbose) {
            message("\u2b07\ufe0f Ziehe Tabelle aus Produktion: ", table_name)
          }
          pulled <- tryCatch(
            postgres_pull_production_tables(
              table = table_name,  # einzeln übergeben
              local_con = con,
              ssh_key_path = ssh_key_path,
              load_in_memory = load_in_memory,
              load_functions_to_db = first_table, # Load Functions only in first run
              preset_ssh_key = results,
              available_tables = available_tables,
              chunk_size = chunk_size,
              verbose = verbose,
              # Without the update check, a table that is only local is no failure: it may not be deployed yet.
              # Nor is one that only a view needs
              keep_local_only = !update_local_tables || !table_name %in% needed_tables
            ),
            billomatics_table_failed = function(e) {
              # A connection that is lost takes the lock with it, and RPostgres opens a new one without a word
              if (!has_sync_lock(con)) {
                stop("The connection to the local database was lost, and the sync has ended with it; ",
                     "the messages above give the cause.", call. = FALSE)
              }
              e
            }
          )
          first_table <- FALSE  # Nach dem ersten Durchlauf nicht mehr TRUE setzen
          results <- pulled$passphrase  # Kept for the next table, also after a failure

          # A table that fails is collected and named at the end, after the views are restored. One that only a
          # view reads keeps its older copy; the view decides whether the script can go on
          if (inherits(pulled, "billomatics_table_failed")) {
            if (table_name %in% needed_tables) {
              failed_tables <- c(failed_tables, table_name)
            } else {
              message(sprintf("\u26a0 Table %s could not be renewed; its older local copy is kept.", table_name))
            }
          } else if (is.null(pulled$view_sql)) {
            available_tables <- c(available_tables, table_name)  # Füge die Tabelle der Liste hinzu
          } else {
            # The view is created after the last table; the older copies that it reads are renewed before.
            # Only the update mode prefers production's definition to a local one that fits
            state$views <- add_production_view(state$views, table_name, pulled$view_sql, first = update_local_tables)
            view_tables[[table_name]] <- pulled$view_tables
            queue <- c(queue, setdiff(local_copies_to_renew(con, pulled$view_tables), c(queue, pulled_names)))
          }
        }

        suspendInterrupts(restore_local_views(con, state))
        # A local definition can fail once a column has its production type, e.g. a cast to text that
        # PostgreSQL had dropped because the local column was text. Production's definition fits.
        lost <- setdiff(state$views$name[!is.na(state$views$error)], pulled_names)
        if (length(lost) == 0) break
        queue <- intersect(lost, needed_tables)
        # A needed view can read one that is not in needed_tables, so production is asked for those too
        unlisted <- setdiff(lost, needed_tables)
        if (length(unlisted) > 0) {
          pulled_names <- c(pulled_names, unlisted)
          found <- production_view_definitions(unlisted, ssh_key_path, results)
          for (i in seq_len(nrow(found))) {
            state$views <- add_production_view(state$views, found$name[i], found$sql[i], first = FALSE)
          }
        }
      }
      suspendInterrupts({
        views_done <- TRUE
        missing_views <- intersect(report_views(con, state$views), needed_tables)
      })
      # A needed view can fail because a table under it is not the copy that the sync made
      under_missing <- unlist(view_tables[missing_views])
      if (length(under_missing) > 0) {
        states <- local_copy_states(con, unique(under_missing))
        report_other_tables(names(states)[states == "other"])
      }

      # Nach dem Laden aller Tabellen: Finale Überprüfung aller Identity-Sequenzen
      # (als Sicherheit, falls irgendwo etwas schief ging)
      message("\U0001f504 \u00dcberpr\u00fcfe Identity-Sequenzen f\u00fcr alle Tabellen...")
      postgres_restart_identities(con = con)

      # A script must not go on with a missing or stale table, nor without a view it needs. In the default
      # mode a view only has to be there, so one that production does not have is fine once it is back
      failed_tables <- setdiff(failed_tables, missing_views)
      if (!update_local_tables) failed_tables <- setdiff(failed_tables, state$views$name[is.na(state$views$error)])
      if (length(failed_tables) + length(missing_views) > 0) {
        stop(
          if (length(failed_tables) > 0) {
            sprintf("%d table(s) could not be synced: %s. An older local copy stays as it was. ",
                    length(failed_tables), paste(failed_tables, collapse = ", "))
          },
          if (length(missing_views) > 0) {
            sprintf("%d view(s) could not be created: %s. ", length(missing_views),
                    paste(missing_views, collapse = ", "))
          },
          "The other tables are loaded; the messages above give the cause.", call. = FALSE
        )
      }

    } else {
      message("\u2705 Alle Tabellen bereits lokal vorhanden. Kein Download n\u00f6tig.")

      # Bei update_local_tables = TRUE: Funktionen trotzdem aktualisieren
      if (update_local_tables && !is.null(ssh_session_for_check)) {
        message("\U0001f504 Aktualisiere Funktionen...")
        sync_schemas_to_local(
          con = con,
          ssh_session = ssh_session_for_check[[1]],
          verbose = verbose
        )
        load_functions_to_new_db(
          con = con,
          function_string = get_all_functions(ssh_session_for_check[[1]]),
          verbose = verbose
        )
      }

      # Views that an earlier call dropped before R was closed: their tables can all be there by now. This call
      # may not need them, so it does not wait for another program; the next one tries again
      state <- new.env()
      state$views <- add_dropped_views(con, view_rows(character()))
      if (nrow(state$views) > 0) {
        suspendInterrupts({
          restore_local_views(con, state, wait = FALSE)
          report_views(con, state$views, production_asked = FALSE)
        })
      }
    }

    return(con_to_return)
  }
}

################################################################################-
# ----- Internal Functions -----

#' Connect to PostgreSQL with Retry on Password Failure
#'
#' This internal helper function tries to establish a PostgreSQL connection using the provided credentials.
#' If the first attempt fails (e.g. wrong password), it prompts the user to re-enter the password
#' via a secure prompt (`getPass::getPass`) and retries once.
#'
#' @param postgres_keys List of PostgreSQL connection keys or credentials.
#' @param local_pw Character. The initial password to use for the connection attempt.
#' @param local_host Character. The database host.
#' @param local_port Integer or Character. The database port.
#' @param local_user Character. The database username.
#' @param local_dbname Character. The database name.
#' @param ssl_cert_path Character. Path to the SSL certificate (if required).
#'
#' @return A list with two elements:
#' \describe{
#'   \item{connection}{The established database connection object.}
#'   \item{local_pw}{The password that was successfully used for the connection.}
#' }
#'
#' @keywords internal
#' @seealso \code{\link[getPass]{getPass}}
#' @examples
#' \dontrun{
#' result <- connect_with_retry(postgres_keys, local_pw, local_host, local_port, local_user,
#'                              local_dbname, ssl_cert_path)
#' con <- result$connection
#' local_pw <- result$local_pw
#' }
connect_with_retry <- function(postgres_keys, local_pw, local_host, local_port, local_user,
                               local_dbname, ssl_cert_path, force_interactive = NULL) {
  tryCatch({
    # Erster Verbindungsversuch
    con <- postgres_connect_intern_function(
      postgres_keys = postgres_keys,
      local_pw = local_pw,
      local_host = local_host,
      local_port = local_port,
      local_user = local_user,
      local_dbname = local_dbname,
      ssl_cert_path = ssl_cert_path,
      force_interactive = force_interactive
    )
    list(connection = con, local_pw = local_pw)
  }, error = function(e) {
    message("First connection attempt failed: ", e$message)
    retry_pw <- getPass::getPass(sprintf("Password of your local PostgreSQL user '%s', again:", local_user))

    # Zweiter Versuch
    con <- postgres_connect_intern_function(
      postgres_keys = postgres_keys,
      local_pw = retry_pw,
      local_host = local_host,
      local_port = local_port,
      local_user = local_user,
      local_dbname = local_dbname,
      ssl_cert_path = ssl_cert_path,
      force_interactive = force_interactive
    )
    list(connection = con, local_pw = retry_pw)
  })
}

#' Aufbau einer SSH-Verbindung mit Keyfile und Passphrase
#'
#' Diese Funktion stellt eine SSH-Verbindung zu einem Remote-Host her. Dabei wird ein privater SSH-Schlüssel
#' verwendet, dessen Pfad übergeben wird. Die zugehörige Passphrase wird interaktiv abgefragt (via `getPass()`).
#'
#' @param ssh_key_path Pfad zum privaten SSH-Key (z. B. `~/.ssh/id_rsa`).
#' @param remote_user Benutzername für den Remote-Login.
#' @param remote_host Adresse des Remote-Hosts (z. B. `server.example.com`).
#' @param passwd Optional. Passphrase für den SSH-Key. Wird interaktiv abgefragt, wenn nicht angegeben.
#' @param timeout Timeout in Sekunden für den SSH-Verbindungsaufbau. Standard: 60 Sekunden.
#'
#' @return Ein aktives SSH-Verbindungsobjekt vom Typ `ssh::ssh_session`.
#'
#' @details
#' - Die Funktion verwendet das Paket `ssh`, um eine Verbindung zum Remote-Server aufzubauen.
#' - Vor dem Verbindungsaufbau wird geprüft, ob der angegebene SSH-Key existiert.
#' - Bei Timeout-Problemen wird automatisch ein Retry-Mechanismus aktiviert. Die Anzahl der Versuche
#'   wird basierend auf dem `timeout`-Parameter berechnet (1 Versuch pro 10 Sekunden).
#' - Zwischen den Versuchen wird eine kurze Pause (2 Sekunden) eingelegt.
#' - Tritt ein Fehler beim Verbindungsaufbau auf, wird eine hilfreiche Fehlermeldung mit Lösungsvorschlägen ausgegeben.
#'
#' @examples
#' \dontrun{
#'   ssh_session <- establish_ssh_connection(
#'     ssh_key_path = "~/.ssh/id_rsa",
#'     remote_user = "mein_nutzer",
#'     remote_host = "remote.studyflix.de"
#'   )
#' }
#'
#' @seealso [ssh::ssh_connect()]
#'
#' @importFrom getPass getPass
#' @keywords internal
establish_ssh_connection <- function(ssh_key_path, remote_user, remote_host, passwd = "", timeout = 60) {
  # ssh is a Suggests: only interactive sessions open an SSH connection.
  billomatics_require("ssh", "an SSH connection to the server (postgres_connect() in an interactive session)")
  if (!file.exists(ssh_key_path)) {
    stop("Die angegebene SSH-Key-Datei existiert nicht: ", ssh_key_path)
  }

  if (is.null(passwd) || length(passwd) == 0 || passwd == "") {
    passwd <- getPass("Gib dein Passphrase f\u00fcr den SSH Key ein:")
  }

  #message("🔐 Aufbau SSH-Verbindung...")

  # Retry-Mechanismus mit mehreren Versuchen
  # libssh hat einen festen Timeout von ~10 Sekunden pro Versuch
  max_retries <- ceiling(timeout / 10)  # Anzahl der Versuche basierend auf gewünschtem Timeout

  for (attempt in 1:max_retries) {
    result <- tryCatch({
      if (attempt > 1) {
        message(sprintf("\U0001f504 Verbindungsversuch %d von %d...", attempt, max_retries))
      }

      ssh_session <- ssh::ssh_connect(
        host = paste0(remote_user, "@", remote_host),
        keyfile = ssh_key_path,
        passwd = passwd,
        verbose = FALSE
      )

      # Erfolgreiche Verbindung
      list(success = TRUE, session = ssh_session, error = NULL)

    }, error = function(e) {
      # Fehler aufgetreten
      list(success = FALSE, session = NULL, error = e)
    })

    # Wenn erfolgreich, gebe Session zurück
    if (result$success) {
      if (attempt > 1) {
        message("\u2705 SSH-Verbindung erfolgreich hergestellt")
      }
      return(list(result$session, passwd))
    }

    # Warte kurz zwischen Versuchen (außer beim letzten)
    if (attempt < max_retries) {
      Sys.sleep(2)
    } else {
      # Letzter Versuch fehlgeschlagen - Fehler werfen
      error_msg <- sprintf(
        paste0(
          "Fehler beim Aufbau der SSH-Verbindung nach %d Versuchen: %s\n\nM\u00f6gliche L\u00f6sungen:\n",
          "- \u00dcberpr\u00fcfe deine Netzwerkverbindung\n",
          "- Stelle sicher, dass du mit dem VPN verbunden bist (falls erforderlich)\n",
          "- \u00dcberpr\u00fcfe, ob der SSH-Server erreichbar ist\n",
          "- Versuche es sp\u00e4ter erneut"
        ),
        max_retries,
        result$error$message
      )
      stop(error_msg)
    }
  }
}

#' Pull production tables from a remote PostgreSQL database via SSH
#'
#' This internal utility function connects to the production environment via SSH, retrieves the specified table
#' from a PostgreSQL database, and stores it either in a local PostgreSQL database or an in-memory SQLite database.
#' It also loads metadata (like view definitions and SQL functions) if configured.
#'
#' @param table A single fully qualified table name (e.g., `"schema.table"`) to retrieve from the remote database.
#' @param local_con A live DBI connection to the local target database. Must be provided if `load_in_memory = FALSE`.
#' @param ssh_key_path File path to the private SSH key used to connect to the production environment. If `NULL`, a
#'   default path is assumed.
#' @param load_in_memory Logical. If `TRUE`, data is kept in memory (e.g. for testing or lightweight workflows). Not yet
#'   implemented.
#' @param load_functions_to_db Logical. If `TRUE` (default), all PostgreSQL functions from the remote DB are imported
#'   into the local DB.
#' @param preset_ssh_key Optional string name to select from preconfigured SSH key paths (e.g. `"ci"`).
#' @param available_tables Character vector of all known tables (optional). Used to assist metadata writing.
#' @param chunk_size Integer. Number of rows to write into the local table at a time. Default is `10000`.
#' @param verbose Logical. If `TRUE`, reports each step.
#' @param keep_local_only Logical. If `TRUE`, a table that exists locally but not on production is kept as it is.
#'   If `FALSE` (default), it counts as a failed download.
#'
#' @return A list with `passphrase`, that of the SSH key, so the next call can reuse it. For a view also
#'   `view_sql`, the statement that creates it, and `view_tables`, the production tables it reads. The remote psql calls
#'   connect through application-user's pg service; no production credential is fetched (see `remote_psql()`).
#'   Stops with an error of class `billomatics_table_failed`, which carries `table` and `passphrase`, when only
#'   this table cannot be downloaded or written; the cause is then in a message. When the SSH connection cannot be
#'   opened, the error has no class.
#'
#' @details
#' This function automatically checks whether the requested object is a table or a view. If it's a view,
#' the corresponding view definition is retrieved; `postgres_connect()` creates it after the last table.
#' If it's a table, the data is copied along with its metadata (like column types and keys).
#'
#' SSH and PostgreSQL sessions are automatically closed after the function completes.
#'
#' @keywords internal
postgres_pull_production_tables <- function(table = NULL,
                                            local_con = NULL,
                                            ssh_key_path = NULL,
                                            load_in_memory = FALSE,
                                            load_functions_to_db = TRUE,
                                            preset_ssh_key = "",
                                            available_tables = c(),
                                            chunk_size = 10000,
                                            verbose = FALSE,
                                            keep_local_only = FALSE) {

  # postgres_connect() decides the mode (interactive() or force_interactive) before it calls this function

  ssh_session <- connect_to_studyflix_ssh(ssh_key_path = ssh_key_path, preset_ssh_key = preset_ssh_key)

  # Automatisch trennen bei Funktionsende
  on.exit({
    # message("🔒 SSH-Verbindung wird geschlossen...")
    try(ssh::ssh_disconnect(ssh_session[[1]]), silent = TRUE)
  })

  # Lade Funktionen in die lokale DB, wenn es die erste Tabelle ist
  # Vorher alle Schemas der Produktion lokal sicherstellen, damit schema-qualifizierte
  # Funktionsdefinitionen (z. B. config.xxx) nicht an fehlenden Schemas scheitern
  if (load_functions_to_db) {
    sync_schemas_to_local(con = local_con, ssh_session = ssh_session[[1]], verbose = verbose)
    load_functions_to_new_db(con = local_con, function_string = get_all_functions(ssh_session[[1]]), verbose = verbose)
  }

  pulled <- tryCatch(
    copy_production_table(table, local_con, ssh_session[[1]], available_tables = available_tables,
                          chunk_size = chunk_size, verbose = verbose, keep_local_only = keep_local_only),
    error = function(e) {
      message(sprintf("\u274c Table %s could not be synced: %s", table, conditionMessage(e)))
      rlang::abort(sprintf("Table %s could not be synced.", table), class = "billomatics_table_failed",
                   table = table, passphrase = ssh_session[[2]])
    }
  )
  c(list(passphrase = ssh_session[[2]]), pulled)
}

#' Copy one production table into the local database, or get the definition of a view
#'
#' @param table,available_tables,chunk_size,verbose,keep_local_only As for `postgres_pull_production_tables()`.
#' @param local_con Local DBI connection.
#' @param ssh_session An open SSH session (the session object, not the list).
#' @return An empty list. For a view, a list with view_sql, the statement that creates it, and view_tables, the
#'   production tables it reads.
#' @noRd
copy_production_table <- function(table, local_con, ssh_session, available_tables, chunk_size, verbose,
                                  keep_local_only) {
  # ---- start ---- #
  table_is_view <- test_view_or_table(ssh_session, table)

  if (table_is_view) {

    view_sql <- unlist(get_requested_views(ssh_session, table))
    if (is.null(view_sql)) stop("the view has no definition on production.")
    view_tables <- query_production(tables_under_query(table), ssh_session)$table_name
    return(list(view_sql = view_sql, view_tables = view_tables))

  } else {

    split <- strsplit(table, "\\.")[[1]]
    schema <- split[1]
    table_name <- split[2]

    message(sprintf("\U0001f4e5 %s", table))
    metadata <- get_table_metadata(table, ssh_session)
    missing_on_production <- !is.null(metadata) && nrow(metadata$data_types) == 0
    if (missing_on_production) {
      if (keep_local_only && DBI::dbExistsTable(local_con, DBI::Id(schema = schema, table = table_name))) {
        message(sprintf("\u2139\ufe0f Table %s does not exist on production; the local table is kept.", table))
        record_local_copy(local_con, table)
        return(list())
      }
      stop("it does not exist on production.")
    }

    # The file can hold personal data, so it is deleted however this function ends
    table_file <- tempfile("billomatics_copy_", fileext = ".csv")
    on.exit(unlink(table_file), add = TRUE)
    # PostgreSQL calculates the generated columns itself and accepts no values for them
    columns <- setdiff(metadata$data_types$column_name, metadata$generated_columns$column_name)
    if (is.null(metadata)) stop("its columns could not be read.")
    download_table_via_ssh(table, columns, table_file, ssh_session)

    DBI::dbExecute(local_con, "SET client_min_messages TO WARNING;")
    execute_when_free(local_con, sprintf('CREATE SCHEMA IF NOT EXISTS "%s";', schema))
    DBI::dbExecute(local_con, "SET client_min_messages TO NOTICE;")

    write_table_with_metadata(con = local_con, schema = schema, table_name = table_name,
                              table_file = table_file, file_columns = columns, metadata = metadata,
                              available_tables = available_tables, chunk_size = chunk_size, verbose = verbose)

  }

  list()
}

#' Open the SSH session to the production host
#'
#' Connects as application-user to shiny.studyflix.info with the given key, or with
#' `C:/Users/<user>/.ssh/id_rsa` when none is given.
#'
#' @param ssh_key_path Path to the private SSH key, or `NULL` for the default path.
#' @param preset_ssh_key The key's passphrase; empty or `NULL` asks for it.
#' @return `list(session, passphrase)` from `establish_ssh_connection()`, or `list(NULL, NULL)` with a
#'   warning when the key file does not exist.
#' @noRd
connect_to_studyflix_ssh <- function(ssh_key_path = NULL, preset_ssh_key = "") {
  # SSH-Key automatisch bestimmen, falls nicht angegeben
  if (is.null(ssh_key_path)) {
    user <- Sys.getenv("USER")
    if (user == "") user <- Sys.getenv("USERNAME")
    ssh_key_path <- file.path("C:/Users", user, ".ssh", "id_rsa")
  }

  # Existenz des SSH-Keys prüfen
  if (!file.exists(ssh_key_path)) {
    warning(sprintf("\u274c Die angegebene SSH-Key-Datei existiert nicht: %s", ssh_key_path))
    return(list(NULL, NULL))
  }

  # Verbindung herstellen
  ssh_session <- establish_ssh_connection(
    ssh_key_path = ssh_key_path,
    remote_user = "application-user",
    remote_host = "shiny.studyflix.info",
    passwd = preset_ssh_key # Wird in establish_ssh_connection abgefragt, falls NULL
  )

  return(ssh_session)
}

#' Remote psql command for the production database
#'
#' Builds the psql call that runs on the Shiny host as application-user. The
#' connection comes from that user's ~/.pg_service.conf and ~/.pgpass, written
#' by Shiny-0-studyflix-infrastructure's pg-service role for the read-only role
#' olap2_devsync_ro. So the command carries no credential: sshd runs it as
#' `$SHELL -c "<command>"`, which every user on the host can read with ps.
#'
#' @param psql_args Character. Everything after the connection, e.g.
#'   `-t -A -c "SELECT 1"`, including any redirection that follows psql.
#' @return Character. The command for `run_remote()`.
#'
#' @keywords internal
# ---- start ---- #
remote_psql <- function(psql_args) {
  paste('psql "service=studyflix"', psql_args)
}

#' Remote psql command for a whole script
#'
#' @param sql The SQL. The shell passes a here-document on as it is, so its quotes need no escaping.
#' @return Character. The command; psql stops at the first error with an exit status other than 0.
#' @noRd
remote_psql_script <- function(sql) {
  # ---- start ---- #
  remote_psql(paste0("-X -q -v ON_ERROR_STOP=1 <<'BILLOMATICS_SQL'\n", sql, "\nBILLOMATICS_SQL"))
}

#' Run a command on the production host
#'
#' @param ssh_session An open SSH session (the session object, not the list).
#' @param command The command, from `remote_psql()` or `remote_psql_script()`.
#' @return A list with `stdout`, the output as a raw vector. Stops when the command fails, and goes on with
#'   the interrupt when the user presses Esc.
#' @noRd
run_remote <- function(ssh_session, command) {
  # ---- start ---- #
  output <- rawConnection(raw(), "wb")
  on.exit(close(output))
  finished <- tryCatch(
    receive_from_server(ssh_session, command, function(bytes) writeBin(bytes, output)),
    error = function(e) stop("the command on the server failed: ", conditionMessage(e), call. = FALSE)
  )
  if (!finished) stop_interrupted()
  list(stdout = rawConnectionValue(output))
}

#' Run a command on the production host and take its output piece by piece
#'
#' The ssh package looks for Esc only when no data is waiting, which on a fast connection can be never. An
#' interrupt during its callback ends only that call: the piece of up to 1 KB is lost, and the output goes on.
#' So the callback here holds interrupts back and asks for them itself. In the moment before it does so, ssh
#' can still lose a piece; the server therefore counts the bytes that it sends, and they must all arrive.
#'
#' @param ssh_session An open SSH session (the session object, not the list).
#' @param command The command, from `remote_psql()` or `remote_psql_script()`.
#' @param receive A function that takes a piece of the output, a raw vector.
#' @return `TRUE`, or `FALSE` when the user has pressed Esc. Stops with the cause when the command fails or a
#'   part of its output is missing.
#' @noRd
receive_from_server <- function(ssh_session, command, receive) {
  # ---- start ---- #
  state <- new.env()
  state$stopped <- FALSE
  state$pieces <- 0
  state$bytes <- 0
  state$report <- raw()

  take_piece <- function(bytes) {
    suspendInterrupts({
      if (!state$stopped) {
        receive(bytes)
        state$bytes <- state$bytes + length(bytes)
        state$pieces <- state$pieces + 1
        # Asking each time would double the time that R needs. Asking more rarely than now loses key presses:
        # R then looks for the interrupt by itself between two pieces, where ssh drops it
        if (state$pieces %% 4 == 0 && stop_requested()) state$stopped <- TRUE
      }
      # The interrupt waits until ssh asks for one. What still arrives before that is dropped
      if (state$stopped) rlang::interrupt()
    })
  }
  status <- tryCatch(
    ssh::ssh_exec_wait(ssh_session, reporting_command(command), std_out = take_piece,
                       std_err = function(bytes) suspendInterrupts(state$report <- c(state$report, bytes))),
    interrupt = function(e) NULL
  )
  if (state$stopped) stop_requested()  # Takes the interrupt that waits when ssh has not asked any more
  # ssh gives NULL after an interrupt
  if (state$stopped || is.null(status)) return(FALSE)

  report <- read_server_report(state$report)
  if (!identical(report$status, 0) || is.na(report$bytes)) {
    # After a broken connection, psql's status or the count is missing
    broken <- is.na(report$status) || report$status == 0
    ended <- if (broken) "the connection ended early" else sprintf("psql ended with status %.0f", report$status)
    stop(if (nzchar(report$cause)) report$cause else ended, call. = FALSE)
  }
  if (report$bytes != state$bytes) {
    stop(sprintf("only %.0f of %.0f bytes arrived, for example after Esc", state$bytes, report$bytes), call. = FALSE)
  }
  TRUE
}

#' Whether the user has pressed Esc
#'
#' R looks for an interrupt once in about 1,000 steps of the code that it runs, so an empty loop is enough.
#' Works inside of `suspendInterrupts()`, and takes the interrupt: the next call gives `FALSE`.
#'
#' @return `TRUE` or `FALSE`.
#' @noRd
stop_requested <- function() {
  # ---- start ---- #
  tryCatch({
    allowInterrupts(for (i in seq_len(1100)) NULL)
    FALSE
  }, interrupt = function(e) TRUE)
}

#' A command that reports how it ended and how many bytes it has sent
#'
#' The report goes to stderr: psql's exit status, and the lines that `dd` writes when it is done.
#'
#' @param command The command, from `remote_psql()` or `remote_psql_script()`.
#' @return The command with the report, for `read_server_report()`.
#' @noRd
reporting_command <- function(command) {
  # ---- start ---- #
  paste0("{ ", command, "\necho \"billomatics psql status $?\" >&2; } | LC_ALL=C dd bs=65536")
}

#' Read what a command has written to stderr
#'
#' @param stderr The raw bytes of stderr after a `reporting_command()`.
#' @return A list with psql's `status` and the number of `bytes` sent, both `NA` when they are missing, and
#'   `cause`, the text without these lines.
#' @noRd
read_server_report <- function(stderr) {
  # ---- start ---- #
  lines <- strsplit(iconv(rawToChar(stderr), "UTF-8", "UTF-8", sub = "byte"), "\r?\n")[[1]]
  number_in <- function(pattern) {
    found <- grepl(pattern, lines)
    if (any(found)) as.numeric(sub(pattern, "\\1", lines[found][sum(found)])) else NA_real_
  }
  psql_status <- "^billomatics psql status ([0-9]+)$"
  # dd's last line is "5000000 bytes (5.0 MB, 4.8 MiB) copied, 0.1 s, 50 MB/s", without the bracket for a few bytes
  bytes_sent <- "^([0-9]+) bytes? (\\(.*\\) )?copied, .*$"
  own <- grepl(paste(psql_status, bytes_sent, "^[0-9]+\\+[0-9]+ records (in|out)$", sep = "|"), lines)
  list(status = number_in(psql_status), bytes = number_in(bytes_sent),
       cause = trimws(paste(lines[!own], collapse = "\n")))
}

#' Go on with an interrupt that `receive_from_server()` has taken
#'
#' An interrupt and not an error, so that no `tryCatch(error = )` on the way takes it for a table that failed.
#'
#' @return Does not return.
#' @noRd
stop_interrupted <- function() {
  # ---- start ---- #
  message("\u23f9 The sync was interrupted. The tables loaded before it stay.")
  rlang::interrupt()
}

#' Quote names for SQL
#'
#' @param names Character vector of schema, table or column names.
#' @return The names in double quotes, each double quote inside a name doubled.
#' @noRd
quote_pg_names <- function(names) {
  # ---- start ---- #
  as.character(DBI::dbQuoteIdentifier(DBI::ANSI(), names))
}

#' Quote a fully qualified table name for SQL
#'
#' @param table `"schema.table"`.
#' @return `"schema"."table"`, with the quotes.
#' @noRd
quote_pg_table <- function(table) {
  # ---- start ---- #
  paste(quote_pg_names(strsplit(table, ".", fixed = TRUE)[[1]]), collapse = ".")
}

# NULL in a downloaded table file: one control character, which no text value consists of. Every
# other value is quoted, so an empty string, blanks, "NULL" and "\N" stay what they are.
null_in_table_file <- "\001"

#' Download the rows of one production table into a file over SSH
#'
#' One COPY reads the whole table. A single statement sees the table as it is at its start, so no row
#' is missing or comes twice when production changes during the download. The file goes to disk as it
#' arrives: the largest tables do not fit into memory.
#'
#' @param table Fully qualified table name, `"schema.table"`.
#' @param columns Names of the columns to download, in this order.
#' @param path The file to write: CSV without a header, NULL as `null_in_table_file`. It can hold
#'   personal data; the caller deletes it.
#' @param ssh_session An open SSH session (the session object, not the list).
#' @return `invisible(NULL)`. Stops with the cause when the download fails, and goes on with the interrupt when the
#'   user presses Esc.
#' @noRd
download_table_via_ssh <- function(table, columns, path, ssh_session) {
  # ---- start ---- #
  # paste0(), because sprintf() promises no more than 8192 bytes for one value
  query <- paste0(
    "COPY (SELECT ", paste(quote_pg_names(columns), collapse = ", "), " FROM ", quote_pg_table(table),
    ") TO STDOUT WITH (FORMAT csv, FORCE_QUOTE *, NULL E'\\x01', ENCODING 'UTF8');"
  )
  command <- remote_psql_script(query)

  transfer <- new.env()
  transfer$bytes <- 0
  transfer$shown <- 0

  copy_to_file <- function() {
    target <- file(path, open = "wb")
    on.exit(close(target))
    receive_from_server(ssh_session, command, function(bytes) {
      writeBin(bytes, target)
      transfer$bytes <- transfer$bytes + length(bytes)
      if (transfer$bytes - transfer$shown >= 1e6) {
        transfer$shown <- transfer$bytes
        cat(sprintf("\r  \u23f3 %.0f MB", transfer$bytes / 1e6))
        flush.console()
      }
    })
  }
  finished <- tryCatch(copy_to_file(), error = function(e) conditionMessage(e))
  if (transfer$shown > 0) cat("\n")

  if (is.character(finished)) stop("the download failed: ", finished, call. = FALSE)
  if (!finished) stop_interrupted()
  # A full disk cuts the file short without an error
  if (file.size(path) != transfer$bytes) {
    stop(sprintf("the download failed: only %.0f of %.0f bytes fit into the temporary folder %s",
                 file.size(path), transfer$bytes, dirname(path)), call. = FALSE)
  }
  invisible(NULL)
}

#' Write a downloaded table file into the new table
#'
#' The values stay text in R. PostgreSQL converts them to the types of the columns, so nothing is
#' rounded or cut on the way.
#'
#' @param con Local DBI connection.
#' @param path The file from `download_table_via_ssh()`.
#' @param columns Names of the file's columns, in its order.
#' @param chunk_size Rows to read and write at a time.
#' @return The number of rows written. Stops when a row cannot be read or written.
#' @noRd
append_table_file <- function(con, path, columns, chunk_size = 10000) {
  # ---- start ---- #
  written <- new.env()
  written$rows <- 0

  write_rows <- function(rows, position) {
    if (nrow(readr::problems(rows)) > 0) stop("a row of the downloaded file does not have one value per column")
    DBI::dbAppendTable(con, DBI::Id(schema = "billomatics_sync", table = "new_table"), as.data.frame(rows))
    written$rows <- written$rows + nrow(rows)
    TRUE # readr stops reading at FALSE
  }
  readr::read_csv_chunked(
    path, callback = readr::SideEffectChunkCallback$new(write_rows), chunk_size = chunk_size,
    col_names = columns, col_types = readr::cols(.default = readr::col_character()),
    na = null_in_table_file, trim_ws = FALSE, skip_empty_rows = FALSE, progress = FALSE
  )
  written$rows
}

#' Whether a production table is a view
#'
#' @param ssh_session An open SSH session (the session object, not the list).
#' @param table Fully qualified name, `"schema.table"`.
#' @return `TRUE` when information_schema lists it as a VIEW, otherwise `FALSE` (also for a
#'   materialized view or a table that does not exist).
#' @noRd
test_view_or_table <- function(ssh_session, table) {

  split <- strsplit(table, "\\.")[[1]]
  schema <- split[1]
  table_name <- split[2]

  cmd <- remote_psql(sprintf(
    '-t -A -c "SELECT table_type FROM information_schema.tables WHERE table_schema = \'%s\' AND table_name = \'%s\';"',
    schema,
    table_name
  ))
  result <- run_remote(ssh_session, cmd)
  output <- trimws(rawToChar(result$stdout))

  is_view <- tolower(output) == "view"

  return(is_view)
}

#' Restart every local identity column `id` after its highest value
#'
#' Leaves out a table that another program has locked, for example with a TRUNCATE in an open transaction. The
#' tables that the sync writes have their value already.
#'
#' @param con Local DBI connection.
#' @return `invisible(NULL)`; called for its effect on the identity sequences.
#' @noRd
postgres_restart_identities <- function(con) {

  # Alle Tabellen mit Identity-Spalte 'id' aus allen Schemas holen
  qry <- "
    SELECT table_schema, table_name
    FROM information_schema.columns
    WHERE column_name = 'id'
      AND is_identity = 'YES'
      AND table_schema NOT IN ('pg_catalog', 'information_schema')
      AND NOT EXISTS (
        SELECT FROM pg_catalog.pg_locks l
        JOIN pg_catalog.pg_class c ON c.oid = l.relation
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE l.mode = 'AccessExclusiveLock' AND l.granted AND l.pid <> pg_backend_pid()
          AND n.nspname = table_schema AND c.relname = table_name
      )
  "

  tables <- DBI::dbGetQuery(con, qry)
  if (nrow(tables) == 0) {
    message("Keine Identity-Spalten 'id' gefunden.")
    return(invisible(NULL))
  }

  for (i in seq_len(nrow(tables))) {
    schema <- tables$table_schema[i]
    table <- tables$table_name[i]

    set_identity_sequence(con, schema, table, "id")
  }

  invisible(NULL)
}

#' Let an identity column continue after its highest value
#'
#' With setval() and not ALTER TABLE, which waits for every transaction that has read the table.
#'
#' @param con Local DBI connection.
#' @param schema,table_name,column The identity column.
#' @return `invisible(NULL)`; called for its effect on the sequence.
#' @noRd
set_identity_sequence <- function(con, schema, table_name, column) {
  # ---- start ---- #
  table <- paste(quote_pg_names(c(schema, table_name)), collapse = ".")
  id <- quote_pg_names(column)
  query_when_free(con, sprintf(
    "SELECT setval(pg_get_serial_sequence(%s, %s), GREATEST(MAX(%s), 1), COALESCE(MAX(%s) >= 1, FALSE)) FROM %s",
    DBI::dbQuoteString(con, table), DBI::dbQuoteString(con, column), id, id, table
  ))
  invisible(NULL)
}

# What drop_local_relation() says when it cannot get the table in time. PostgreSQL's own message can be in the
# language of the server
table_in_use <- "another program is using the table or a view on it"

#' Drop a local table or view, and keep the definitions of the views that go with it
#'
#' The definitions are read once no other program can use the table any more, so that no view gets lost that
#' somebody has created or changed since the sync began.
#'
#' @param con Local DBI connection.
#' @param name Fully qualified name of the table or view, `"schema.name"`; it can be missing.
#' @param then SQL to run after the drop, with a semicolon at its end.
#' @param kind `"TABLE"` or `"VIEW"`. For a view, `then` creates it anew. The view is dropped only if its columns
#'   have changed, and only together with other views: when a materialized view or a function needs it, that is
#'   an error, because it would not come back.
#' @return `invisible(NULL)`; called for its effect. All of it is one statement: after an error, the table and
#'   its views are as they were. The error is `table_in_use` when another program has not freed the table within
#'   the `lock_timeout` that `postgres_connect()` sets.
#' @noRd
drop_local_relation <- function(con, name, then = "", kind = "TABLE") {
  # ---- start ---- #
  create_dropped_views(con)
  quoted <- quote_pg_table(name)
  if (kind == "VIEW") {
    # PostgreSQL changes the columns of a view only when it is dropped before
    try_without_drop <- paste("BEGIN", then, "RETURN; EXCEPTION WHEN invalid_table_definition THEN NULL; END;")
    # LOCK TABLE on a view locks the tables under it too. This one changes nothing and locks only the view
    lock <- sprintf("ALTER VIEW %s RESET (security_barrier);", quoted)
    # Without CASCADE, and with the names of all views on it: PostgreSQL then refuses when anything else needs one
    drop <- paste0("EXECUTE (
          WITH RECURSIVE views AS (
            SELECT to_regclass(", DBI::dbQuoteString(con, quoted), ")::oid AS id
            UNION
            SELECT reader.oid
            FROM views
            JOIN pg_catalog.pg_depend d ON d.refclassid = 'pg_catalog.pg_class'::regclass AND d.refobjid = views.id
              AND d.classid = 'pg_catalog.pg_rewrite'::regclass
            JOIN pg_catalog.pg_rewrite r ON r.oid = d.objid
            JOIN pg_catalog.pg_class reader ON reader.oid = r.ev_class AND reader.relkind = 'v'
          )
          SELECT 'DROP VIEW ' || string_agg(id::regclass::text, ', ') FROM views);")
  } else {
    try_without_drop <- ""
    lock <- sprintf("LOCK TABLE %s IN ACCESS EXCLUSIVE MODE;", quoted)
    drop <- sprintf("DROP TABLE %s CASCADE;", quoted)
  }
  dropped <- paste0(
    "unnest(saved_names, saved_definitions) AS saved (name, definition) WHERE saved.name NOT IN (SELECT name FROM (",
    local_views_query, ") AS still_there)"
  )
  DBI::dbExecute(con, paste0("DO $billomatics$
    DECLARE
      saved_names text[];
      saved_definitions text[];
      depending text;
    BEGIN
      SET LOCAL client_min_messages = warning;
      ", try_without_drop, "
      IF to_regclass(", DBI::dbQuoteString(con, quoted), ") IS NOT NULL THEN
        ", lock, "
        SELECT array_agg(name), array_agg(definition) INTO saved_names, saved_definitions
        FROM (", local_views_query, ") AS local_views;
        ", drop, "
      END IF;
      ", then, "
      DELETE FROM billomatics_sync.dropped_views WHERE ctid = ANY (ARRAY(
        SELECT kept.ctid FROM billomatics_sync.dropped_views AS kept, ", dropped, "
          AND kept.view_name = saved.name AND kept.definition = saved.definition
        FOR UPDATE OF kept SKIP LOCKED));
      INSERT INTO billomatics_sync.dropped_views (view_name, definition, dropped_at, try_again)
      SELECT saved.name, saved.definition, now(), true FROM ", dropped, ";
    EXCEPTION
      WHEN lock_not_available OR deadlock_detected THEN
        RAISE EXCEPTION '", table_in_use, "';
      WHEN dependent_objects_still_exist THEN
        GET STACKED DIAGNOSTICS depending = PG_EXCEPTION_DETAIL;
        RAISE EXCEPTION 'its columns have changed, but the local view is still needed: %. Drop that to get the new one',
          replace(depending, chr(10), ', ');
    END $billomatics$"))
  invisible(NULL)
}

#' Remove the new table of a table that the sync is writing
#'
#' @param con Local DBI connection.
#' @return `invisible(NULL)`; called for its effect. Does nothing when the table does not exist.
#' @noRd
drop_new_table <- function(con) {
  # ---- start ---- #
  if (DBI::dbExistsTable(con, DBI::Id(schema = "billomatics_sync", table = "new_table"))) {
    DBI::dbExecute(con, "DROP TABLE billomatics_sync.new_table")
  }
  invisible(NULL)
}

#' Replace a local table with its downloaded copy
#'
#' The rows go into `billomatics_sync.new_table` first. Once they are complete, the new table takes the place of
#' the old one and gets its keys, indexes and the rest from the production metadata, in one transaction. Until
#' then, and after an error or Esc, the old table and the views on it are as they were. Waits as long as another
#' program uses the old table.
#'
#' @param con Local DBI connection.
#' @param schema,table_name The local table; it can be missing.
#' @param table_file The rows, a file from `download_table_via_ssh()`.
#' @param file_columns Names of the file's columns, in its order: all but the generated ones.
#' @param metadata The table's metadata from `get_table_metadata()`.
#' @param available_tables Tables of this run, `"schema.table"`; a foreign key to any other table is
#'   skipped.
#' @param chunk_size Rows to write at a time.
#' @param verbose `TRUE` reports each step.
#' @return `invisible(NULL)`; called for its effect on the local database. Stops when rows fail to write.
#' @noRd
write_table_with_metadata <- function(con, schema, table_name, table_file, file_columns, metadata,
                                      available_tables, chunk_size = 10000, verbose = FALSE) {
  # ---- start ---- #
  table <- paste0(schema, ".", table_name)
  create_local_copy_records(con)
  when_free(con, function() drop_new_table(con))
  # Frees the disk space after an error or Esc; after the move, there is nothing left to remove
  on.exit(try(drop_new_table(con), silent = TRUE))
  DBI::dbExecute(con, generate_pg_create_table_simple(
    con, schema = "billomatics_sync", table_name = "new_table", data_types = metadata$data_types,
    generated_cols = metadata$generated_columns
  ))
  rows <- append_table_file(con, table_file, file_columns, chunk_size = chunk_size)

  move_new_table <- sprintf(
    "ALTER TABLE billomatics_sync.new_table RENAME TO %1$s; ALTER TABLE billomatics_sync.%1$s SET SCHEMA %2$s;",
    quote_pg_names(table_name), quote_pg_names(schema)
  )
  last_try <- new.env()
  when_free(con, function() {
    tryCatch(
      last_try$messages <- run_in_transaction(con, function(con) {
        drop_local_relation(con, table, then = move_new_table)
        record_local_copy(con, table)
        add_table_properties(con, schema, table_name, metadata, available_tables, verbose = verbose)
      }),
      error = function(e) {
        last_try$error <- conditionMessage(e)
        stop(e)
      }
    )
  }, reason = if (grepl(table_in_use, last_try$error, fixed = TRUE)) {
    sprintf(paste(
      "Table %s cannot be replaced yet, because another program is using it or a view on it, for example",
      "in a transaction in DBeaver that is still open. The sync goes on when that is done; Esc stops the sync."
    ), table)
  } else {
    used_by_others(con)
  })
  for (text in last_try$messages) message(text)
  if (verbose) message(sprintf("\u2705 %s: %.0f rows written", table, rows))
  invisible(NULL)
}

#' Give a local table the keys, indexes and the rest that it has on production
#'
#' Foreign keys to tables of this run, identity column and primary key, unique constraints, NOT NULL, defaults,
#' indexes, comments, check constraints and triggers. The sequences continue after the highest value.
#'
#' @param con Local DBI connection with an open transaction. One of these that does not fit the rows or the local
#'   database is left out, and the transaction goes on without it.
#' @param schema,table_name The local table, with all its rows.
#' @param metadata,available_tables,verbose As for `write_table_with_metadata()`.
#' @return Messages for the user, such as those on what was left out. Stops at any other error, such as a full disk,
#'   a refused file, a parallel worker that cannot start or a lost connection. When another program holds something
#'   up, the transaction then has to start anew.
#' @noRd
add_table_properties <- function(con, schema, table_name, metadata, available_tables, verbose = FALSE) {
  # ---- start ---- #
  meta <- metadata
  notes <- new.env()
  notes$text <- character()
  note <- function(...) notes$text <- c(notes$text, sprintf(...))
  # PostgreSQL decides what may be left out, as it knows the kind of an error and RPostgres passes on only the
  # text. An error of the first WHEN has nothing to do with the table, so it ends the transaction. So does a lost
  # connection. A file that Windows refuses, for example because a virus scanner holds it, is insufficient_privilege
  # for an index and internal_error for a temporary file. By default, the local user is a superuser and lacks no right.
  # When a parallel worker cannot start, only the text tells it from a sequence in another schema, which does not
  # fit. It is English or German, as for is_lock_timeout(); both have the word "parallel".
  # as.character(), because dbQuoteString() does not quote what glue_sql() has made
  add <- function(what, sql, tell = TRUE) {
    DBI::dbExecute(con, paste0("DO $billomatics$
      DECLARE
        detail text;
      BEGIN
        PERFORM set_config('billomatics.left_out', '', true);
        EXECUTE ", DBI::dbQuoteString(con, as.character(sql)), ";
      EXCEPTION
        WHEN lock_not_available OR transaction_rollback OR insufficient_resources OR operator_intervention
            OR system_error OR insufficient_privilege OR internal_error THEN
          RAISE;
        WHEN OTHERS THEN
          IF SQLSTATE = '55000' AND SQLERRM ILIKE '%parallel%' THEN
            RAISE;
          END IF;
          GET STACKED DIAGNOSTICS detail = PG_EXCEPTION_DETAIL;
          PERFORM set_config('billomatics.left_out', concat_ws(': ', SQLERRM, nullif(detail, '')), true);
      END $billomatics$"))
    error <- DBI::dbGetQuery(con, "SELECT current_setting('billomatics.left_out') AS error")$error
    if (tell && nzchar(error)) {
      note("\u26a0 Table %s.%s: %s could not be added: %s", schema, table_name, what, error)
    }
    !nzchar(error)
  }
  schema_quoted <- DBI::dbQuoteIdentifier(con, schema)
  table_name_quoted <- DBI::dbQuoteIdentifier(con, table_name)
  table_quoted <- paste0(schema_quoted, ".", table_name_quoted)

  # FOREIGN KEYS
  # They come first: they need the other table too, and when another program holds that one up, everything here
  # starts anew
  for (i in seq_len(NROW(meta$foreign_keys))) {
    fk <- meta$foreign_keys[i, ]
    # Nur anwenden, wenn die referenzierte Tabelle in diesem Run bereits geladen wurde
    # (veraltete lokale Tabellen können FK-Violations verursachen)
    if (!paste0(fk$referenced_schema, ".", fk$referenced_table) %in% available_tables) {
      if (verbose) {
        note("\u26a0 Foreign key skipped: %1$s \u2192 %2$s. Load %2$s before %1$s.", table_name, fk$referenced_table)
      }
      next
    }
    constraint_name <- glue::glue("fk_{table_name}_{fk$constraint_column}")
    added <- add(paste("the foreign key", constraint_name), glue::glue("
      ALTER TABLE {table_quoted}
        ADD CONSTRAINT {DBI::dbQuoteIdentifier(con, constraint_name)}
        FOREIGN KEY ({DBI::dbQuoteIdentifier(con, fk$constraint_column)})
        REFERENCES {DBI::dbQuoteIdentifier(con, fk$referenced_schema)}.{
          DBI::dbQuoteIdentifier(con, fk$referenced_table)
        } ({DBI::dbQuoteIdentifier(con, fk$referenced_column)})
        {if (fk$update_rule != 'NO ACTION') glue::glue('ON UPDATE {fk$update_rule}') else ''}
        {if (fk$delete_rule != 'NO ACTION') glue::glue('ON DELETE {fk$delete_rule}') else ''};
    "), tell = verbose)
    if (added && verbose) note("\u2714 FOREIGN KEY added: %s \u2192 %s", table_name, fk$referenced_table)
  }

  # IDENTITY and PRIMARY KEY
  # Hinweis: Der Fall "Identity-PK + zusaetzliche natuerliche PK-Spalten" (zusammengesetzter
  # PK inkl. Identity) wird bewusst nicht behandelt und kommt im Schema-Standard nicht vor.
  if (NROW(meta$identity_keys) > 0) {
    identity_column <- meta$identity_keys$column_name[1]
    # BY DEFAULT: the column accepts the ids from production in a later upsert too
    added <- add("the identity column", sprintf(
      "ALTER TABLE %1$s ALTER COLUMN %2$s SET NOT NULL, ALTER COLUMN %2$s ADD GENERATED BY DEFAULT AS IDENTITY,
        ADD PRIMARY KEY (%2$s)", table_quoted, DBI::dbQuoteIdentifier(con, identity_column)
    ))
    if (added) set_identity_sequence(con, schema, table_name, identity_column)
  } else if (NROW(meta$primary_keys) > 0) {
    # PK-Spaltennamen (ggf. mehrspaltig) in Metadaten-Reihenfolge
    pk_cols <- paste(DBI::dbQuoteIdentifier(con, meta$primary_keys$column_name), collapse = ", ")
    add("the primary key", sprintf("ALTER TABLE %s ADD PRIMARY KEY (%s)", table_quoted, pk_cols))
  }

  # UNIQUE CONSTRAINTS
  for (constraint_name in unique(meta$unique_constraints$constraint_name)) {
    unique_columns <- meta$unique_constraints$column_name[meta$unique_constraints$constraint_name == constraint_name]
    add(paste("the unique constraint", constraint_name), sprintf(
      "ALTER TABLE %s ADD CONSTRAINT %s UNIQUE (%s)", table_quoted, DBI::dbQuoteIdentifier(con, constraint_name),
      paste(DBI::dbQuoteIdentifier(con, unique_columns), collapse = ", ")
    ))
  }

  # NOT NULL
  for (col in meta$not_null_columns$column[-1]) { # Entfernen des ersten Elements, falls nötig
    add(paste("NOT NULL for the column", col), sprintf(
      "ALTER TABLE %s ALTER COLUMN %s SET NOT NULL", table_quoted, DBI::dbQuoteIdentifier(con, as.character(col))
    ))
  }

  # DEFAULT VALUES
  for (i in seq_len(NROW(meta$default_values))) {
    col <- meta$default_values$column_name[i]
    default <- meta$default_values$column_default[i]
    col_quoted <- DBI::dbQuoteIdentifier(con, col)

    if (grepl("^nextval\\(", default)) {
      sequence_name <- gsub("'", "", sub("^nextval\\((.*)::regclass\\)$", "\\1", default))
      # The sequence belongs to the column whose default it is
      add(paste("the sequence", sequence_name), sprintf(
        "CREATE SEQUENCE IF NOT EXISTS %s OWNED BY %s.%s", sequence_name, table_quoted, col_quoted
      ))
      # It continues after the highest value of its column; for an empty column, it starts at 1
      add(paste("the next value of the sequence", sequence_name), sprintf(
        "SELECT setval(%1$s, COALESCE(MAX(%2$s), 1), MAX(%2$s) IS NOT NULL) FROM %3$s",
        DBI::dbQuoteString(con, sequence_name), col_quoted, table_quoted
      ))
    }
    add(paste("the default of the column", col), sprintf(
      "ALTER TABLE %s ALTER COLUMN %s SET DEFAULT %s", table_quoted, col_quoted, default
    ))
  }

  # INDEXES
  # UNIQUE Indexes überspringen, da diese bereits über UNIQUE CONSTRAINTS erstellt wurden
  for (index_sql in grep("UNIQUE", meta$indexes$indexdef, value = TRUE, invert = TRUE)) {
    add(sprintf("an index (%s)", index_sql), index_sql)
  }

  # COMMENTS
  if (NROW(meta$table_comment) > 1) {
    add("the table's comment", glue::glue_sql(
      "COMMENT ON TABLE {schema_quoted}.{table_name_quoted} IS {comment};",
      comment = meta$table_comment[[1]][2], .con = con
    ))
  }
  for (i in seq_len(NROW(meta$column_comments))) {
    col <- meta$column_comments$column_name[i]
    # Schutz gegen defektes Parsing (z.B. bei '|' oder '\n' in Kommentartext):
    # gueltige PG-Spaltennamen enthalten kein '|' und keinen Whitespace
    if (is.na(col) || !nzchar(col) || grepl("[|[:space:]]", col)) next
    comment <- meta$column_comments$column_comment[i]
    if (is.na(comment)) next
    add(paste("the comment of the column", col), glue::glue_sql(
      "COMMENT ON COLUMN {schema_quoted}.{table_name_quoted}.{`col`} IS {comment};", .con = con
    ))
  }

  # CHECK CONSTRAINTS
  for (i in seq_len(NROW(meta$check_constraints))) {
    constraint_name <- meta$check_constraints$constraint_name[i]
    condition <- meta$check_constraints$check_condition[i]
    add(paste("the check", constraint_name), glue::glue_sql(
      "ALTER TABLE {schema_quoted}.{table_name_quoted} ADD CONSTRAINT {`constraint_name`} CHECK ({condition});",
      .con = con
    ))
  }

  # TRIGGERS
  for (i in seq_len(NROW(meta$triggers))) {
    add(paste("the trigger", meta$triggers$trigger_name[i]), meta$triggers$trigger_definition[i])
  }

  notes$text
}

#' The CREATE TABLE statement for a production table
#'
#' @param con DBI connection, for quoting identifiers.
#' @param schema Schema, or `NULL` for none.
#' @param table_name Table name.
#' @param data_types The columns in order (column_name, data_type), with the types as production spells
#'   them, e.g. `numeric(12,2)` or `text[]`.
#' @param generated_cols Generated columns (column_name, generation_expression), or `NULL`.
#' @return The SQL statement, a character string.
#' @noRd
generate_pg_create_table_simple <- function(con, schema = NULL, table_name, data_types, generated_cols = NULL) {

  full_table_name <- if (!is.null(schema)) {
    paste0(DBI::dbQuoteIdentifier(con, schema), ".", DBI::dbQuoteIdentifier(con, table_name))
  } else {
    DBI::dbQuoteIdentifier(con, table_name)
  }

  col_defs <- vapply(seq_len(nrow(data_types)), function(i) {
    col <- data_types$column_name[i]
    col_and_type <- paste(DBI::dbQuoteIdentifier(con, col), data_types$data_type[i])

    # Prüfe ob Spalte eine GENERATED COLUMN ist
    is_generated <- FALSE
    gen_expr <- NULL
    if (!is.null(generated_cols) && nrow(generated_cols) > 0) {
      gen_row <- generated_cols[generated_cols$column_name == col, ]
      if (nrow(gen_row) > 0) {
        is_generated <- TRUE
        gen_expr <- gen_row$generation_expression[1]
      }
    }

    if (is_generated) {
      # GENERATED COLUMN
      paste0(col_and_type, " GENERATED ALWAYS AS (", gen_expr, ") STORED")
    } else {
      col_and_type
    }
  }, character(1))

  sql <- paste0(
    "CREATE TABLE ", full_table_name, " (\n  ",
    paste(col_defs, collapse = ",\n  "),
    "\n);"
  )

  return(sql)
}

#' Classify a value as SQL keyword, function call, number, date or time, or string
#'
#' @param input_string One value as text.
#' @return `list(type, needs_quotes)`.
#' @noRd
categorize_sql_string <- function(input_string) {
  # Define known SQL functions and keywords
  sql_functions <- c("CURRENT_TIMESTAMP", "NOW()", "COUNT", "SUM", "AVG", "MAX", "MIN")

  # Check if the string is a known SQL function or keyword
  if (input_string %in% sql_functions) {
    return(list(type = "SQL Function/Keyword", needs_quotes = FALSE))
  }

  # Check if the string is a numeric value
  if (grepl("\\(", input_string)) {
    return(list(type = "Function", needs_quotes = FALSE))
  }

  # Check if the string is a numeric value
  if (grepl("^\\d+(\\.\\d+)?$", input_string)) {
    return(list(type = "Numeric Value", needs_quotes = FALSE))
  }

  # Check if the string represents a date/time value
  if (grepl("^\\d{4}-\\d{2}-\\d{2}$", input_string) || grepl("^\\d{2}:\\d{2}:\\d{2}$", input_string)) {
    return(list(type = "Date/Time Value", needs_quotes = TRUE))
  }

  # Default to string literal for general text
  return(list(type = "String Literal", needs_quotes = TRUE))
}

#' The CREATE OR REPLACE VIEW statements of production views
#'
#' @param ssh_session An open SSH session (the session object, not the list).
#' @param views Fully qualified view names, `"schema.view"`.
#' @return A list of SQL statements; a view without a definition is left out.
#' @noRd
get_requested_views <- function(ssh_session, views) {

  view_definitions <- list()

  for (view in views) {
    split <- strsplit(view, "\\.")[[1]]
    schema <- split[1]
    view_name <- split[2]

    message(paste("\U0001f4e5 Versuche View zu laden:", view))

    view_full_name <- sprintf('"%s"."%s"', schema, view_name)
    cmd <- remote_psql(sprintf(
      '-t -A -c "SELECT pg_get_viewdef(\'%s\'::regclass, true);"',
      view_full_name
    ))

    result <- run_remote(ssh_session, cmd)
    definition <- trimws(rawToChar(result$stdout))

    if (nchar(definition) > 0) {
      sql <- sprintf('CREATE OR REPLACE VIEW "%s"."%s" AS %s;', schema, view_name, definition)
      view_definitions <- c(view_definitions, sql)
    }

  }

  return(view_definitions)

}

#' All functions of the production database outside the system schemas
#'
#' @param ssh_session An open SSH session (the session object, not the list).
#' @return A tibble with schema_name, function_name, return_type, arguments and function_code.
#' @noRd
get_all_functions <- function(ssh_session) {

  # Abfrage, um alle definierten Funktionen abzurufen
  query <- "
COPY (
  SELECT
    n.nspname AS schema_name,
    p.proname AS function_name,
    pg_get_function_result(p.oid) AS return_type,
    pg_get_function_arguments(p.oid) AS arguments,
    pg_get_functiondef(p.oid) AS function_code
  FROM pg_proc p
  LEFT JOIN pg_namespace n ON n.oid = p.pronamespace
  WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
  ORDER BY n.nspname, p.proname
) TO STDOUT WITH CSV DELIMITER ',' QUOTE '\"' ESCAPE '\"';
"

  data_result <- execute_functions_query(query, ssh_session)

  # Gibt das DataFrame mit den Funktionen zurück
  return(data_result)
}

#' Query for the tables that views read
#'
#' @param relations Fully qualified names of views and tables, `"schema.name"`.
#' @return SQL that lists, as `table_name`, the tables among `relations` and those that the views among them
#'   read, also through other views.
#' @noRd
tables_under_query <- function(relations) {
  # ---- start ---- #
  paste0("
    WITH RECURSIVE relations AS (
      SELECT c.oid, c.relkind
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname || '.' || c.relname IN (", paste(DBI::dbQuoteString(DBI::ANSI(), relations), collapse = ", "), ")
      UNION
      SELECT source.oid, source.relkind
      FROM relations
      JOIN pg_catalog.pg_rewrite r ON r.ev_class = relations.oid
      JOIN pg_catalog.pg_depend d ON d.classid = 'pg_catalog.pg_rewrite'::regclass AND d.objid = r.oid
        AND d.refclassid = 'pg_catalog.pg_class'::regclass
      JOIN pg_catalog.pg_class source ON source.oid = d.refobjid
      WHERE relations.relkind = 'v'
    )
    SELECT n.nspname || '.' || c.relname AS table_name
    FROM relations
    JOIN pg_catalog.pg_class c ON c.oid = relations.oid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind IN ('r', 'p', 'm')")
}

#' The tables and views of the local database outside the system schemas
#'
#' @param con Local DBI connection.
#' @return A data frame with name (`"schema.name"`) and is_table.
#' @noRd
local_relations <- function(con) {
  # ---- start ---- #
  DBI::dbGetQuery(con, "
    SELECT n.nspname || '.' || c.relname AS name, c.relkind IN ('r', 'p') AS is_table
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND n.nspname NOT IN ('information_schema', 'pg_catalog')
  ")
}

#' Rows of the data frame with the views that a sync creates again
#'
#' @param name The views, `"schema.view"`.
#' @param local_sql The statement that creates each view as it was locally, or `NA`.
#' @param from_earlier_call `TRUE` for views that an earlier call could not create again.
#' @return A data frame with these three columns; newly_kept, which `keep_local_definitions()` sets;
#'   production_sql and production_first, which `add_production_view()` sets; and is_own, from_production,
#'   created_sql and error, which `restore_local_views()` sets.
#' @noRd
view_rows <- function(name, local_sql = rep(NA_character_, length(name)), from_earlier_call = FALSE) {
  # ---- start ---- #
  n <- length(name)
  data.frame(name = name, local_sql = local_sql, from_earlier_call = rep(from_earlier_call, n),
             newly_kept = rep(FALSE, n), production_sql = rep(NA_character_, n), production_first = rep(FALSE, n),
             is_own = rep(!from_earlier_call, n), from_production = rep(FALSE, n),
             created_sql = rep(NA_character_, n), error = rep(NA_character_, n),
             stringsAsFactors = FALSE)
}

# The views of the local database, as name and definition: the statement that creates the view
local_views_query <- paste(
  "SELECT schemaname || '.' || viewname AS name, 'CREATE OR REPLACE VIEW \"' || replace(schemaname, '\"', '\"\"') ||",
  "'\".\"' || replace(viewname, '\"', '\"\"') || '\" AS ' || definition AS definition",
  "FROM pg_catalog.pg_views WHERE schemaname NOT IN ('information_schema', 'pg_catalog')"
)

#' The views of the local database with the statements that create them
#'
#' @param con Local DBI connection.
#' @return The data frame of `view_rows()`.
#' @noRd
local_view_definitions <- function(con) {
  # ---- start ---- #
  local_views <- query_when_free(con, local_views_query)
  view_rows(local_views$name, local_views$definition)
}

#' Add the views that were dropped and are not back yet
#'
#' At the start of a call, those that an earlier call could not create again. A definition can fit again: a view
#' over two tables fails as long as only one of them has production's types. Later, also those that somebody has
#' created or changed while the sync ran (see `drop_local_relation()`).
#'
#' @param con Local DBI connection.
#' @param views The data frame from `local_view_definitions()`.
#' @param had_own For each view, `TRUE` when it had its local definition until it was dropped.
#' @param from_earlier_call `FALSE` once the call itself has dropped views.
#' @return `views` with a row for each name in `billomatics_sync.dropped_views` that does not exist locally,
#'   with its newest definition. A view whose name a production table has taken is left out: a script that
#'   lists the table must never read the old view in its place.
#' @noRd
add_dropped_views <- function(con, views, had_own = views$is_own, from_earlier_call = TRUE) {
  # ---- start ---- #
  dropped <- when_free(con, function() {
    if (has_dropped_views(con)) DBI::dbGetQuery(con, "
      SELECT DISTINCT ON (view_name) view_name, definition, try_again
      FROM billomatics_sync.dropped_views
      ORDER BY view_name, dropped_at DESC
    ")
  })
  if (is.null(dropped)) return(views)
  dropped <- dropped[dropped$try_again & !dropped$view_name %in% local_relations(con)$name, ]
  known <- match(dropped$view_name, views$name)
  for (i in which(!is.na(known) & !dropped$definition %in% views$local_sql)) {
    row <- known[i]
    if (identical(dropped$definition[i], views$created_sql[row])) {
      # Not somebody's change but production's version, which this call has created and dropped once more
      forget_dropped_view(con, views$name[row], views$created_sql[row])
      next
    }
    # Somebody has changed the view. Its definition before is only needed if the view did not have it any more
    if (views$newly_kept[row] && had_own[row]) forget_dropped_view(con, views$name[row], views$local_sql[row])
    views[row, c("local_sql", "from_earlier_call", "newly_kept")] <- list(dropped$definition[i], FALSE, FALSE)
  }
  is_new <- is.na(known)
  rbind(views, view_rows(dropped$view_name[is_new], dropped$definition[is_new], from_earlier_call = from_earlier_call))
}

#' Keep the definitions of the local views as long as the sync runs
#'
#' @param con Local DBI connection.
#' @param views The data frame from `add_dropped_views()`.
#' @return `views` with newly_kept, `TRUE` for a definition that was not in `billomatics_sync.dropped_views`
#'   before, or that another program is deleting there. `report_views()` removes the definitions that need not
#'   stay.
#' @noRd
keep_local_definitions <- function(con, views) {
  # ---- start ---- #
  for (i in which(!views$from_earlier_call)) {
    views$newly_kept[i] <- keep_dropped_view(con, views$name[i], views$local_sql[i], if_changing = TRUE)
  }
  views
}

#' Production's definitions of several views
#'
#' @param names Fully qualified names, `"schema.view"`.
#' @param ssh_key_path,passphrase The SSH key and its passphrase, as for `connect_to_studyflix_ssh()`.
#' @return A data frame with name and sql, the statement that creates the view. A name that is no view on
#'   production is left out; when production cannot be asked, the data frame is empty, with a message.
#' @noRd
production_view_definitions <- function(names, ssh_key_path, passphrase) {
  # ---- start ---- #
  query <- paste0(
    "SELECT schemaname, viewname, definition FROM pg_catalog.pg_views WHERE schemaname || '.' || viewname IN (",
    paste(DBI::dbQuoteString(DBI::ANSI(), names), collapse = ", "), ")"
  )
  found <- tryCatch({
    ssh_session <- connect_to_studyflix_ssh(ssh_key_path = ssh_key_path, preset_ssh_key = passphrase)
    on.exit(try(ssh::ssh_disconnect(ssh_session[[1]]), silent = TRUE))
    query_production(query, ssh_session[[1]])
  }, error = function(e) {
    message(sprintf("\u26a0 Production could not be asked for the views %s: %s", paste(names, collapse = ", "),
                    conditionMessage(e)))
    data.frame(schemaname = character(), viewname = character(), definition = character())
  })
  data.frame(
    name = sprintf("%s.%s", found$schemaname, found$viewname),
    sql = sprintf("CREATE OR REPLACE VIEW %s.%s AS %s", quote_pg_names(found$schemaname),
                  quote_pg_names(found$viewname), found$definition),
    stringsAsFactors = FALSE
  )
}

#' Add production's definition of a view
#'
#' @param views The data frame from `local_view_definitions()`.
#' @param name The view, `"schema.view"`; it may be new.
#' @param sql The statement that creates it.
#' @param first `TRUE` when it replaces the local definition, `FALSE` when it only stands in for one that
#'   no longer fits. Without a local definition it is always the first one.
#' @return `views` with the statement in production_sql, and with production_first.
#' @noRd
add_production_view <- function(views, name, sql, first) {
  # ---- start ---- #
  if (!name %in% views$name) views <- rbind(views, view_rows(name))
  row <- views$name == name
  views$production_sql[row] <- sql
  views$production_first[row] <- first | is.na(views$local_sql[row])
  views
}

#' Create the views that are missing, and those that get production's definition
#'
#' A view comes back with its local definition; production's stands in when that no longer fits. With
#' production_first it is the other way round, also for a view that exists. That one is dropped first, with the
#' views on it, if its columns have changed; they then come back like the others. A local table with the name of a
#' production view is replaced by the view. What was there stays when the view cannot be created, or when it
#' would have to be dropped and a materialized view or a function needs it. A view or table that exists and that
#' another program holds up counts as failed after the `lock_timeout` of the sync.
#'
#' @param con Local DBI connection.
#' @param state An environment with `views`, the data frame of `view_rows()`.
#' @param wait `TRUE` goes on, with a message, until no other program holds up a missing view any more; `FALSE`
#'   counts such a view as failed too. Either way, production's definition does not stand in for it.
#' @return `invisible(NULL)`. `state$views` then has is_own, `TRUE` for a view that has its local definition;
#'   from_production, `TRUE` for one that has production's; created_sql, the statement that would create that one
#'   again; and error, `NA` for a view that is as it should be. One whose production definition had to go first
#'   and failed has an error and can still exist as it was. When Esc or an error ends the function, `state$views`
#'   says what was done until then; a view that is still missing can then have no error.
#' @noRd
restore_local_views <- function(con, state, wait = TRUE) {
  # ---- start ---- #
  views <- state$views
  on.exit(state$views <- views)
  error_of <- function(code) {
    tryCatch({
      force(code)
      NA_character_
    }, error = function(e) conditionMessage(e))
  }
  create_from_production <- function(name, sql, relations) {
    is_table <- relations$is_table[relations$name == name]
    error <- if (length(is_table) > 0) {
      # When the view fails, what has its name is not dropped either. A second semicolon after the definition is
      # an error
      error_of(drop_local_relation(con, name, then = paste0(sub("[;[:space:]]+$", "", sql), ";"),
                                   kind = if (is_table) "TABLE" else "VIEW"))
    } else {
      error_of(DBI::dbExecute(con, sql))
    }
    if (is.na(error)) message(sprintf("\u2705 View %s created.", name))
    error
  }
  # Of this view only: to read a definition waits for another program that has changed the view. NA for a
  # materialized view
  local_sql_of <- function(name) {
    of_view <- paste0(local_views_query, " AND schemaname || '.' || viewname = ", DBI::dbQuoteString(con, name))
    query_when_free(con, of_view)$definition[1]
  }
  views$error <- rep(NA_character_, nrow(views))
  has_production <- character()
  told <- FALSE

  # A view can fail because one that it reads is not back yet, so it goes on as long as one more succeeds
  repeat {
    # Noted first: the next statement can wait for another program, and Esc can end it there
    had_own <- views$is_own
    views$is_own[!views$name %in% local_relations(con)$name] <- FALSE
    views <- add_dropped_views(con, views, had_own, from_earlier_call = FALSE)
    relations <- local_relations(con)
    is_missing <- !views$name %in% relations$name
    views$is_own[is_missing] <- FALSE
    # Another program can have created a view that failed before
    views$error[!is_missing & !views$production_first] <- NA_character_
    open <- which((views$production_first & !views$name %in% has_production) | is_missing)
    progress <- FALSE
    held_up <- FALSE
    for (i in open) {
      if (views$production_first[i]) {
        views$error[i] <- create_from_production(views$name[i], views$production_sql[i], relations)
        if (is.na(views$error[i])) {
          # Noted first: the query below can wait for another program, and Esc can end it there
          views[i, c("is_own", "from_production")] <- list(FALSE, TRUE)
          views$created_sql[i] <- local_sql_of(views$name[i])
          has_production <- c(has_production, views$name[i])
          progress <- TRUE
          next
        }
        if (is_missing[i] && is_lock_timeout(views$error[i])) {
          held_up <- TRUE
          if (wait) next
        }
      }
      if (is_missing[i] && !is.na(views$local_sql[i])) {
        local_error <- error_of(DBI::dbExecute(con, views$local_sql[i]))
        if (is.na(local_error)) {
          views[i, c("is_own", "from_production")] <- list(TRUE, FALSE)
          progress <- TRUE
        }
        if (is_lock_timeout(local_error)) held_up <- TRUE
        if (!views$production_first[i]) views$error[i] <- local_error
      }
    }

    # No other local definition fits, so production's stands in for one, and the local ones are tried again.
    # Not while another program holds up a view: its own definition can still fit, and those that read it too.
    # A view that reads another missing one comes last: its own definition can fit once that one is back
    if (!progress && !held_up) {
      stand_ins <- which(is_missing & !views$production_first & !is.na(views$production_sql))
      reads_missing <- vapply(stand_ins, function(i) {
        others <- setdiff(views$name[is_missing], views$name[i])
        any(vapply(others, grepl, logical(1), x = views$local_sql[i], fixed = TRUE))
      }, logical(1))
      for (i in stand_ins[order(reads_missing)]) {
        views$error[i] <- create_from_production(views$name[i], views$production_sql[i], relations)
        if (is.na(views$error[i])) {
          views$from_production[i] <- TRUE
          views$created_sql[i] <- local_sql_of(views$name[i])
          progress <- TRUE
          break
        }
        held_up <- is_lock_timeout(views$error[i])
        if (held_up) break
      }
    }
    if (progress) next
    if (!held_up || !wait) break
    told <- wait_for_others(con, told)
  }
  invisible(NULL)
}

#' Set how long a statement waits for a lock
#'
#' @param con Local DBI connection.
#' @param limit The new setting, e.g. `"2s"`; `"0"` is no limit.
#' @return The setting before.
#' @noRd
set_lock_timeout <- function(con, limit) {
  # ---- start ---- #
  before <- DBI::dbGetQuery(con, "SELECT current_setting('lock_timeout') AS lock_timeout")$lock_timeout
  DBI::dbExecute(con, sprintf("SET lock_timeout = '%s'", limit))
  before
}

#' Report the views that did not come back as they were, and keep only their definitions
#'
#' @param con Local DBI connection.
#' @param views The data frame that `restore_local_views()` has left in its `state`.
#' @param production_asked `FALSE` when the call has not looked for production's definitions; the message then
#'   says how to get one.
#' @param interrupted `TRUE` when Esc has ended `restore_local_views()`. The definitions are then only reported,
#'   and all of them stay kept: `views` can lack one that somebody has changed while the sync ran.
#' @return The names of the views that failed and do not exist locally any more.
#' @noRd
report_views <- function(con, views, production_asked = TRUE, interrupted = FALSE) {
  # ---- start ---- #
  relations <- local_relations(con)
  tables <- relations$name[relations$is_table]
  if (interrupted) {
    views$error[!views$name %in% relations$name & is.na(views$error)] <- "the call ended before its turn came."
  }

  # A view that is there with its local definition has it itself. One that got production's on purpose keeps
  # its local definition only if an earlier call had kept it
  is_view <- views$name %in% setdiff(relations$name, tables)
  not_needed <- is_view & (views$is_own | (views$from_production & views$production_first & views$newly_kept))
  if (!interrupted) {
    for (i in which(!is.na(views$local_sql) & not_needed)) forget_dropped_view(con, views$name[i], views$local_sql[i])
  }

  for (i in which(!is.na(views$local_sql) & is.na(views$error))) {
    name <- views$name[i]
    is_table <- name %in% tables
    replaced <- if (is_table) {
      "it is a table on production, so it is one here now."
    } else if (views$from_production[i] && !views$production_first[i]) {
      "its local definition no longer fits, so it has production's now."
    } else if (!views$from_production[i] && !views$is_own[i]) {
      "another program has created it anew while the sync ran."
    }
    if (!is.null(replaced)) {
      if (!interrupted) keep_dropped_view(con, name, views$local_sql[i], try_again = !is_table)
      message(sprintf("\u2139\ufe0f View %s: %s The local definition is kept in billomatics_sync.dropped_views.",
                      name, replaced))
    } else if (views$from_earlier_call[i] && !views$from_production[i]) {
      message(sprintf("\u2705 View %s, which an earlier call had lost, is back.", name))
    }
  }

  failed <- which(!is.na(views$error))
  for (i in failed) {
    name <- views$name[i]
    if (name %in% relations$name) {
      is_table <- name %in% tables
      message(sprintf("\u26a0 Production's view %s could not be created here: %s The local %s is kept.",
                      name, views$error[i], if (is_table) "table" else "view"))
      # As an older copy, every call would try it again. That is only right when the table was in use
      if (is_table && !grepl(table_in_use, views$error[i], fixed = TRUE)) record_local_copy(con, name)
      next
    }
    advice <- ""
    if (grepl("relation .* does not exist", views$error[i])) advice <- " Add the missing table to needed_tables."
    if (!production_asked) {
      advice <- paste(advice, "If production has the view, list it in needed_tables to get production's version.")
    }
    if (!is.na(views$local_sql[i])) {
      if (!interrupted) keep_dropped_view(con, name, views$local_sql[i])
      advice <- paste(advice, "Its local definition is kept in billomatics_sync.dropped_views, and the next",
                      "call tries it again. Delete it there if you do not need the view.")
    }
    message(sprintf("\u26a0 View %s could not be created: %s%s", name, views$error[i], advice))
  }
  setdiff(views$name[failed], relations$name)
}

#' Keep the definition of a local view that cannot be created again
#'
#' The definitions are in the local database, in `billomatics_sync.dropped_views`.
#'
#' @param con Local DBI connection.
#' @param name The view, `"schema.view"`.
#' @param sql The statement that created it.
#' @param try_again `FALSE` when the definition is only kept for the user to look up, because a production
#'   table has the view's name now; `TRUE` when the next calls try to create the view again.
#' @param if_changing What happens when another program is changing or deleting the kept definition in a
#'   transaction that is still open. `FALSE` leaves the definition to that program. `TRUE` keeps it once more, so
#'   that it is there whatever the other program does.
#' @return `TRUE` when the definition was not kept before, otherwise `FALSE`, invisibly.
#' @noRd
keep_dropped_view <- function(con, name, sql, try_again = TRUE, if_changing = FALSE) {
  # ---- start ---- #
  # The same definition once, as a view can be dropped by several calls, with the time of the last one:
  # add_dropped_views() takes the newest definition
  newly_kept <- when_free(con, function() {
    create_dropped_views(con)
    kept_before <- DBI::dbExecute(con, paste0(
      "UPDATE billomatics_sync.dropped_views SET dropped_at = now(), try_again = ", try_again,
      " WHERE ", unlocked_definition(con, name, sql)
    ))
    kept_before == 0 && DBI::dbExecute(con, paste0(
      "INSERT INTO billomatics_sync.dropped_views (view_name, definition, dropped_at, try_again) SELECT ",
      DBI::dbQuoteString(con, name), ", ", DBI::dbQuoteString(con, sql), ", now(), ", try_again,
      if (!if_changing) {
        paste0(" WHERE NOT EXISTS (SELECT FROM billomatics_sync.dropped_views WHERE ",
               kept_definition(con, name, sql), ")")
      }
    )) > 0
  })
  invisible(newly_kept)
}

#' Remove a definition from the kept ones, because its view is back
#'
#' One that another program is changing stays: that program may be deleting it, and it does no harm.
#'
#' @param con Local DBI connection.
#' @param name The view, `"schema.view"`.
#' @param sql The statement that created it.
#' @return `invisible(NULL)`; called for its effect.
#' @noRd
forget_dropped_view <- function(con, name, sql) {
  # ---- start ---- #
  execute_when_free(con, paste0(
    "DELETE FROM billomatics_sync.dropped_views WHERE ", unlocked_definition(con, name, sql)
  ))
  invisible(NULL)
}

#' SQL condition for a kept definition
#'
#' @param con Local DBI connection.
#' @param name The view, `"schema.view"`.
#' @param sql The statement that created it.
#' @return The condition for the rows of `billomatics_sync.dropped_views` with this definition.
#' @noRd
kept_definition <- function(con, name, sql) {
  # ---- start ---- #
  paste0("view_name = ", DBI::dbQuoteString(con, name), " AND definition = ", DBI::dbQuoteString(con, sql))
}

#' SQL condition for a kept definition that no other program is changing
#'
#' @param con,name,sql As for `kept_definition()`.
#' @return The condition; a statement with it does not wait for another program that has locked such a row.
#' @noRd
unlocked_definition <- function(con, name, sql) {
  # ---- start ---- #
  paste0("ctid = ANY (ARRAY(SELECT ctid FROM billomatics_sync.dropped_views WHERE ",
         kept_definition(con, name, sql), " FOR UPDATE SKIP LOCKED))")
}

#' Create the table with the definitions of dropped views
#'
#' @param con Local DBI connection.
#' @return `invisible(NULL)`; called for its effect. Does nothing when the table exists.
#' @noRd
create_dropped_views <- function(con) {
  # ---- start ---- #
  if (has_dropped_views(con)) return(invisible(NULL))
  DBI::dbExecute(con, "CREATE SCHEMA IF NOT EXISTS billomatics_sync")
  DBI::dbExecute(con, paste(
    "CREATE TABLE IF NOT EXISTS billomatics_sync.dropped_views (view_name text NOT NULL,",
    "definition text NOT NULL, dropped_at timestamptz NOT NULL, try_again boolean NOT NULL)"
  ))
  invisible(NULL)
}

#' Whether the local database has the table with the definitions of dropped views
#'
#' @param con Local DBI connection.
#' @return `TRUE` or `FALSE`.
#' @noRd
has_dropped_views <- function(con) {
  # ---- start ---- #
  DBI::dbExistsTable(con, DBI::Id(schema = "billomatics_sync", table = "dropped_views"))
}

#' Create production functions in the local database
#'
#' @param function_string The tibble from `get_all_functions()`.
#' @param con Local DBI connection.
#' @param verbose `TRUE` prints each function that fails and the number loaded.
#' @return `NULL`; a function that fails to load is skipped.
#' @noRd
load_functions_to_new_db <- function(function_string, con, verbose = FALSE) {

  functions_df <- function_string
  loaded_count <- 0
  error_count <- 0

  for (i in seq_len(nrow(functions_df))) {
    # Hole die Funktionsdefinition
    function_name <- trimws(functions_df$function_name[i])

    # Wenn die Funktion nicht leer ist, beginne die Definition
    if (nchar(function_name) > 0) {
      function_code <- functions_df$function_code[i]

      # Konstruiere die vollständige Funktionsdefinition
      while (i < nrow(functions_df) && functions_df$function_name[i + 1] == "") {
        function_code <- paste(function_code, functions_df$function_code[i + 1])
        i <- i + 1
      }

      # The definition comes from COPY ... CSV whole, without psql's "+" continuation marks,
      # so it runs as it is: a "+" in it is part of the code

      # Führe die Funktionsdefinition aus
      loaded <- tryCatch({
        execute_when_free(con, function_code)
        TRUE
      }, error = function(e) {
        if (verbose) {
          cat(sprintf("\u26a0\ufe0f Error loading function %s: %s\n", function_name, e$message))
        }
        FALSE
      })
      if (loaded) loaded_count <- loaded_count + 1 else error_count <- error_count + 1
    }
  }

  # Zusammenfassung statt einzelne Messages
  if (verbose) {
    if (loaded_count > 0) {
      message(sprintf("\u2705 %d PostgreSQL functions loaded", loaded_count))
    }
    if (error_count > 0) {
      message(sprintf("\u26a0\ufe0f %d functions failed to load", error_count))
    }
  }
}

#' Alle Schemas der Produktion lokal sicherstellen
#'
#' Fragt die auf der Produktions-DB vorhandenen (Nicht-System-)Schemas ab und legt
#' sie lokal per \code{CREATE SCHEMA IF NOT EXISTS} an. Idempotent. Wird vor dem Laden
#' der Funktionen aufgerufen, damit schema-qualifizierte Funktionsdefinitionen
#' (z. B. \code{config.xxx}) nicht an einem lokal noch fehlenden Schema scheitern.
#'
#' @param con Lokale DBI-Verbindung, in der die Schemas angelegt werden.
#' @param ssh_session Aktive SSH-Session (Session-Objekt, nicht die Liste) zur Produktion.
#' @param verbose Logical. Bei \code{TRUE} wird die Anzahl sichergestellter Schemas gemeldet.
#'
#' @return \code{invisible(NULL)}. Aufruf erfolgt wegen des Seiteneffekts (Schema-Erstellung).
#'
#' @keywords internal
sync_schemas_to_local <- function(con, ssh_session, verbose = FALSE) {

  # Alle Nicht-System-Schemas der Produktion abfragen
  # From pg_namespace, not information_schema.schemata: the read-only sync role
  # sees only the schemas it holds USAGE on there, and functions defined in any
  # other schema would then fail to load for want of their schema.
  schema_query <- paste0(
    "SELECT nspname AS schema_name FROM pg_catalog.pg_namespace ",
    "WHERE nspname NOT IN ('pg_catalog', 'information_schema') AND nspname NOT LIKE 'pg_%' ORDER BY nspname;"
  )

  schemas_df <- tryCatch({
    execute_psql_query(schema_query, ssh_session)
  }, error = function(e) {
    if (verbose) message(sprintf("\u26a0\ufe0f Schema-Abgleich fehlgeschlagen: %s", e$message))
    NULL
  })

  if (is.null(schemas_df) || nrow(schemas_df) == 0 || !"schema_name" %in% names(schemas_df)) {
    return(invisible(NULL))
  }

  # NOTICE-Reset über on.exit, damit er auch bei einem Fehler garantiert läuft
  DBI::dbExecute(con, "SET client_min_messages TO WARNING;")
  on.exit(try(DBI::dbExecute(con, "SET client_min_messages TO NOTICE;"), silent = TRUE), add = TRUE)

  # Jedes Schema einzeln absichern: ein fehlschlagendes CREATE darf die übrigen nicht killen
  created <- 0
  for (schema in schemas_df$schema_name) {
    schema <- trimws(schema)
    if (nchar(schema) == 0) next
    tryCatch({
      execute_when_free(con, sprintf('CREATE SCHEMA IF NOT EXISTS "%s";', schema))
      created <- created + 1
    }, error = function(e) {
      if (verbose) message(sprintf("\u26a0\ufe0f Schema '%s' konnte nicht angelegt werden: %s", schema, e$message))
    })
  }

  if (verbose) {
    message(sprintf("\U0001f5c2\ufe0f %d Schema(s) lokal sichergestellt", created))
  }

  invisible(NULL)
}

#' Parse psql's unaligned output into a data frame
#'
#' @param text_output psql output with `|` between fields and the header on the first line.
#' @return A data frame of character columns named after the header. A row with a different
#'   number of fields is dropped; no header gives an empty data frame.
#' @noRd
parse_pg_meta <- function(text_output) {
  lines <- unlist(strsplit(text_output, "\n"))
  lines <- lines[!grepl("^\\(\\d+ rows?\\)", lines)]         # remove row count
  lines <- lines[!grepl("^[-+]+$", lines)]                    # remove divider line (single + multi column)
  lines <- trimws(lines)
  lines <- lines[nzchar(lines)]                              # remove empty lines

  if (length(lines) < 2) return(data.frame())                # no header or data

  header_line <- lines[1]
  data_lines <- lines[-1]

  header <- trimws(unlist(strsplit(header_line, "\\|")))

  if (length(data_lines) == 0) {
    # return empty data.frame with column names
    return(as.data.frame(setNames(replicate(length(header), character(0), simplify = FALSE), header)))
  }

  # Split jede Zeile selbst — Zeilen mit falscher Feldzahl (z.B. durch '|' oder
  # Newlines in Daten) werden uebersprungen statt einen harten Abbruch zu werfen.
  parsed <- strsplit(data_lines, "|", fixed = TRUE)
  valid <- lengths(parsed) == length(header)
  parsed <- parsed[valid]

  if (length(parsed) == 0) {
    return(as.data.frame(setNames(replicate(length(header), character(0), simplify = FALSE), header)))
  }

  df <- as.data.frame(do.call(rbind, parsed), stringsAsFactors = FALSE)
  names(df) <- header
  df[] <- lapply(df, trimws)
  return(df)
}

#' Run a COPY ... TO STDOUT query for functions on the production database
#'
#' @param query The SQL, passed to psql in a here-document.
#' @param ssh_session An open SSH session (the session object, not the list).
#' @return A tibble with schema_name, function_name, return_type, arguments and function_code.
#' @noRd
execute_functions_query <- function(query, ssh_session) {
  # Build the psql command; the connection comes from the pg service
  psql_command <- remote_psql(sprintf("<<'EOF'\n%s\nEOF", query))

  # Execute the query over SSH
  result <- run_remote(ssh_session, psql_command)

  output_text <- rawToChar(result$stdout)

  col_names <- c("schema_name", "function_name", "return_type", "arguments", "function_code")

  df <- readr::read_csv(output_text, col_names = col_names, show_col_types = FALSE)

  return(df)
}


#' Run a query on the production database and parse its result
#'
#' @param query The SQL; it is passed inside `-c "..."`, so it holds no double quote.
#' @param ssh_session An open SSH session (the session object, not the list).
#' @return The data frame from `parse_pg_meta()`.
#' @noRd
execute_psql_query <- function(query, ssh_session) {
  # Build the psql command; the connection comes from the pg service
  psql_command <- remote_psql(sprintf("-A -F '|' -P footer=off -c \"%s\"", query))

  # Execute the query over SSH
  result <- run_remote(ssh_session, psql_command)

  # Return the result as a character string
  data_result <- rawToChar(result$stdout)

  result <- parse_pg_meta(data_result)
  return(result)
}

#' Run a query on the production database and read its result exactly
#'
#' The result comes as CSV, so names and values with `|`, blanks at the ends or line breaks stay as they are.
#'
#' @param query One SELECT, without a semicolon.
#' @param ssh_session An open SSH session (the session object, not the list).
#' @return A data frame of character columns, with NULL as `""`; without rows, its columns are still there.
#' @noRd
query_production <- function(query, ssh_session) {
  # ---- start ---- #
  command <- remote_psql_script(
    paste0("COPY (", query, "\n) TO STDOUT WITH (FORMAT csv, HEADER, FORCE_QUOTE *, ENCODING 'UTF8');")
  )
  result <- run_remote(ssh_session, command)
  as.data.frame(readr::read_csv(result$stdout, col_types = readr::cols(.default = readr::col_character()),
                                na = character(), trim_ws = FALSE, progress = FALSE))
}

#' The metadata of a production table
#'
#' @param table Fully qualified table name, `"schema.table"`.
#' @param ssh_session An open SSH session (the session object, not the list).
#' @return A list of data frames: data_types, primary_keys, identity_keys, foreign_keys,
#'   unique_constraints, not_null_columns, check_constraints, default_values, generated_columns,
#'   indexes, table_comment, triggers and column_comments. `NULL`, with a message, when a query fails.
#' @noRd
get_table_metadata <- function(table, ssh_session) {

  split <- strsplit(table, "\\.")[[1]]
  schema <- split[1]
  table_name <- split[2]

  # Error Handling
  tryCatch({
    # The columns with their exact types, e.g. numeric(12,2) or text[]. From pg_catalog, because
    # information_schema leaves out a type's length and precision and has no materialized views.
    data_type_query <- sprintf("
      SELECT a.attname AS column_name,
             pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type
      FROM pg_catalog.pg_attribute a
      JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
      JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
      WHERE c.relname = '%s'
        AND n.nspname = '%s'
        AND a.attnum > 0
        AND NOT a.attisdropped
      ORDER BY a.attnum", table_name, schema)
    data_types <- query_production(data_type_query, ssh_session)

    # Primary keys, foreign keys and unique constraints come from pg_catalog.
    # information_schema shows them only on tables where the role holds a
    # privilege other than SELECT, so the read-only sync role would get none
    # (checked 21.10.2026: 0 of raw's 126 primary keys).

    # Abfrage nur für Primary Keys (über constraint_type, nicht Namenskonvention)
    pk_query <- sprintf("
      SELECT a.attname AS column_name
      FROM pg_catalog.pg_constraint con
      JOIN pg_catalog.pg_class rel ON rel.oid = con.conrelid
      JOIN pg_catalog.pg_namespace nsp ON nsp.oid = rel.relnamespace
      CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
      JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
      WHERE con.contype = 'p'
        AND rel.relname = '%s'
        AND nsp.nspname = '%s'
      ORDER BY k.ord;", table_name, schema)
    primary_keys <- execute_psql_query(pk_query, ssh_session)

    # Abfrage nur für Identities
    identity_query <- sprintf("
    SELECT
      column_name,
      identity_generation
    FROM information_schema.columns
    WHERE table_schema = '%s'
      AND table_name = '%s'
      AND identity_generation IS NOT NULL;", schema, table_name)
    identity_keys <- execute_psql_query(identity_query, ssh_session)

    # Foreign Keys
    # One row per column pair: unnest(conkey, confkey) pairs each referencing
    # column with its referenced column, in key order.
    fk_query <- sprintf(
      "
SELECT
    con.conname AS constraint_name,
    nsp.nspname AS constraint_schema,
    rel.relname AS constraint_table,
    a.attname AS constraint_column,
    fnsp.nspname AS referenced_schema,
    frel.relname AS referenced_table,
    fa.attname AS referenced_column,
    CASE con.confupdtype WHEN 'a' THEN 'NO ACTION' WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
                         WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT' END AS update_rule,
    CASE con.confdeltype WHEN 'a' THEN 'NO ACTION' WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
                         WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT' END AS delete_rule
FROM
    pg_catalog.pg_constraint con
JOIN pg_catalog.pg_class rel ON rel.oid = con.conrelid
JOIN pg_catalog.pg_namespace nsp ON nsp.oid = rel.relnamespace
JOIN pg_catalog.pg_class frel ON frel.oid = con.confrelid
JOIN pg_catalog.pg_namespace fnsp ON fnsp.oid = frel.relnamespace
CROSS JOIN LATERAL unnest(con.conkey, con.confkey) WITH ORDINALITY AS k(attnum, fattnum, ord)
JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
JOIN pg_catalog.pg_attribute fa ON fa.attrelid = con.confrelid AND fa.attnum = k.fattnum
WHERE
    con.contype = 'f'
    AND rel.relname = '%s'
    AND nsp.nspname = '%s'
ORDER BY con.conname, k.ord;
      ",
      table_name,
      schema
    )
    foreign_keys <- execute_psql_query(fk_query, ssh_session)


    # Unique Constraints
    unique_query <- sprintf("
  SELECT
    con.conname AS constraint_name,
    a.attname AS column_name
  FROM
    pg_catalog.pg_constraint con
  JOIN pg_catalog.pg_class rel ON rel.oid = con.conrelid
  JOIN pg_catalog.pg_namespace nsp ON nsp.oid = rel.relnamespace
  CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
  JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
  WHERE
    nsp.nspname = '%s' AND
    rel.relname = '%s' AND
    con.contype = 'u'
  ORDER BY
    con.conname, k.ord;
", schema, table_name)
    unique_constraints <- execute_psql_query(unique_query, ssh_session)

    # Not Null Constraints
    not_null_query <- sprintf("
      SELECT column_name
      FROM information_schema.columns
      WHERE table_name = '%s' AND table_schema = '%s' AND is_nullable = 'NO';", table_name, schema)
    not_null_columns <- execute_psql_query(not_null_query, ssh_session)

    # Check Constraints
    check_query <- sprintf("
      SELECT
        con.conname AS constraint_name,
        pg_get_expr(con.conbin, con.conrelid) AS check_condition
      FROM
        pg_constraint con
        JOIN pg_class rel ON rel.oid = con.conrelid
        JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
      WHERE
        con.contype = 'c'
        AND rel.relname = '%s'
        AND nsp.nspname = '%s';
    ", table_name, schema)
    check_constraints <- execute_psql_query(check_query, ssh_session)

    # Default Values (normale defaults, OHNE GENERATED COLUMNS)
    # GENERATED COLUMNS werden separat behandelt weil generation_expression mehrzeilig ist
    default_query <- sprintf("
      SELECT column_name, column_default
      FROM information_schema.columns
      WHERE table_name = '%s' AND table_schema = '%s'
        AND column_default IS NOT NULL
        AND (is_generated IS NULL OR is_generated = 'NEVER');", table_name, schema)
    default_values <- execute_psql_query(default_query, ssh_session)

    # Generated Columns separat holen (mit CSV wegen mehrzeiligen Expressions)
    gen_col_cmd <- remote_psql(sprintf(
      paste0(
        '-c \"\\\\copy (SELECT column_name, generation_expression FROM information_schema.columns ',
        "WHERE table_name = '%s' AND table_schema = '%s' AND is_generated = 'ALWAYS') ",
        'TO STDOUT WITH CSV HEADER\"'
      ),
      table_name, schema
    ))
    result <- run_remote(ssh_session, gen_col_cmd)
    gen_csv <- rawToChar(result$stdout)
    generated_columns <- if (nchar(trimws(gen_csv)) > 0 && grepl("column_name", gen_csv)) {
      read.csv(text = gen_csv, stringsAsFactors = FALSE)
    } else {
      data.frame(column_name = character(), generation_expression = character(), stringsAsFactors = FALSE)
    }

    # Indexes
    index_query <- sprintf("
      SELECT indexname, indexdef
      FROM pg_indexes
      WHERE tablename = '%s' AND schemaname = '%s';", table_name, schema)
    indexes <- execute_psql_query(index_query, ssh_session)

    # Table Comments
    table_comment_query <- sprintf("
      SELECT obj_description(oid)
      FROM pg_class
      WHERE relname = '%s';", table_name)
    table_comment <- execute_psql_query(table_comment_query, ssh_session)

    # Get all triggers for a given table
    trigger_query <- sprintf("
      SELECT
        tg.tgname AS trigger_name,
        pg_get_triggerdef(tg.oid, true) AS trigger_definition,
        c.relname AS table_name,
        s.nspname AS schema_name
      FROM pg_trigger tg
      JOIN pg_class c ON tg.tgrelid = c.oid
      JOIN pg_namespace s ON c.relnamespace = s.oid
      WHERE s.nspname = '%s'
        AND c.relname = '%s'
        AND NOT tg.tgisinternal;", schema, table_name)

    trigger_info <- execute_psql_query(trigger_query, ssh_session)

    # Column Comments
    column_comment_query <- sprintf("
      SELECT
      a.attname AS column_name,
      d.description AS column_comment
      FROM
      pg_catalog.pg_attribute a
      JOIN
      pg_catalog.pg_class c ON a.attrelid = c.oid
      JOIN
      pg_catalog.pg_namespace n ON c.relnamespace = n.oid
      LEFT JOIN
      pg_catalog.pg_description d ON d.objoid = a.attrelid AND d.objsubid = a.attnum
      WHERE
      c.relname = '%s'
      AND n.nspname = '%s'
      AND a.attnum > 0
      AND NOT a.attisdropped;", table_name, schema)
    column_comments <- execute_psql_query(column_comment_query, ssh_session)

    # Combine all information into a list for easy access
    return(list(
      data_types = data_types,
      primary_keys = primary_keys,
      identity_keys = identity_keys,
      foreign_keys = foreign_keys,
      unique_constraints = unique_constraints,
      not_null_columns = not_null_columns,
      check_constraints = check_constraints,
      default_values = default_values,
      generated_columns = generated_columns,
      indexes = indexes,
      table_comment = table_comment,
      triggers = trigger_info,
      column_comments = column_comments
    ))

  }, error = function(e) {
    message("Fehler bei der Abfrage: ", e$message)
    return(NULL)
  })
}

#' Parse column names and types from psql's aligned output
#'
#' @param raw_output_string psql output of a query for column name and data type.
#' @return A data frame with column_name and data_type.
#' @noRd
parse_column_data_types <- function(raw_output_string) {
  # Split the string into lines
  lines <- unlist(strsplit(raw_output_string, "\n"))

  # Find lines that look like column definitions (contain a "|")
  data_lines <- grep("\\|", lines, value = TRUE)

  # Remove the header and separator
  data_lines <- data_lines[-c(1)]

  # Remove footer lines like "(7 rows)"
  data_lines <- data_lines[!grepl("^\\(", data_lines)]

  # Split and trim
  parsed <- do.call(rbind, lapply(data_lines, function(line) {
    parts <- strsplit(line, "\\|")[[1]]
    data.frame(
      column_name = trimws(parts[1]),
      data_type = trimws(parts[2]),
      stringsAsFactors = FALSE
    )
  }))

  return(parsed)
}

# The PostgreSQL advisory lock of the sync: a number that nothing else uses in the local database
local_sync_lock <- 909209L
# SQL condition for its row in pg_locks when the asking connection has it
own_sync_lock <- sprintf(
  "locktype = 'advisory' AND classid = 0 AND objid = %d AND objsubid = 1 AND pid = pg_backend_pid()", local_sync_lock
)

#' Take the lock of the sync if no other R session has it
#'
#' @param con Local DBI connection, not a pool: the lock belongs to the connection.
#' @return `TRUE` when the connection has the lock now, otherwise `FALSE`.
#' @noRd
try_sync_lock <- function(con) {
  # ---- start ---- #
  DBI::dbGetQuery(con, sprintf("SELECT pg_try_advisory_lock(%d) AS locked", local_sync_lock))$locked
}

#' Wait until the sync of another R session has ended, and take its lock
#'
#' @param con Local DBI connection, not a pool.
#' @return `invisible(NULL)`; called for its effect.
#' @noRd
wait_for_sync_lock <- function(con) {
  # ---- start ---- #
  message("\u23f3 Another R session is syncing tables into the local database. ",
          "This call goes on when that one is done; Esc stops the wait.")
  # Not pg_advisory_lock(), which Esc cannot stop
  while (!try_sync_lock(con)) pause_for_sync()
  invisible(NULL)
}

#' Run statements, and wait with a message as long as another program holds them up
#'
#' A statement fails after the `lock_timeout` that `postgres_connect()` sets, when another program has a
#' transaction open that uses the same table, view or row. It is then tried again until it goes through. Esc
#' works in the pauses, also inside of `suspendInterrupts()`.
#'
#' @param con Local DBI connection.
#' @param run A function without arguments that runs the statements. It is called again after a statement that
#'   had to wait too long, so those before it must be fit to run twice.
#' @param reason The message to the user, shown once; by default, it names what the other programs use.
#' @return The value of `run()`. Any other error goes on to the caller.
#' @noRd
when_free <- function(con, run, reason = used_by_others(con)) {
  # ---- start ---- #
  # The error has ended an open transaction, so only the code that has begun it can try again
  if (inherits(con, "PqConnection") && RPostgres::postgresIsTransacting(con)) return(invisible(run()))
  told <- FALSE
  repeat {
    result <- tryCatch(list(run()), error = function(e) {
      if (!is_lock_timeout(conditionMessage(e))) stop(e)
      NULL
    })
    if (!is.null(result)) return(invisible(result[[1]]))
    told <- wait_for_others(con, told, reason)
  }
}

#' Tell the user once that another program holds up the sync, and pause
#'
#' Esc works in the pause, also inside of `suspendInterrupts()`.
#'
#' @param con Local DBI connection.
#' @param told `TRUE` when the user has seen the message.
#' @param reason The message; by default, it names what the other programs use.
#' @return `TRUE`, the value of `told` for the next pause.
#' @noRd
wait_for_others <- function(con, told, reason = used_by_others(con)) {
  # ---- start ---- #
  if (!told) rlang::inform(paste("\u23f3", reason), class = "billomatics_waiting")
  allowInterrupts(pause_for_sync())
  TRUE
}

#' Run one statement with `when_free()`
#'
#' @param con Local DBI connection.
#' @param sql The statement.
#' @return The number of changed rows, invisibly.
#' @noRd
execute_when_free <- function(con, sql) {
  # ---- start ---- #
  when_free(con, function() DBI::dbExecute(con, sql))
}

#' Run one query with `when_free()`
#'
#' @param con Local DBI connection.
#' @param sql The query.
#' @return Its result, a data frame, invisibly.
#' @noRd
query_when_free <- function(con, sql) {
  # ---- start ---- #
  when_free(con, function() DBI::dbGetQuery(con, sql))
}

#' Whether a statement failed because another program had something locked
#'
#' RPostgres passes on only the text of an error, and that is in the language of the server.
#'
#' @param text The error message, in English or German. In another language, the sync stops with the error.
#' @return `TRUE` or `FALSE`.
#' @noRd
is_lock_timeout <- function(text) {
  # ---- start ---- #
  grepl(paste(c(table_in_use, "canceling statement due to lock timeout", "storniere Anfrage wegen .* einer Sperre",
                "ERROR: +deadlock detected", "FEHLER: +Verklemmung \\(Deadlock\\) entdeckt"), collapse = "|"), text)
}

#' The message for a statement that another program holds up
#'
#' @param con Local DBI connection.
#' @return The message. It names the tables and views that other connections have changed in an open
#'   transaction, at most five of them, or else those that they have read.
#' @noRd
used_by_others <- function(con) {
  # ---- start ---- #
  used <- DBI::dbGetQuery(con, "
    SELECT n.nspname || '.' || c.relname AS name,
      bool_or(l.mode NOT IN ('AccessShareLock', 'RowShareLock', 'ShareUpdateExclusiveLock')) AS is_changed
    FROM pg_catalog.pg_locks l
    JOIN pg_catalog.pg_class c ON c.oid = l.relation
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE l.granted AND l.pid <> pg_backend_pid() AND c.relkind IN ('r', 'p', 'v', 'm')
      AND l.database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
      AND n.nspname NOT IN ('information_schema', 'pg_catalog', 'pg_toast')
    GROUP BY 1
    ORDER BY 1
  ")
  if (any(used$is_changed)) used <- used[used$is_changed, ]
  sprintf(
    paste("Another program is using %s in a transaction that is still open, for example in DBeaver.",
          "This call goes on when that one has ended; Esc stops it."),
    if (nrow(used) > 0) paste(utils::head(used$name, 5), collapse = ", ") else "something in the local database"
  )
}

#' The pause between two tries to go on with the sync
#'
#' @return `NULL`, invisibly.
#' @noRd
pause_for_sync <- function() {
  # ---- start ---- #
  Sys.sleep(1)
}

#' Whether a connection has the lock of the sync
#'
#' @param con Local DBI connection, not a pool.
#' @return `TRUE` or `FALSE`. Stops when the database gives no answer.
#' @noRd
has_sync_lock <- function(con) {
  # ---- start ---- #
  nrow(DBI::dbGetQuery(con, paste("SELECT 1 FROM pg_catalog.pg_locks WHERE", own_sync_lock))) > 0
}

#' Free the lock of the sync
#'
#' @param con Local DBI connection, not a pool.
#' @return `invisible(NULL)`; called for its effect. Does nothing when the connection does not have the lock.
#' @noRd
free_sync_lock <- function(con) {
  # ---- start ---- #
  DBI::dbGetQuery(con, sprintf("SELECT pg_advisory_unlock(%d) FROM pg_catalog.pg_locks WHERE %s", local_sync_lock,
                               own_sync_lock))
  invisible(NULL)
}

#' End a sync: free its lock and give its connection back to the pool
#'
#' @param con The connection that ran the sync.
#' @param con_to_return The pool that it comes from; the connection itself when `postgres_connect()` got no pool.
#' @param timeout_before The `lock_timeout` that the connection had before; `NULL` when the sync has not set it.
#' @return `invisible(NULL)`; called for its effect. A second call for the same sync does nothing.
#' @noRd
end_local_sync <- function(con, con_to_return, timeout_before) {
  # ---- start ---- #
  # try(): a broken connection has no lock any more, and the user has to see the first error, not this one
  try(free_sync_lock(con), silent = TRUE)
  if (!is.null(timeout_before)) try(set_lock_timeout(con, timeout_before), silent = TRUE)
  if (inherits(con_to_return, "Pool")) try(pool::poolReturn(con), silent = TRUE)
  invisible(NULL)
}

# The version of the way the sync copies a table. Raise it when a change makes the copies that already
# exist locally wrong: each of them is then downloaded once more. 0 stands for the copies made before
# 0.0.0.9209, which can miss rows and have other column types than production.
local_copy_version <- 1L

#' Create the records of the copies, with every table that is there as an older copy
#'
#' The records are in the local database, in `billomatics_sync.table_copies`. Versions before 0.0.0.9209 kept
#' none, so the tables they copied are known only by being there at the first sync of a newer version. A
#' table that comes later without a record was built by something else.
#'
#' @param con Local DBI connection.
#' @return `invisible(NULL)`; called for its effect. Does nothing when the records exist.
#' @noRd
create_local_copy_records <- function(con) {
  # ---- start ---- #
  if (has_local_copy_records(con)) return(invisible(NULL))
  execute_when_free(con, "CREATE SCHEMA IF NOT EXISTS billomatics_sync")
  # A DO block is one statement: the records never exist without the older copies
  execute_when_free(con, "DO $billomatics$ BEGIN
    CREATE TABLE billomatics_sync.table_copies (table_name text PRIMARY KEY, table_id oid NOT NULL,
      copy_version integer NOT NULL, copied_at timestamptz NOT NULL);
    INSERT INTO billomatics_sync.table_copies (table_name, table_id, copy_version, copied_at)
    SELECT n.nspname || '.' || c.relname, c.oid, 0, now()
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('information_schema', 'pg_catalog', 'billomatics_sync');
  END $billomatics$")
  invisible(NULL)
}

#' Record that a local table was copied by this version of the sync
#'
#' PostgreSQL's id of the table tells a copy from a table that something else has created under the same name
#' since.
#'
#' @param con Local DBI connection.
#' @param table Fully qualified table name, `"schema.table"`; it exists.
#' @return `invisible(NULL)`; called for its effect.
#' @noRd
record_local_copy <- function(con, table) {
  # ---- start ---- #
  when_free(con, function() {
    create_local_copy_records(con)
    DBI::dbExecute(con, sprintf(
      paste(
        "INSERT INTO billomatics_sync.table_copies (table_name, table_id, copy_version, copied_at)",
        "VALUES (%s, to_regclass(%s)::oid, %d, now()) ON CONFLICT (table_name) DO UPDATE",
        "SET table_id = EXCLUDED.table_id, copy_version = EXCLUDED.copy_version, copied_at = EXCLUDED.copied_at"
      ),
      DBI::dbQuoteString(con, table), DBI::dbQuoteString(con, quote_pg_table(table)), local_copy_version
    ))
  })
  invisible(NULL)
}

#' Whether the local database has the table with the records of the copies
#'
#' @param con Local DBI connection.
#' @return `TRUE` or `FALSE`.
#' @noRd
has_local_copy_records <- function(con) {
  # ---- start ---- #
  DBI::dbExistsTable(con, DBI::Id(schema = "billomatics_sync", table = "table_copies"))
}

#' How the local tables came about
#'
#' @param con Local DBI connection.
#' @param tables Fully qualified table names, `"schema.table"`.
#' @return A named character vector with those of `tables` that exist locally as a table, not as a view:
#'   `"copied"` by the current `local_copy_version`; `"old"` when an older version copied it; `"other"` when
#'   something else created it, such as a script or an older version of the sync that runs beside this one.
#' @noRd
local_copy_states <- function(con, tables) {
  # ---- start ---- #
  existing <- DBI::dbGetQuery(con, "
    SELECT n.nspname || '.' || c.relname AS name, c.oid::text AS id
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('information_schema', 'pg_catalog')
  ")
  tables <- intersect(tables, existing$name)
  recorded <- when_free(con, function() {
    if (has_local_copy_records(con)) DBI::dbGetQuery(con, sprintf(paste(
      "SELECT table_name AS name, table_id::text AS id, copy_version >= %d AS current",
      "FROM billomatics_sync.table_copies"
    ), local_copy_version))
  })
  # Before the first sync, every table is an older copy
  if (is.null(recorded)) return(stats::setNames(rep("old", length(tables)), tables))
  record <- recorded[match(tables, recorded$name), ]
  same_table <- record$id == existing$id[match(tables, existing$name)]
  states <- rep("other", length(tables))
  states[which(!record$current & same_table)] <- "old"
  states[which(record$current & same_table)] <- "copied"
  stats::setNames(states, tables)
}

#' The local tables that an older version of the sync copied
#'
#' @param con Local DBI connection.
#' @param tables Fully qualified table names, `"schema.table"`.
#' @return Those of `tables` whose state in `local_copy_states()` is `"old"`.
#' @noRd
local_copies_to_renew <- function(con, tables) {
  # ---- start ---- #
  states <- local_copy_states(con, tables)
  names(states)[states == "old"]
}

#' Name the kept tables that something else than the sync created
#'
#' @param tables Those with the state `"other"` in `local_copy_states()` that are kept; can be empty.
#' @return `invisible(NULL)`; called for its message.
#' @noRd
report_other_tables <- function(tables) {
  # ---- start ---- #
  if (length(tables) > 0) {
    message(sprintf(paste(
      "\u2139\ufe0f A script or an older version of Billomatics has created these local tables; they are kept: %s.",
      "To replace them with production's, list them in needed_tables with update_local_tables = TRUE."
    ), paste(tables, collapse = ", ")))
  }
  invisible(NULL)
}

#' Ermittelt Tabellen, die aus der Produktion gezogen werden müssen
#'
#' Diese Hilfsfunktion prüft basierend auf dem Parameter `update_local_tables`,
#' ob alle oder nur fehlende Tabellen aus der Produktionsdatenbank geholt werden sollen.
#' Bei `update_local_tables = TRUE` werden intelligente Prüfungen durchgeführt (falls SSH-Verbindung verfügbar):
#' - Tabellen ohne `updated_at` Spalte werden übersprungen
#' - Tabellen werden nur aktualisiert wenn max(updated_at) oder Zeilenanzahl unterschiedlich
#'
#' In both modes, a local table that an older version of the sync copied is pulled once more, also when only a
#' view in `tables` reads it. One that something else has created, such as a script, is pulled with
#' `update_local_tables = TRUE`, and otherwise named in a message (`local_copy_states()`).
#'
#' @param tables Ein Character-Vektor mit vollqualifizierten Tabellennamen im Format `"schema.tabelle"`.
#' @param con Ein PostgreSQL-Verbindungsobjekt zur lokalen Datenbank.
#' @param update_local_tables Logisch. Wenn `TRUE`, werden Tabellen intelligent geprüft (erfordert ssh_session).
#' @param ssh_session Optional. SSH-Session zur Produktionsdatenbank für intelligente Update-Prüfung.
#' @param verbose Logisch. Wenn `TRUE`, werden Statusmeldungen ausgegeben.
#'
#' @return Character-Vektor mit den Tabellennamen, die noch aus der Produktion gezogen werden müssen.
#'
#' @keywords internal
postgres_get_tables_to_pull <- function(tables, con, update_local_tables,
                                        ssh_session = NULL,
                                        verbose = FALSE) {

  # A view fails when some of the tables it reads have production's column types and others still the old ones
  under_views <- if (length(tables) > 0) DBI::dbGetQuery(con, tables_under_query(tables))$table_name
  states <- local_copy_states(con, union(tables, under_views))
  copies_to_renew <- names(states)[states == "old"]
  if (length(copies_to_renew) > 0) {
    message(sprintf(paste(
      "\U0001f504 %d local table(s) were copied by an older version of Billomatics,",
      "and are downloaded once more: %s"
    ), length(copies_to_renew), paste(copies_to_renew, collapse = ", ")))
  }
  # A script can have built the table on purpose, so only the update mode replaces it
  other <- names(states)[states == "other"]
  if (update_local_tables) copies_to_renew <- c(copies_to_renew, intersect(other, tables))
  report_other_tables(setdiff(other, copies_to_renew))

  # Bei update_local_tables = FALSE: Nur fehlende Tabellen laden
  if (!update_local_tables) {
    # Tabellen in der lokalen DB abfragen
    existing_tables <- DBI::dbGetQuery(
      con,
      "
      SELECT table_schema || '.' || table_name AS full_table_name
      FROM information_schema.tables
      WHERE table_schema NOT IN ('information_schema', 'pg_catalog');
      "
    )$full_table_name

    return(union(tables[!tables %in% existing_tables | tables %in% copies_to_renew], copies_to_renew))
  }

  # Bei update_local_tables = TRUE mit SSH-Verbindung: Intelligente Prüfung
  if (!is.null(ssh_session)) {
    tables_to_update <- c()

    # Batched check für alle Tabellen (5*N SSH-Queries → 2-3 SSH-Queries)
    needs_update_list <- check_tables_needs_update_batched(
      tables = setdiff(tables, copies_to_renew),
      local_con = con,
      ssh_session = ssh_session,
      verbose = FALSE
    )

    # Ausgabe und Filterung
    for (table in union(tables, copies_to_renew)) {
      if (table %in% copies_to_renew) {
        tables_to_update <- c(tables_to_update, table)
      } else if (needs_update_list[[table]]) {
        tables_to_update <- c(tables_to_update, table)
        message("\u2713 ", table, " wird aktualisiert (\u00c4nderungen erkannt)")
      } else {
        message("\u2298 ", table, " \u00fcbersprungen (keine \u00c4nderungen)")
      }
    }

    return(tables_to_update)
  }

  # Fallback: Wenn keine SSH-Verbindung verfügbar, alle Tabellen zurückgeben
  if (verbose) {
    message("\u26a0 Keine SSH-Verbindung f\u00fcr intelligente Update-Pr\u00fcfung verf\u00fcgbar, ",
            "alle Tabellen werden aktualisiert")
  }
  return(union(tables, copies_to_renew))
}

#' postgres_connect_intern_function
#'
#' Stellt eine Verbindung zu einer PostgreSQL-Datenbank her – lokal oder produktiv –, abhängig von der Umgebung
#' (interaktiv oder nicht).
#'
#' @param local_host Hostname der lokalen Datenbank. Standard ist `"localhost"`.
#' @param local_port Port der lokalen Datenbank. Standard ist `5432`.
#' @param local_user Benutzername für die lokale Datenbank. Standard ist `"postgres"`.
#' @param local_dbname Name der lokalen Datenbank. Standard ist `"studyflix_local"`.
#' @param postgres_keys Ein benannter Vektor oder eine Liste mit Produktions-Zugangsdaten in folgender Reihenfolge:
#'   - `postgres_keys[[1]]`: Passwort
#'   - `postgres_keys[[2]]`: Benutzername
#'   - `postgres_keys[[3]]`: Name der Datenbank
#'   - `postgres_keys[[4]]`: Hostname
#'   - `postgres_keys[[5]]`: Port (als Zahl)
#' @param local_pw Optionales Passwort für die lokale Datenbankverbindung. Wird in interaktiver Umgebung abgefragt,
#'   falls nicht angegeben.
#' @param ssl_cert_path Pfad zur SSL-Zertifikatsdatei für die Verbindung zur Produktionsdatenbank. Standard ist
#'   `"../../metabase-data/postgres/eu-central-1-bundle.pem"`.
#'
#' @return Ein `pool::dbPool`-Objekt, falls die Verbindung erfolgreich war. Andernfalls wird ein Fehler ausgelöst.
#'
#' @details
#' - In interaktiven Sessions (`interactive() == TRUE`) wird eine Verbindung zur lokalen PostgreSQL-Datenbank aufgebaut.
#'   - Existiert die angegebene lokale Datenbank nicht, wird sie automatisch erstellt.
#'   - Falls `local_pw` nicht angegeben ist, wird das Passwort via `getPass::getPass()` sicher abgefragt.
#' - In nicht-interaktiven Sessions (z. B. auf Servern) wird die Verbindung zur Produktionsdatenbank aufgebaut – mit
#'   SSL-Verschlüsselung und übergebener Zertifikatsdatei.
#' - Verbindungsfehler lösen einen spezifischen Fehler mit erklärender Meldung aus.
#'
#' @examples
#' \dontrun{
#' # Interaktive Verbindung zur lokalen Datenbank
#' con_local <- postgres_connect_intern_function(local_pw = "dein_passwort")
#'
#' # Verbindung zur Produktionsdatenbank (nicht interaktiv)
#' keys <- list(
#'   "prod_pw",
#'   "prod_user",
#'   "prod_db",
#'   "prod_host",
#'   5432
#' )
#' con_prod <- postgres_connect_intern_function(postgres_keys = keys)
#' }
#'
#' @keywords internal
postgres_connect_intern_function <- function(local_host = "localhost",
                                             local_port = 5432,
                                             local_user = "postgres",
                                             local_dbname = "studyflix_local",
                                             postgres_keys = NULL,
                                             local_pw = NULL,
                                             ssl_cert_path = "../../metabase-data/postgres/eu-central-1-bundle.pem",
                                             force_interactive = NULL) {

  # Determine if we're in interactive mode
  is_interactive <- if (!is.null(force_interactive)) {
    force_interactive
  } else {
    interactive()
  }

  tryCatch({
    if (is_interactive) {

      if (is.null(local_pw)) {
        message("\u2139\ufe0f Interaktiver Modus erkannt \u2013 verbinde mit lokaler PostgreSQL-Datenbank")
        local_pw <- getPass::getPass("Gib das Passwort f\u00fcr die lokale Datenbank (Standard: Produktnutzer) ein:")
      }

      # Step 1: Connect to the default 'postgres' database
      admin_con <- tryCatch({
        DBI::dbConnect(
          RPostgres::Postgres(),
          dbname = "postgres",  # default maintenance db
          host = local_host,
          port = local_port,
          user = local_user,
          password = local_pw
        )
      }, error = function(e) {
        message("\u274c Verbindung zum lokalen PostgreSQL-Server fehlgeschlagen.")
        return(NULL)
      })
      on.exit(if (!is.null(admin_con)) DBI::dbDisconnect(admin_con), add = TRUE)

      # Step 2: Check if local_dbname exists
      db_exists <- DBI::dbGetQuery(admin_con, sprintf(
        "SELECT 1 FROM pg_database WHERE datname = '%s';", local_dbname
      ))

      # Step 3: Create the database if it doesn't exist
      if (nrow(db_exists) == 0) {
        message(sprintf("\U0001f4e6 Lokale Datenbank '%s' existiert noch nicht. Wird erstellt...", local_dbname))
        DBI::dbExecute(admin_con, sprintf("CREATE DATABASE \"%s\";", local_dbname))
      }

      local_con <- pool::dbPool(
        drv = RPostgres::Postgres(),
        dbname = local_dbname,
        host = local_host,
        port = local_port,
        user = local_user,
        password = local_pw
      )

      rm(local_pw)

      message("\u2705 Erfolgreich mit der lokalen Datenbank verbunden (studyflix_local)")
      return(local_con)
    } else {
      # 🌐 Produktionsverbindung außerhalb von interactive()
      con <- pool::dbPool(
        drv = RPostgres::Postgres(),
        password = postgres_keys[[1]],
        user = postgres_keys[[2]],
        dbname = postgres_keys[[3]],
        host = postgres_keys[[4]],
        port = as.integer(postgres_keys[[5]]),
        sslmode = "verify-full",
        sslrootcert = ssl_cert_path
      )
      message(sprintf("\u2705 Erfolgreich verbunden mit PostgreSQL-DB '%s' auf Host '%s'",
                      postgres_keys[[3]], postgres_keys[[4]]))
      return(con)
    }
  }, error = function(e) {
    stop(sprintf("\u274c Verbindung zur PostgreSQL-Datenbank fehlgeschlagen: %s", e$message))
  })
}

#' @title Batch-Update-Check für mehrere Tabellen (Optimiert)
#'
#' @description
#' Prüft für mehrere Tabellen gleichzeitig, ob sie aktualisiert werden müssen.
#' Diese Funktion reduziert die Anzahl der SSH-Queries drastisch, indem sie
#' alle Prüfungen in 2-3 kombinierten Queries durchführt statt 5*N einzelne Queries.
#'
#' @details
#' Die Funktion führt folgende Optimierungen durch:
#' - Batch-Check: Alle Tabellen werden in einem einzigen SSH-Query geprüft
#' - Reduziert 5*N SSH-Queries auf 2-3 Queries total (N = Anzahl Tabellen)
#' - Verwendet UNION ALL für effizienten Batch-Query
#'
#' Logik für Update-Entscheidung (identisch zur Einzelprüfung):
#' 1. Tabelle existiert nicht lokal → TRUE (muss geladen werden)
#' 2. Keine updated_at Spalte lokal oder auf Server → FALSE (nicht aktualisieren)
#' 3. Server MAX(updated_at) > lokales MAX(updated_at) → TRUE
#' 4. Server row count ≠ lokaler row count → TRUE
#' 5. Sonst → FALSE
#'
#' @param tables Character vector mit Tabellennamen im Format "schema.table"
#' @param local_con DBI connection zur lokalen Datenbank
#' @param ssh_session SSH session object (aus ssh::ssh_connect)
#' @param verbose Logical, ob detaillierte Fortschrittsmeldungen ausgegeben werden
#'
#' @return Named list mit Tabellennamen als Namen und TRUE/FALSE als Werte
#'
#' @examples
#' \dontrun{
#' ssh_session <- ssh::ssh_connect("user@server")
#' local_con <- DBI::dbConnect(RSQLite::SQLite(), "local.db")
#'
#' # Prüfe mehrere Tabellen auf einmal
#' results <- check_tables_needs_update_batched(
#'   tables = c("public.users", "public.orders", "public.products"),
#'   local_con = local_con,
#'   ssh_session = ssh_session,
#'   verbose = TRUE
#' )
#' # results: list(public.users = TRUE, public.orders = FALSE, public.products = TRUE)
#' }
#'
#' @keywords internal
check_tables_needs_update_batched <- function(tables, local_con, ssh_session, verbose = FALSE) {

  tables <- unique(tables)

  if (length(tables) == 0) {
    return(list())
  }

  if (verbose) {
    message(sprintf("\U0001f50d Pr\u00fcfe Update-Status f\u00fcr %d Tabellen (batched)...", length(tables)))
  }

  # Helper: Führt SQL-Queries in Batches über SSH aus (max 10 pro Batch)
  # Bei Fehler in einem Batch wird dieser übersprungen und eine Warnung ausgegeben
  execute_batched_ssh_queries <- function(queries, ssh_session, batch_size = 10) {
    all_output_lines <- character(0)
    batches <- split(queries, ceiling(seq_along(queries) / batch_size))

    for (batch in batches) {
      combined_query <- remote_psql(sprintf(
        '-t -A -c "%s"',
        paste(batch, collapse = " UNION ALL ")
      ))

      # A failed batch gives its error, which the branches below act on
      result <- tryCatch({
        run_remote(ssh_session, combined_query)
      }, error = function(e) e)

      if (!inherits(result, "error")) {
        output <- rawToChar(result$stdout)
        lines <- strsplit(trimws(output), "\n")[[1]]
        lines <- lines[nchar(lines) > 0]
        all_output_lines <- c(all_output_lines, lines)
      } else if (length(batch) > 1) {
        # Batch fehlgeschlagen: Einzeln nochmal versuchen um nur die problematische Tabelle zu verlieren
        for (single_query in batch) {
          single_cmd <- remote_psql(sprintf(
            '-t -A -c "%s"',
            single_query
          ))
          single_result <- tryCatch({
            run_remote(ssh_session, single_cmd)
          }, error = function(e) {
            # Tabelle aus Query extrahieren für bessere Warnung
            tbl_match <- regmatches(single_query, regexpr("FROM [^ ]+", single_query))
            warning(sprintf("SSH-Query fehlgeschlagen (%s): %s", tbl_match, e$message))
            NULL
          })
          if (!is.null(single_result)) {
            output <- rawToChar(single_result$stdout)
            lines <- strsplit(trimws(output), "\n")[[1]]
            lines <- lines[nchar(lines) > 0]
            all_output_lines <- c(all_output_lines, lines)
          }
        }
      } else {
        # Einzelne Query fehlgeschlagen
        tbl_match <- regmatches(batch, regexpr("FROM [^ ]+", batch))
        warning(sprintf("SSH-Query fehlgeschlagen (%s): %s", tbl_match, conditionMessage(result)))
      }
    }

    return(all_output_lines)
  }

  # Result list initialisieren
  needs_update <- setNames(vector("list", length(tables)), tables)

  # Step 0: Views identifizieren (werden immer aktualisiert)
  # Batched Query um table_type für alle Objekte zu holen
  view_checks <- sapply(tables, function(table) {
    split <- strsplit(table, "\\.")[[1]]
    schema <- split[1]
    table_name <- split[2]
    sprintf(
      paste0(
        "SELECT '%s' as full_table, table_type FROM information_schema.tables ",
        "WHERE table_schema = '%s' AND table_name = '%s'"
      ),
      table, schema, table_name
    )
  })

  view_lines <- execute_batched_ssh_queries(view_checks, ssh_session)

  # Parse welche Objekte Views sind
  views_on_server <- character(0)
  tables_found_in_info_schema <- character(0)
  for (line in view_lines) {
    parts <- strsplit(line, "\\|")[[1]]
    if (length(parts) >= 2) {
      tables_found_in_info_schema <- c(tables_found_in_info_schema, parts[1])
      if (tolower(parts[2]) == "view") {
        views_on_server <- c(views_on_server, parts[1])
      }
    }
  }

  # Materialized Views erkennen (nicht in information_schema.tables enthalten)
  tables_not_in_info_schema <- setdiff(tables, tables_found_in_info_schema)

  if (length(tables_not_in_info_schema) > 0) {
    mv_checks <- sapply(tables_not_in_info_schema, function(table) {
      split <- strsplit(table, "\\.")[[1]]
      sprintf(
        paste0(
          "SELECT '%s' as full_table, c.relkind FROM pg_catalog.pg_class c ",
          "JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid WHERE c.relname = '%s' AND n.nspname = '%s'"
        ),
        table, split[2], split[1]
      )
    })

    mv_lines <- execute_batched_ssh_queries(mv_checks, ssh_session)

    for (line in mv_lines) {
      parts <- strsplit(line, "\\|")[[1]]
      if (length(parts) >= 2 && parts[2] == "m") {
        views_on_server <- c(views_on_server, parts[1])
      }
    }
  }

  # Views und Materialized Views immer als "needs update" markieren
  for (table in tables) {
    if (table %in% views_on_server) {
      needs_update[[table]] <- TRUE
      if (verbose) {
        message(sprintf("  \u2713 %s: View \u2192 wird immer aktualisiert", table))
      }
    }
  }

  # Nur Nicht-Views weiter prüfen
  tables_to_check_further <- tables[!tables %in% views_on_server]

  if (length(tables_to_check_further) == 0) {
    return(needs_update)
  }

  # Step 1: Lokale Checks (schnell, keine SSH) - nur für Nicht-Views
  local_info <- lapply(tables_to_check_further, function(table) {
    split <- strsplit(table, "\\.")[[1]]
    schema <- split[1]
    table_name <- split[2]

    # Existiert lokal?
    local_exists <- DBI::dbExistsTable(local_con, DBI::Id(schema = schema, table = table_name))

    if (!local_exists) {
      return(list(
        exists = FALSE,
        has_updated_at = FALSE,
        max_updated = NULL,
        row_count = 0
      ))
    }

    # Hat updated_at Spalte?
    local_has_updated_at <- tryCatch({
      local_cols <- when_free(local_con, function() {
        DBI::dbListFields(local_con, DBI::Id(schema = schema, table = table_name))
      })
      "updated_at" %in% local_cols
    }, error = function(e) {
      warning(sprintf("%s: its local columns could not be read, it is downloaded again: %s",
                      table, conditionMessage(e)), call. = FALSE)
      FALSE
    })

    if (!local_has_updated_at) {
      return(list(
        exists = TRUE,
        has_updated_at = FALSE,
        max_updated = NULL,
        row_count = 0
      ))
    }

    # Hole lokale Stats
    local_stats <- tryCatch({
      query_when_free(
        local_con,
        sprintf(
          "SELECT COALESCE(MAX(updated_at), '1970-01-01'::timestamp) as max_updated, COUNT(*) as row_count FROM %s",
          quote_pg_table(table)
        )
      )
    }, error = function(e) {
      warning(sprintf("%s: its local updated_at and row count could not be read: %s",
                      table, conditionMessage(e)), call. = FALSE)
      NULL
    })

    if (is.null(local_stats)) {
      return(list(
        exists = TRUE,
        has_updated_at = TRUE,
        max_updated = NULL,
        row_count = 0
      ))
    }

    return(list(
      exists = TRUE,
      has_updated_at = TRUE,
      max_updated = as.character(local_stats$max_updated[1]),
      row_count = as.integer(local_stats$row_count[1])
    ))
  })
  names(local_info) <- tables_to_check_further

  # Tabellen ohne lokale Existenz → sofort TRUE
  for (table in tables_to_check_further) {
    if (!local_info[[table]]$exists) {
      needs_update[[table]] <- TRUE
      if (verbose) {
        message(sprintf("  \u2713 %s: Nicht lokal vorhanden \u2192 Update erforderlich", table))
      }
    } else if (!local_info[[table]]$has_updated_at) {
      needs_update[[table]] <- TRUE
      if (verbose) {
        message(sprintf("  \u2713 %s: Keine updated_at Spalte \u2192 wird immer aktualisiert", table))
      }
    }
  }

  # Tabellen die noch geprüft werden müssen
  tables_to_check <- names(needs_update[sapply(needs_update, is.null)])

  if (length(tables_to_check) == 0) {
    return(needs_update)
  }

  if (verbose) {
    message(sprintf("\U0001f50d Pr\u00fcfe %d Tabellen auf Server...", length(tables_to_check)))
  }

  # Step 2: Batched Server Check (1-2 SSH Queries statt 5*N)

  # Query 1: Check welche Tabellen updated_at haben (kombiniert)
  column_checks <- sapply(tables_to_check, function(table) {
    split <- strsplit(table, "\\.")[[1]]
    schema <- split[1]
    table_name <- split[2]
    sprintf(
      paste0(
        "SELECT '%s' as full_table, column_name FROM information_schema.columns ",
        "WHERE table_schema = '%s' AND table_name = '%s' AND column_name = 'updated_at'"
      ),
      table, schema, table_name
    )
  })

  column_lines <- execute_batched_ssh_queries(column_checks, ssh_session)

  # Parse welche Tabellen updated_at haben
  server_has_updated_at <- character(0)
  for (line in column_lines) {
    parts <- strsplit(line, "\\|")[[1]]
    if (length(parts) >= 1) {
      server_has_updated_at <- c(server_has_updated_at, parts[1])
    }
  }

  # Tabellen ohne updated_at auf Server → immer aktualisieren
  for (table in tables_to_check) {
    if (!table %in% server_has_updated_at) {
      needs_update[[table]] <- TRUE
      if (verbose) {
        message(sprintf("  \u2713 %s: Server hat keine updated_at Spalte \u2192 wird immer aktualisiert", table))
      }
    }
  }

  # Tabellen die noch geprüft werden müssen (haben updated_at auf beiden Seiten)
  tables_to_compare <- names(needs_update[sapply(needs_update, is.null)])

  if (length(tables_to_compare) == 0) {
    return(needs_update)
  }

  # Query 2: Hole Stats für alle verbleibenden Tabellen (kombiniert)
  stats_queries <- sapply(tables_to_compare, function(table) {
    sprintf(
      paste0(
        "SELECT '%s' as full_table, COALESCE(MAX(updated_at), '1970-01-01'::timestamp)::text as max_updated, ",
        "COUNT(*)::text as row_count FROM %s"
      ),
      # The query goes to the shell in double quotes
      table, gsub("\"", "\\\"", quote_pg_table(table), fixed = TRUE)
    )
  })

  stats_lines <- execute_batched_ssh_queries(stats_queries, ssh_session)

  # Parse Server Stats und vergleiche mit lokalen Stats
  for (line in stats_lines) {
    parts <- strsplit(line, "\\|")[[1]]
    if (length(parts) != 3) next

    table <- parts[1]
    server_max_updated <- parts[2]
    server_row_count <- as.integer(parts[3])

    local_max_updated <- local_info[[table]]$max_updated
    local_row_count <- local_info[[table]]$row_count

    # Vergleiche Timestamps (auf Sekunden gerundet)
    server_time <- trunc(as.POSIXct(server_max_updated), units = "secs")
    local_time <- trunc(as.POSIXct(local_max_updated), units = "secs")

    update_needed <- (server_time > local_time) || (server_row_count != local_row_count)
    needs_update[[table]] <- update_needed

    if (verbose) {
      if (update_needed) {
        reason <- if (server_time > local_time) {
          sprintf("Timestamp: %s > %s", server_max_updated, local_max_updated)
        } else {
          sprintf("Row count: %d \u2260 %d", server_row_count, local_row_count)
        }
        message(sprintf("  \u2713 %s: Update erforderlich (%s)", table, reason))
      } else {
        message(sprintf("  - %s: Bereits aktuell", table))
      }
    }
  }

  # Sicherheitsnetz: Falls eine Tabelle nicht in der Response war → TRUE
  for (table in tables_to_compare) {
    if (is.null(needs_update[[table]])) {
      needs_update[[table]] <- TRUE
      if (verbose) {
        message(sprintf("  \u26a0 %s: Keine Server-Response \u2192 Update erforderlich (Sicherheit)", table))
      }
    }
  }

  if (verbose) {
    n_updates <- sum(unlist(needs_update))
    message(sprintf("\u2705 Batch-Check abgeschlossen: %d von %d Tabellen ben\u00f6tigen Update",
                    n_updates, length(tables)))
  }

  return(needs_update)
}

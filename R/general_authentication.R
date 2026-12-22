# -------------------------- Start script --------------------------------


#' Authenticate Multiple Services
#'
#' Runs authentication for multiple external services such as Billomat, CRM,
#' Google Sheet, Asana, MS Graph, and others, based on the provided service names.
#'
#' The function maps each requested service to its corresponding authentication function
#' and passes the respective argument from \code{args}.
#'
#' **Usage Context:**
#' \itemize{
#'   \item In \strong{FlowForce jobs}, \code{args} is usually filled automatically
#'   by reading from \code{commandArgs(trailingOnly = TRUE)}.
#'   \item In \strong{Shiny apps}, \code{args} typically contains one or more preset keys from
#'   your internal keys database, e.g., via \code{shinymanager::custom_access_keys_2("postgresql_public_key")}.
#' }
#'
#' @param needed_services Character vector of service names to authenticate.
#' Default includes common services like \code{"billomat"}, \code{"crm"}, \code{"google sheet"}, etc.
#' @param args Ignored by every service: secrets come from secretsR, which needs
#' no password since its file backend was removed. Kept so existing callers,
#' which pass FlowForce job parameters or Shiny keys, keep working.
#'
#' @return A named list containing authentication results or \code{NA} for unsupported services.
#'
#' @examples
#' \dontrun{
#' # Example in FlowForce context
#' args <- commandArgs(trailingOnly = TRUE)
#' authentication_process(needed_services = c("billomat", "crm"), args = args)
#'
#' # Example in Shiny app
#' args <- list(shinymanager::custom_access_keys_2("postgresql_public_key"))
#' authentication_process(needed_services = c("postgresql"), args = args)
#' }
#' @export
authentication_process <- function(needed_services = c("billomat", "crm", "crm_lm", "google sheet", "asana",
                                                       "msgraph", "msgraph_scoped_app", "msgraph_delegated",
                                                       "msgraph_sharepoint", "brevo", "google analytics", "bonusDB",
                                                       "BigQuery", "BigQuery GA4", "cleverreach", "postgresql",
                                                       "gemini", "openrouter", "openai_admin", "personio", "github",
                                                       "metabase"),
                                   args) {

  auth_functions <- list(
    billomat = authentication_billomat,
    crm = authentication_crm,
    crm_lm = authentication_crm_lm,
    `google sheet` = authentication_GSheet,
    asana = authentication_asana,
    msgraph = authentication_msgraph,
    msgraph_scoped_app = authentication_msgraph_scoped_app,
    msgraph_delegated = authentication_msgraph_delegated,
    msgraph_sharepoint = authentication_msgraph_sharepoint,
    brevo = authentication_brevo,
    `google analytics` = authentication_Google_Analytics,
    bonusDB = authentication_bonus_db,
    BigQuery = authentication_Google_BigQuery,
    `BigQuery GA4` = authentication_Google_BigQuery_GA4,
    cleverreach = authentication_cleverreach,
    postgresql = authentication_postgresql,
    gemini = authentication_gemini,
    openrouter = authentication_openrouter,
    openai_admin = authentication_openai_admin,
    personio = authentication_personio,
    github = authentication_github,
    metabase = authentication_metabase,
    `google drive` = authentication_GDrive
  )

  keys <- list()

  for (service in needed_services) {
    pos <- match(service, needed_services)

    if (service %in% names(auth_functions)) {
      keys[[service]] <- auth_functions[[service]](args[pos])
    } else {
      keys[[service]] <- NA
    }
  }

  return(keys)
}
#' authentication_billomat
#'
#' Returns `c(legacy_data_key, billomat_api_key)`.
#'
#' Element `[1]` is NOT a copy of the API key. It is the data-encryption key for
#' `base-data/` RDS files and the shinymanager SQLite stores, and roughly 49
#' call sites across the organisation depend on it. Under `gsm` and `env` it is
#' the stored secret `studyflix-legacy-data-key-billomat`; under the removed
#' file backend it was the password the caller supplied. `args` is ignored.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return `character[2]`: the legacy data key, then the Billomat API key.
authentication_billomat <- function(args) {
  # ---- start ---- #
  c(billomatics_legacy_data_key("billomat"),
    billomatics_secret("studyflix-billomat-api-key"))
}
#' authentication_crm
#'
#' Resolves the CRM API key.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_crm <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-crm-api-key")
}
#' authentication_crm_lm
#'
#' Resolves the CRM Lead-Management API key.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_crm_lm <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-crm-lm-api-key")
}
#' authentication_GSheet
#'
#' Authenticates googlesheets4 with the Google Sheets service account.
#'
#' Behaviour change, deliberate. This is the one place the migration knowingly
#' breaks its own preserve-every-return-shape rule, because the shape being
#' preserved is wrong. This function used to report success to the caller whatever happened - including
#' a failed decrypt - so a job continued unauthenticated and the fault surfaced
#' later as an unrelated API error, or not at all if a cached token was still
#' valid. Errors now propagate, so an unattended job crashes loudly.
#'
#' It returns the sentinel "OK" rather than NULL because
#' `authentication_process()` does `keys[[service]] <- <result>`, and assigning
#' NULL REMOVES the element - a 22-service call would come back with 18 entries
#' and every caller using length() or names() would change behaviour silently.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The string "OK". Signals an error if authentication fails.
authentication_GSheet <- function(args) {
  # ---- start ---- #
  json <- billomatics_sa_json("studyflix-gsheets-service-account")
  googlesheets4::gs4_auth(path = json)
  "OK"
}
#' authentication_GDrive
#'
#' Authenticates googledrive with the Google Sheets service account and the
#' full Drive scope, then hands the same token to googlesheets4.
#'
#' File permissions (who an object is shared with) live in the Drive API, not
#' in the Sheets API, and the Sheets scope that authentication_GSheet requests
#' cannot read or change them. This service uses the same secret as
#' "google sheet" with the scope https://www.googleapis.com/auth/drive, so a
#' job can list and remove permissions and still read and write sheets with
#' googlesheets4. Request it instead of "google sheet": the Drive token already
#' covers the sheets. Requesting both fetches the same secret twice, and a
#' "google sheet" call after this one gives googlesheets4 a token with only the
#' Sheets scope.
#'
#' Not part of the default `needed_services` of authentication_process():
#' request it by name.
#'
#' Returns the sentinel "OK" for the same reason as authentication_GSheet.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The string "OK". Signals an error if authentication fails.
authentication_GDrive <- function(args) {
  # ---- start ---- #
  json <- billomatics_sa_json("studyflix-gsheets-service-account")
  # The scope repeats googledrive's default on purpose: removing permissions
  # needs the full Drive scope, and a changed default must not narrow it.
  googledrive::drive_auth(path = json,
                          scopes = "https://www.googleapis.com/auth/drive")
  googlesheets4::gs4_auth(token = googledrive::drive_token())
  "OK"
}
#' authentication_asana
#'
#' Returns `c(NA_character_, asana_access_token)`.
#'
#' Element `[1]` used to be a data key, `studyflix-legacy-data-key-asana` under
#' `gsm`. Nothing encrypts with it any more: every `keys$asana[1]` line is
#' commented out and `base-data/Asana/` holds only plain files. So it is no
#' longer read, and the secret can be deleted.
#'
#' The element stays, as `NA`, because callers read the token as
#' `keys$asana[2]`. Dropping it would move the token to `[1]` and hand every
#' one of them `NA` as their token.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return `character[2]`: `NA`, then the Asana access token.
authentication_asana <- function(args) {
  # ---- start ---- #
  c(NA_character_,
    billomatics_secret("studyflix-asana-token"))
}
#' authentication_msgraph
#'
#' Resolves the MSGraph app secret.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_msgraph <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-msgraph-secret")
}
#' authentication_msgraph_scoped_app
#'
#' Resolves the client secret of the scoped app-only MSGraph app.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_msgraph_scoped_app <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-msgraph-scoped-app-secret")
}
#' authentication_msgraph_delegated
#'
#' Resolves the client secret of the delegated MSGraph app and the key of its
#' token store.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return Named list(client_secret, store_key).
authentication_msgraph_delegated <- function(args) {
  # ---- start ---- #
  list(
    client_secret = billomatics_secret("studyflix-msgraph-delegated-secret"),
    store_key     = billomatics_secret("studyflix-msgraph-delegated-storekey")
  )
}
#' authentication_msgraph_sharepoint
#'
#' Resolves the configuration of the delegated SharePoint access (n8n app): one
#' JSON string secret with tenant_id, client_id, client_secret, store_key,
#' store_path and site_url.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return Named list(tenant_id, client_id, client_secret, store_key,
#'   store_path, site_url).
authentication_msgraph_sharepoint <- function(args) {
  # ---- start ---- #
  json <- billomatics_secret("studyflix-msgraph-sharepoint-config")
  auth <- billomatics_parse_json(json, "studyflix-msgraph-sharepoint-config")
  required <- c("tenant_id", "client_id", "client_secret",
                "store_key", "store_path", "site_url")
  missing <- setdiff(required, names(auth))
  if (length(missing)) {
    # Wording kept close to the original so a caller matching on
    # "unvollstaendig" keeps working.
    stop("msgraph_sharepoint.txt unvollstaendig, fehlt: ",
         paste(missing, collapse = ", "), call. = FALSE)
  }
  auth
}
#' authentication_brevo
#'
#' Resolves the Brevo SMTP key.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_brevo <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-brevo-smtp-key")
}
#' authentication_Google_Analytics
#'
#' Authenticates googleAuthR with the Google Analytics service account.
#'
#' Behaviour change, deliberate. This is the one place the migration knowingly
#' breaks its own preserve-every-return-shape rule, because the shape being
#' preserved is wrong. This function used to report success to the caller whatever happened - including
#' a failed decrypt - so a job continued unauthenticated and the fault surfaced
#' later as an unrelated API error, or not at all if a cached token was still
#' valid. Errors now propagate, so an unattended job crashes loudly.
#'
#' It returns the sentinel "OK" rather than NULL because
#' `authentication_process()` does `keys[[service]] <- <result>`, and assigning
#' NULL REMOVES the element - a 22-service call would come back with 18 entries
#' and every caller using length() or names() would change behaviour silently.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The string "OK". Signals an error if authentication fails.
authentication_Google_Analytics <- function(args) {
  # ---- start ---- #
  json <- billomatics_sa_json("studyflix-google-analytics-service-account")
  googleAuthR::gar_auth_service(json_file = json)
  "OK"
}
#' authentication_bonus_db
#'
#' Resolves the Bonus-DB key.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_bonus_db <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-bonusdb-key")
}
#' authentication_Google_BigQuery
#'
#' Authenticates bigrquery with the search-console service account.
#' Previously returned its own error message - a 96-character string - where
#' a credential belongs.
#'
#' Behaviour change, deliberate. This is the one place the migration knowingly
#' breaks its own preserve-every-return-shape rule, because the shape being
#' preserved is wrong. This function used to report success to the caller whatever happened - including
#' a failed decrypt - so a job continued unauthenticated and the fault surfaced
#' later as an unrelated API error, or not at all if a cached token was still
#' valid. Errors now propagate, so an unattended job crashes loudly.
#'
#' It returns the sentinel "OK" rather than NULL because
#' `authentication_process()` does `keys[[service]] <- <result>`, and assigning
#' NULL REMOVES the element - a 22-service call would come back with 18 entries
#' and every caller using length() or names() would change behaviour silently.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The string "OK". Signals an error if authentication fails.
authentication_Google_BigQuery <- function(args) {
  # ---- start ---- #
  # Checked before the secret is fetched, so a credential is not fetched just
  # to be discarded when the package turns out to be absent.
  billomatics_require("bigrquery")
  json <- billomatics_sa_json("studyflix-bigquery-gsc-service-account")
  bigrquery::bq_auth(path = json)
  "OK"
}
#' authentication_Google_BigQuery_GA4
#'
#' Authenticates bigrquery for the ga4studyflix project, then verifies the
#' connection. Previously returned NULL on success and a non-NULL string on
#' failure - inverted, so the natural `is.null()` guard aborted on success
#' and continued on failure.
#'
#' Behaviour change, deliberate. This is the one place the migration knowingly
#' breaks its own preserve-every-return-shape rule, because the shape being
#' preserved is wrong. This function used to report success to the caller whatever happened - including
#' a failed decrypt - so a job continued unauthenticated and the fault surfaced
#' later as an unrelated API error, or not at all if a cached token was still
#' valid. Errors now propagate, so an unattended job crashes loudly.
#'
#' It returns the sentinel "OK" rather than NULL because
#' `authentication_process()` does `keys[[service]] <- <result>`, and assigning
#' NULL REMOVES the element - a 22-service call would come back with 18 entries
#' and every caller using length() or names() would change behaviour silently.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The string "OK". Signals an error if authentication fails.
authentication_Google_BigQuery_GA4 <- function(args) {
  # ---- start ---- #
  billomatics_require("bigrquery")
  json <- billomatics_sa_json("studyflix-bigquery-ga4-service-account")
  googleAuthR::gar_auth_service(
    json_file = json,
    scope     = "https://www.googleapis.com/auth/bigquery"
  )
  bigrquery::bq_auth(token = googleAuthR::gar_token())
  # Retained from the original: the only one of the four that proves the
  # credential works rather than merely parses.
  bigrquery::bq_project_datasets("ga4studyflix")
  "OK"
}
#' authentication_cleverreach
#'
#' Resolves the CleverReach REST API token.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_cleverreach <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-cleverreach-token")
}
#' authentication_postgresql
#'
#' Returns the connection vector `postgres_connect()` consumes:
#' `c(password, user, dbname, host, port)` - the order documented at
#' `postgres_connect.R:882-886`.
#'
#' The connection is ONE JSON secret, `studyflix-postgresql-connection`, under
#' `gsm` and `env` alike. secretsR deliberately does not compose it - doing so
#' would mean inventing the payload format inside the credential package - so
#' the composition lives here. `args` is ignored. The two files of the removed
#' file backend went with it, and so did the German placeholder pair an
#' interactive session off gsm used to get instead of credentials.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return `character[5]`: password, user, dbname, host, port.
authentication_postgresql <- function(args) {
  # ---- start ---- #
  name <- "studyflix-postgresql-connection"
  conn <- billomatics_parse_json(billomatics_secret(name), name)
  required <- c("password", "user", "dbname", "host", "port")
  missing <- setdiff(required, names(conn))
  if (length(missing)) {
    stop("studyflix-postgresql-connection is missing: ",
         paste(missing, collapse = ", "), call. = FALSE)
  }
  # Assert the COMPOSED result, not the input. The names check above passes
  # for a field that is present-but-null, and c() drops NULL without a word:
  #   {"...","port":null} -> names complete -> c(...) is length 4
  # simplifyVector = TRUE opens the same door from the other end: an
  # array-valued field flattens into extra elements.
  # Per-field arity BEFORE composing. The composed-length check alone is not
  # sufficient: one array-valued field compensates for one null one.
  #   {"password":["pw1","pw2"], ..., "port":null}
  # composes to five elements -- c("pw1","pw2","u","db","h") -- so the length
  # guard passes while the password is split and the port is gone.
  # simplifyVector = TRUE is what turns a JSON array into that vector.
  bad <- required[vapply(required, function(f) length(conn[[f]]) != 1L, logical(1))]
  if (length(bad)) {
    stop("studyflix-postgresql-connection has non-scalar field(s): ",
         paste(bad, collapse = ", "), call. = FALSE)
  }
  out <- as.character(c(conn$password, conn$user, conn$dbname,
                        conn$host, conn$port))
  if (length(out) != 5L) {
    stop(sprintf(paste0("studyflix-postgresql-connection composed to %d fields, ",
                        "expected 5 (password, user, dbname, host, port)"),
                 length(out)), call. = FALSE)
  }
  out
}
#' authentication_gemini
#'
#' Resolves the Gemini API key.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_gemini <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-gemini-api-key")
}
#' authentication_openrouter
#'
#' Resolves the OpenRouter API key.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_openrouter <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-openrouter-api-key")
}
#' authentication_openai_admin
#'
#' Resolves the OpenAI Admin API key.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_openai_admin <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-openai-admin-api-key")
}

#' authentication_personio
#'
#' This function handles the authentication for the Personio API.
#' It resolves the client_id and client_secret, then requests an access token from the Personio API.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return Named list containing decrypted client_id, client_secret, and access_token
authentication_personio <- function(args) {
  # ---- start ---- #
  client_id     <- billomatics_secret("studyflix-personio-client-id")
  client_secret <- billomatics_secret("studyflix-personio-client-secret")

  # Erstelle den Request Body als JSON
  request_body <- jsonlite::toJSON(list(
    client_id = client_id,
    client_secret = client_secret
  ), auto_unbox = TRUE)

  # Führe den API-Call aus
  tryCatch({
    response <- httr::POST(
      url = "https://api.personio.de/v1/auth",
      httr::add_headers("Content-Type" = "application/json"),
      body = request_body,
      encode = "raw"
    )

    # Prüfe auf erfolgreichen Response
    if (httr::status_code(response) == 200) {
      response_content <- httr::content(response, as = "parsed")
      access_token <- response_content$data$token

      print("Personio authentication successful.")

      return(list(
        client_id = client_id,
        client_secret = client_secret,
        access_token = access_token
      ))
    } else {
      stop(paste("Personio API request failed with status code:", httr::status_code(response)))
    }
  },
  error = function(e) {
    cat("An error occurred during Personio authentication: ", e$message, "\n")
    stop(e)
  })
}
#' authentication_github
#'
#' Resolves the GitHub personal access token.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_github <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-github-token")
}
#' authentication_metabase
#'
#' Resolves the Metabase API key.
#'
#' `args` is ignored: secretsR resolves the secret from Secret Manager under
#' `gsm` and from an `SF_SECRET_*` variable under `env`.
#'
#' @param args Ignored; kept so authentication_process() can call every service the same way.
#' @return The credential as a character scalar.
authentication_metabase <- function(args) {
  # ---- start ---- #
  billomatics_secret("studyflix-metabase-api-key")
}

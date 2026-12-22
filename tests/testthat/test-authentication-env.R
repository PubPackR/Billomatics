# The env backend, end to end. Nothing here mocks secretsR: under
# SF_SECRET_BACKEND=env the real secret_get() reads SF_SECRET_<NAME> from the
# environment. Until this file existed every non-gsm call in Billomatics went
# down the file route that secretsR 0.3.0 removed, so under env no secret
# resolved, after a password prompt in an interactive session.

#' Environment variable secretsR's env backend reads for a secret name
#'
#' @param name Secret name.
#' @return The variable name, e.g. SF_SECRET_STUDYFLIX_CRM_API_KEY.
#' @noRd
env_var_for <- function(name) {
  # ---- start ---- #
  paste0("SF_SECRET_", toupper(gsub("-", "_", name, fixed = TRUE)))
}

#' Switch the calling test to the env backend with the given secrets
#'
#' Interactive, and getPass() fails the test: a password step left anywhere on
#' the path reaches the prompt instead of hiding behind a non-interactive stop().
#' GOOGLE_APPLICATION_CREDENTIALS is unset because secretsR treats a file there
#' as a production host, where env is refused.
#'
#' secretsR's cache is emptied before and after: 0.3.0 caches env values too,
#' so without it a test receives the value an earlier test set (0.3.1 caches
#' gsm only).
#'
#' @param secrets Named character vector, secret name = value.
#' @param .env The test's frame, where the changes are undone.
#' @return NULL, invisibly.
#' @noRd
local_env_backend <- function(secrets = character(0), .env = parent.frame()) {
  # ---- start ---- #
  secretsR::secret_cache_clear()
  withr::defer(secretsR::secret_cache_clear(), envir = .env)
  vars <- c(SF_SECRET_BACKEND = "env", GOOGLE_APPLICATION_CREDENTIALS = NA)
  if (length(secrets)) {
    vars <- c(vars, stats::setNames(unname(secrets), env_var_for(names(secrets))))
  }
  withr::local_envvar(vars, .local_envir = .env)
  local_mocked_bindings(billomatics_interactive = function() TRUE, .env = .env)
  local_mocked_bindings(
    getPass = function(...) stop("must not prompt under env"),
    .package = "getPass",
    .env = .env
  )
  invisible(NULL)
}

pg_json <- '{"host":"h","port":"5432","dbname":"db","user":"u","password":"pw-env"}'
pg_vector <- c("pw-env", "u", "db", "h", "5432")

test_that("every plain-string service resolves under env, whatever args holds", {
  plain_services <- list(
    list(fn = authentication_crm,                secret = "studyflix-crm-api-key"),
    list(fn = authentication_crm_lm,             secret = "studyflix-crm-lm-api-key"),
    list(fn = authentication_msgraph,            secret = "studyflix-msgraph-secret"),
    list(fn = authentication_msgraph_scoped_app, secret = "studyflix-msgraph-scoped-app-secret"),
    list(fn = authentication_brevo,              secret = "studyflix-brevo-smtp-key"),
    list(fn = authentication_bonus_db,           secret = "studyflix-bonusdb-key"),
    list(fn = authentication_cleverreach,        secret = "studyflix-cleverreach-token"),
    list(fn = authentication_gemini,             secret = "studyflix-gemini-api-key"),
    list(fn = authentication_openrouter,         secret = "studyflix-openrouter-api-key"),
    list(fn = authentication_openai_admin,       secret = "studyflix-openai-admin-api-key"),
    list(fn = authentication_github,             secret = "studyflix-github-token"),
    list(fn = authentication_metabase,           secret = "studyflix-metabase-api-key")
  )
  names_vec <- vapply(plain_services, `[[`, "", "secret")
  local_env_backend(stats::setNames(paste0("env-", names_vec), names_vec))

  for (s in plain_services) {
    # A FlowForce job passes a password positionally. secretsR refuses any
    # file_key, so this also proves the password never reaches it.
    expect_identical(s$fn("pw"), paste0("env-", s$secret))
    # Shiny's miss shape: more services than keys, so args[pos] is list(NULL).
    expect_identical(s$fn(list(NULL)), paste0("env-", s$secret))
  }
})

test_that("billomat reads its data key and API key from the environment", {
  local_env_backend(c(
    "studyflix-legacy-data-key-billomat" = "env-data-key",
    "studyflix-billomat-api-key"         = "env-api-key",
    "studyflix-asana-token"              = "env-asana"
  ))
  # Element [1] is the stored data key, never the password the caller passed.
  expect_identical(authentication_billomat("pw"), c("env-data-key", "env-api-key"))
  expect_identical(authentication_asana("pw"), c(NA_character_, "env-asana"))
  expect_identical(get_billomatApiKey(), "env-api-key")
})

test_that("postgresql composes its five fields from the env secret, even interactively", {
  local_env_backend(c("studyflix-postgresql-connection" = pg_json))
  # No args in an interactive session: off gsm this used to return the German
  # placeholder pair instead of credentials.
  expect_identical(authentication_postgresql(NULL), pg_vector)
  expect_identical(authentication_postgresql("pw"), pg_vector)
})

test_that("a service-account JSON comes from the environment and reaches the client", {
  sa <- '{"type":"service_account"}'
  local_env_backend(c("studyflix-gsheets-service-account" = sa))
  seen <- NULL
  local_mocked_bindings(
    gs4_auth = function(path) {
      seen <<- path
      invisible(NULL)
    },
    .package = "googlesheets4"
  )
  expect_identical(authentication_GSheet("pw"), "OK")
  expect_identical(seen, sa)
})

test_that("all four service-account secrets resolve under env", {
  names_vec <- c("studyflix-gsheets-service-account",
                 "studyflix-google-analytics-service-account",
                 "studyflix-bigquery-gsc-service-account",
                 "studyflix-bigquery-ga4-service-account")
  docs <- sprintf('{"type":"service_account","project_id":"%s"}', names_vec)
  local_env_backend(stats::setNames(docs, names_vec))
  for (i in seq_along(names_vec)) {
    expect_identical(billomatics_sa_json(names_vec[i]), docs[i])
  }
})

test_that("a malformed service-account payload under env stays out of the error", {
  local_env_backend(c(
    "studyflix-gsheets-service-account" = "-----BEGIN PRIVATE KEY-----SUPER-SECRET-abc123"
  ))
  msg <- tryCatch(authentication_GSheet("pw"), error = conditionMessage)
  expect_false(grepl("SUPER-SECRET-abc123", msg, fixed = TRUE))
  expect_match(msg, "secret 'studyflix-gsheets-service-account' is not valid JSON", fixed = TRUE)
})

test_that("the multi-secret services resolve under env without a password", {
  local_env_backend(c(
    "studyflix-msgraph-delegated-secret"   = "env-cs",
    "studyflix-msgraph-delegated-storekey" = "env-sk",
    "studyflix-msgraph-sharepoint-config"  =
      '{"tenant_id":"t","client_id":"c","client_secret":"s","store_key":"k","store_path":"p","site_url":"u"}',
    "studyflix-personio-client-id"         = "env-cid",
    "studyflix-personio-client-secret"     = "env-csec"
  ))
  local_mocked_bindings(
    POST        = function(...) structure(list(), class = "response"),
    status_code = function(r) 200L,
    content     = function(r, as) list(data = list(token = "tok")),
    .package = "httr"
  )
  expect_identical(authentication_msgraph_delegated(NULL),
                   list(client_secret = "env-cs", store_key = "env-sk"))
  expect_identical(authentication_msgraph_sharepoint("pw")$client_secret, "s")
  expect_output(p <- authentication_personio(NULL), "successful")
  expect_identical(p$client_id, "env-cid")
  expect_identical(p$client_secret, "env-csec")
})

test_that("authentication_process resolves under env in both argument shapes", {
  local_env_backend(c(
    "studyflix-crm-api-key"           = "env-crm",
    "studyflix-postgresql-connection" = pg_json
  ))
  # FlowForce: a character vector from commandArgs().
  keys <- authentication_process(c("crm", "postgresql"), args = c("pw1", "pw2"))
  expect_identical(keys$crm, "env-crm")
  expect_identical(keys$postgresql, pg_vector)
  # Shiny: a list with fewer keys than services, so postgresql gets list(NULL).
  keys <- authentication_process(c("crm", "postgresql"), args = list("k"))
  expect_identical(keys$crm, "env-crm")
  expect_identical(keys$postgresql, pg_vector)
})

test_that("a missing variable names itself instead of asking for a password", {
  local_env_backend()
  withr::local_envvar(SF_SECRET_STUDYFLIX_CRM_API_KEY = NA)
  expect_error(authentication_crm(NULL), "SF_SECRET_STUDYFLIX_CRM_API_KEY is not set",
               fixed = TRUE)
})

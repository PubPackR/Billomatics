test_that("billomatics_secret does not prompt under the gsm backend", {
  # The mock returns a constant keyed on nothing, so it also has to ASSERT the
  # requested name -- otherwise a mutation that requests the wrong secret is
  # caught only incidentally, by whichever other test happens to route through
  # this function.
  asked <- NULL
  local_mocked_bindings(
    secret_get = function(name, version = "latest", file_key = NULL) {
      asked <<- name
      "value"
    },
    secret_backend = function() "gsm",
    .package = "secretsR"
  )
  local_mocked_bindings(billomatics_interactive = function() TRUE)
  local_mocked_bindings(
    getPass = function(msg) stop("must not prompt under gsm"),
    .package = "getPass"
  )
  expect_identical(billomatics_secret("studyflix-crm-api-key"), "value")
  expect_identical(asked, "studyflix-crm-api-key")
})

test_that("billomatics_parse_json never puts the payload in the error", {
  # jsonlite's lexer error reproduces its input verbatim, and these payloads are
  # credentials. Without this wrapper a malformed secret lands in the FlowForce
  # log in full.
  msg <- tryCatch(billomatics_parse_json("SUPER-SECRET-abc123", "studyflix-x"),
                  error = conditionMessage)
  expect_false(grepl("SUPER-SECRET-abc123", msg, fixed = TRUE))
  expect_match(msg, "studyflix-x")
  expect_identical(billomatics_parse_json('{"a":"b"}', "studyflix-x")$a, "b")
})

test_that("billomatics_legacy_data_key rejects an unknown key and picks the right secret", {
  local_mocked_bindings(secret_backend = function() "gsm", .package = "secretsR")
  local_mocked_bindings(
    secret_get = function(name, version = "latest", file_key = NULL) name,
    .package = "secretsR"
  )
  expect_identical(billomatics_legacy_data_key("billomat"),
                   "studyflix-legacy-data-key-billomat")
  # The asana data key is retired: asking for it is an error.
  expect_error(billomatics_legacy_data_key("asana"), "unknown legacy data key")
  expect_error(billomatics_legacy_data_key("crm"), "unknown legacy data key")
})

test_that("billomatics_require errors actionably for an absent optional package", {
  # bigrquery is a Suggests. A hard Imports would make installing this package
  # fail on every host that lacks it.
  expect_error(billomatics_require("a.package.that.does.not.exist"),
               "is required for this authentication service")
  expect_null(billomatics_require("stats"))
})

test_that("billomatics_require names the purpose it is given", {
  expect_error(
    billomatics_require("a.package.that.does.not.exist", "the encrypted local Billomat database"),
    "'a.package.that.does.not.exist' is required for the encrypted local Billomat database but is not installed",
    fixed = TRUE
  )
  expect_null(billomatics_require("stats", "anything"))
})

test_that("get_billomatApiKey never prints the password", {
  # The previous implementation ran message("key is set to: ", key) -- the
  # password, on stderr, on every call, from an EXPORTED function in a public
  # repository. That is the single most direct credential leak in the package.
  local_mocked_bindings(billomatics_secret = function(name) "apikey")
  expect_silent(out <- get_billomatApiKey("../../keys"))
  expect_identical(out, "apikey")
})

test_that("get_billomatApiKey returns invisibly, as it always did", {
  local_mocked_bindings(billomatics_secret = function(name) "apikey")
  expect_invisible(get_billomatApiKey())
})

test_that("get_billomatApiKey_server keeps working from the environment off gsm", {
  # ENCRYPTION_PAYLOAD/ENCRYPTION_SECRET are live GitHub Actions secrets, and a
  # CI runner has no keys/ checkout. Routing this through the file backend would
  # turn a working function into one that always errors.
  local_mocked_bindings(secret_backend = function() "file", .package = "secretsR")
  payload <- safer::encrypt_string("apikey", key = "envkey")
  withr::with_envvar(c(ENCRYPTION_PAYLOAD = payload, ENCRYPTION_SECRET = "envkey"), {
    expect_identical(get_billomatApiKey_server(), "apikey")
  })
})

test_that("get_billomatApiKey_server uses Secret Manager under gsm", {
  local_mocked_bindings(secret_backend = function() "gsm", .package = "secretsR")
  local_mocked_bindings(
    secret_get = function(name, version = "latest", file_key = NULL) {
      expect_identical(name, "studyflix-billomat-api-key")
      "from-gsm"
    },
    .package = "secretsR"
  )
  expect_identical(get_billomatApiKey_server(), "from-gsm")
})

test_that("get_billomatApiKey_server says why, rather than failing obscurely", {
  local_mocked_bindings(secret_backend = function() "file", .package = "secretsR")
  withr::with_envvar(c(ENCRYPTION_PAYLOAD = NA, ENCRYPTION_SECRET = NA), {
    expect_error(get_billomatApiKey_server(), "ENCRYPTION_PAYLOAD")
  })
})

test_that("get_deletion_pepper prefers secret_get, and keeps its env fallback off gsm", {
  local_mocked_bindings(secret_backend = function() "gsm", .package = "secretsR")
  local_mocked_bindings(
    secret_get = function(name, version = "latest", file_key = NULL) {
      expect_identical(name, "studyflix-deletion-log-pepper")
      "pepper-from-gsm"
    },
    .package = "secretsR"
  )
  withr::with_envvar(c(DELETION_LOG_PEPPER = "pepper-from-env"), {
    expect_identical(get_deletion_pepper(), "pepper-from-gsm")
  })
})

test_that("get_deletion_pepper still honours the env var and the key file off gsm", {
  local_mocked_bindings(secret_backend = function() "file", .package = "secretsR")
  withr::with_envvar(c(DELETION_LOG_PEPPER = "pepper-from-env"), {
    expect_identical(get_deletion_pepper(), "pepper-from-env")
  })
  kf <- withr::local_tempfile()
  writeLines("  pepper-from-file  ", kf)
  withr::with_envvar(c(DELETION_LOG_PEPPER = NA), {
    expect_identical(get_deletion_pepper(key_file = kf), "pepper-from-file")
    expect_error(get_deletion_pepper(), "Pepper")
  })
})

test_that("billomatics_sa_json reads the secret directly under gsm", {
  # Found by review: this branch had zero coverage. Mutating it to request a
  # different secret name left 41/41 tests passing, because the only sa_json
  # test exercised the file branch and the four service-account tests mock
  # sa_json itself, never entering its body. Dormant while file is the default;
  # Plan C2b depends on this path.
  seen <- NULL
  local_mocked_bindings(secret_backend = function() "gsm", .package = "secretsR")
  local_mocked_bindings(
    secret_get = function(name, version = "latest", file_key = NULL) {
      seen <<- name
      '{"type":"service_account"}'
    },
    .package = "secretsR"
  )
  out <- billomatics_sa_json("studyflix-gsheets-service-account")
  expect_identical(seen, "studyflix-gsheets-service-account")
  expect_identical(out, '{"type":"service_account"}')
})

# --- the seams themselves -----------------------------------------------------

test_that("billomatics_interactive() really is interactive()", {
  # The seam is mocked at several sites and was asserted at none, so mutating its
  # body to a literal TRUE left the whole suite green. In production that means
  # a FlowForce job's failed sanity check only logged, never written to the DB
  # or Asana. This one line is the only assertion that can pin it.
  expect_identical(billomatics_interactive(), interactive())
})

test_that("billomatics_on_gsm() tracks the backend", {
  # Guards the other seam the same way. Without this, hard-coding it to FALSE
  # would route every gsm call site down the non-gsm branch with nothing failing.
  # The non-gsm backend is "env": secretsR 0.3.0 removed "file" and stops on it.
  withr::with_envvar(c(SF_SECRET_BACKEND = "gsm"), {
    expect_true(billomatics_on_gsm())
  })
  withr::with_envvar(c(SF_SECRET_BACKEND = "env"), {
    expect_false(billomatics_on_gsm())
  })
})

test_that("billomatics_gsm_secret() passes the version through", {
  # get_deletion_pepper() pins to version "1" because a pepper must stay
  # immutable for the lifetime of every hash derived from it. If this helper
  # dropped the argument, that pin would silently become "latest" again.
  captured <- NULL
  local_mocked_bindings(
    .package = "secretsR",
    secret_get = function(name, version = "latest", file_key = NULL) {
      captured <<- list(name = name, version = version)
      "value"
    }
  )
  billomatics_gsm_secret("studyflix-deletion-log-pepper", version = "1")
  expect_identical(captured$version, "1")
  billomatics_gsm_secret("studyflix-crm-api-key")
  expect_identical(captured$version, "latest")
})

test_that("a malformed service-account payload never reaches a client's lexer", {
  # billomatics_parse_json() exists because jsonlite echoes its input verbatim in
  # a lexer error, and these four payloads were the one place it was not applied:
  # the raw string went to gar_auth_service() / credentials_service_account(),
  # which both call fromJSON() unguarded. A malformed payload therefore put part
  # of a service-account PRIVATE KEY into an unattended FlowForce log.
  secret <- "-----BEGIN PRIVATE KEY-----SUPER-SECRET-abc123"
  msg <- tryCatch(billomatics_validate_sa_json(secret, "studyflix-gsheets-service-account"),
                  error = conditionMessage)
  expect_false(grepl("SUPER-SECRET-abc123", msg, fixed = TRUE))
  expect_match(msg, "studyflix-gsheets-service-account")
})

test_that("valid JSON that is not a service account is refused", {
  # Well-formed JSON passes the lexer, so the type check is what stops a wrongly
  # provisioned secret reaching a Google client and failing further away.
  ok <- '{"type":"service_account","project_id":"p","private_key":"k"}'
  expect_identical(billomatics_validate_sa_json(ok, "n"), ok)
  expect_error(billomatics_validate_sa_json('{"type":"authorized_user"}', "n"),
               "not a service-account document")
  expect_error(billomatics_validate_sa_json('{"project_id":"p"}', "n"), "absent")
})

test_that("a malformed payload is caught INSIDE billomatics_sa_json", {
  # The direct-call tests above do not pin the fix: reverting both call sites in
  # billomatics_sa_json() -- i.e. undoing it entirely -- left the whole suite
  # green, because nothing exercised the guard through the function that uses it.
  # That is the same mutation-invisibility this guard was added to remove.
  local_mocked_bindings(
    billomatics_secret = function(name) "-----BEGIN PRIVATE KEY-----SUPER-SECRET-abc123"
  )
  msg <- tryCatch(billomatics_sa_json("studyflix-gsheets-service-account"),
                  error = conditionMessage)
  expect_false(grepl("SUPER-SECRET-abc123", msg, fixed = TRUE))
})

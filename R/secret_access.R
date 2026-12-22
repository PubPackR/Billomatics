#' Seam around interactive(), so tests can mock it
#'
#' local_mocked_bindings(.package = "base") does NOT work on interactive():
#' R's byte-compiler emits GETBUILTIN.OP, fetching the builtin directly and
#' bypassing the namespace rebinding a mock installs. Package code is always
#' byte-compiled, so the mock is silently a no-op - the test then runs with the
#' real interactive() instead of the value it set: green in RStudio, different
#' in CI. Confirmed by disassembly; this seam compiles to GETFUN.OP, which is
#' mockable.
#'
#' @return TRUE in an interactive session.
#' @noRd
billomatics_interactive <- function() {
  # ---- start ---- #
  interactive()
}

#' Fail with an actionable message when an optional package is absent
#'
#' bigrquery, shinymanager, ssh and xlsx are Suggests: none of them is installed
#' everywhere Billomatics runs, and a hard Imports would make installing
#' Billomatics fail, or pull the package into images that never use it.
#'
#' @param pkg Package name.
#' @param purpose What the package is needed for, as it reads after
#'   "is required for". The default is the text of the authentication services.
#' @return NULL, invisibly. Errors if the package is unavailable.
#' @noRd
billomatics_require <- function(pkg, purpose = "this authentication service") {
  # ---- start ---- #
  if (!requireNamespace(pkg, quietly = TRUE)) {
    stop(sprintf("'%s' is required for %s but is not installed", pkg, purpose),
         call. = FALSE)
  }
  invisible(NULL)
}

#' Resolve one secret
#'
#' The package's door to secretsR for a credential. secretsR picks the source
#' from SF_SECRET_BACKEND: Secret Manager under `gsm` (also when the variable is
#' unset), an `SF_SECRET_<NAME>` environment variable under `env`. Neither needs
#' a password, so nothing here asks for one: the decryption password belonged
#' to the file backend, which secretsR 0.3.0 removed.
#'
#' @param name Canonical secret name (see the GSM IAM matrix).
#' @return The secret as a character scalar.
#' @noRd
billomatics_secret <- function(name) {
  # ---- start ---- #
  secretsR::secret_get(name)
}

#' Is this process resolving secrets from Secret Manager?
#'
#' A seam, so that `secretsR` is called from this file and nowhere else. The
#' probe was repeated at eight sites across three files, which quietly falsified
#' the claim that this file is the package's only door to `secretsR` -- and that
#' claim is what Plan F's "delete one file" estimate rests on.
#'
#' @return TRUE when the active backend is `gsm`.
#' @noRd
billomatics_on_gsm <- function() {
  # ---- start ---- #
  identical(secretsR::secret_backend(), "gsm")
}

#' Fetch a secret that exists only under the gsm backend
#'
#' For call sites inside a `billomatics_on_gsm()` branch, which keep their own
#' route off gsm or pin a version, which only Secret Manager has. Everything
#' else uses `billomatics_secret()`.
#'
#' @param name Secret name.
#' @param version Secret version. `"latest"` is right for a credential, where
#'   rotation is the point. It is wrong for anything whose value must stay
#'   stable for the lifetime of data derived from it -- see
#'   `get_deletion_pepper()`, which pins to `"1"` for exactly that reason.
#' @return The secret as a character scalar.
#' @noRd
billomatics_gsm_secret <- function(name, version = "latest") {
  # ---- start ---- #
  secretsR::secret_get(name, version = version)
}

#' Parse a JSON secret without putting it in the error message
#'
#' jsonlite's lexer error embeds its input verbatim:
#'   fromJSON("SECRET-abc") -> 'lexical error: invalid char ... SECRET-abc'
#' and on these calls the input IS a credential, so an unattended job would log
#' it in full. Every fromJSON() applied to a secret goes through here.
#'
#' @param json The raw secret.
#' @param name Secret name, for the message.
#' @return The parsed object.
#' @noRd
billomatics_parse_json <- function(json, name) {
  # ---- start ---- #
  tryCatch(
    jsonlite::fromJSON(json, simplifyVector = TRUE),
    error = function(e) {
      stop(sprintf("secret '%s' is not valid JSON", name), call. = FALSE)
    }
  )
}

#' The legacy data-encryption key
#'
#' The key `base-data/` RDS files and the shinymanager SQLite stores are
#' encrypted with. Under the removed file backend it was the password the caller
#' supplied; under `gsm` and `env` it is a stored secret like any other, so call
#' sites reading `keys$billomat[1]` to decrypt base-data/ keep working.
#'
#' Only billomat has one. The sweep of 2026-08-20 also found 9 sites passing
#' `keys$asana[1]`, the key of base-02-asana_auswertung's pipeline output. By
#' 2026-12 all of them were commented out and base-data/Asana/ held only plain
#' files, so `authentication_asana()` stopped asking for that key and
#' `studyflix-legacy-data-key-asana` is retired. Asking for it here is an error,
#' not a read of a secret that may already be gone.
#'
#' @param which "billomat", the only data key left.
#' @return The data key as a character scalar.
#' @noRd
billomatics_legacy_data_key <- function(which) {
  # ---- start ---- #
  if (!identical(which, "billomat")) {
    stop(sprintf("unknown legacy data key: '%s'", which), call. = FALSE)
  }
  # Constructed rather than literal; the full name is
  # studyflix-legacy-data-key-billomat.
  billomatics_secret(paste0("studyflix-legacy-data-key-", which))
}

#' Resolve a service-account JSON document as a string
#'
#' Under `gsm` and `env` the JSON is an ordinary UTF-8 string secret. The removed
#' file backend kept these four as safer::encrypt_file blobs under keys/, which
#' secret_get() never served, so this function used to decrypt them itself;
#' that route went with the file backend.
#'
#' @param name Canonical secret name.
#' @return The service-account JSON as a single character scalar, checked by
#'   billomatics_validate_sa_json().
#' @noRd
billomatics_sa_json <- function(name) {
  # ---- start ---- #
  billomatics_validate_sa_json(billomatics_secret(name), name)
}

#' Check a service-account payload before any client's lexer sees it
#'
#' billomatics_parse_json() exists because jsonlite's lexer error echoes its
#' input verbatim. These four payloads were the one place it was not applied:
#' the raw string went straight to googleAuthR::gar_auth_service() and
#' gargle::credentials_service_account(), which both call jsonlite::fromJSON()
#' on it unguarded. A malformed payload therefore put part of a service-account
#' PRIVATE KEY -- the highest-value secret in the set -- into an unattended
#' FlowForce log.
#'
#' Under `gsm` and `env` alike, whatever the backend holds reaches the lexer
#' directly.
#'
#' @param json The payload.
#' @param name Secret name, for the error message.
#' @return `json` unchanged, once it is known to be a service-account document.
#' @noRd
billomatics_validate_sa_json <- function(json, name) {
  # ---- start ---- #
  parsed <- billomatics_parse_json(json, name)
  if (!identical(parsed$type, "service_account")) {
    stop(sprintf("%s is not a service-account document (type: %s)",
                 name, if (is.null(parsed$type)) "absent" else "unexpected"),
         call. = FALSE)
  }
  json
}

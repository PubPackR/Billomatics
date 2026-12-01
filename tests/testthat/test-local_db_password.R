# The local database password is asked once per R session (shinymanager spec
# docs/specs/2026-11-30-entra-secure-app.md, Q83).

clear_local_db_passwords <- function() {
  rm(list = ls(.local_db_passwords), envir = .local_db_passwords)
}

test_that("only a non-empty character scalar counts as a password", {
  expect_true(local_db_password_given("pw"))
  expect_false(local_db_password_given(NULL))
  expect_false(local_db_password_given(""))
  expect_false(local_db_password_given(NA_character_))
  expect_false(local_db_password_given(c("a", "b")))
  expect_false(local_db_password_given(list("pw")))
})

test_that("the password is asked until one connected, then reused", {
  clear_local_db_passwords()
  on.exit(clear_local_db_passwords(), add = TRUE)
  asked <- 0
  ask <- function(user) { asked <<- asked + 1; "secret" }

  expect_equal(local_db_password("postgres", ask = ask), "secret")
  expect_equal(asked, 1)

  remember_local_db_password("postgres", "secret")
  expect_equal(local_db_password("postgres", ask = ask), "secret")
  expect_equal(local_db_password("postgres", ask = ask), "secret")
  expect_equal(asked, 1)

  # Another local user is asked separately.
  local_db_password("other", ask = ask)
  expect_equal(asked, 2)
})

test_that("an empty password is never remembered", {
  clear_local_db_passwords()
  on.exit(clear_local_db_passwords(), add = TRUE)
  remember_local_db_password("postgres", "")
  remember_local_db_password("postgres", NULL)
  expect_false(exists("postgres", envir = .local_db_passwords, inherits = FALSE))
})

test_that("postgres_connect asks once for several connections without key()", {
  clear_local_db_passwords()
  on.exit(clear_local_db_passwords(), add = TRUE)
  asked <- 0
  used <- character(0)
  local_mocked_bindings(
    ask_local_db_password = function(user) { asked <<- asked + 1; "secret" },
    connect_with_retry = function(postgres_keys, local_pw, ...) {
      used <<- c(used, local_pw)
      list(connection = "con", local_pw = local_pw)
    }
  )

  # NULL and "" are what shinymanager::key() gives in an Entra session.
  suppressMessages({
    postgres_connect(local_pw = NULL, force_interactive = TRUE)
    postgres_connect(local_pw = "", force_interactive = TRUE)
    postgres_connect(force_interactive = TRUE)
  })
  expect_equal(asked, 1)
  expect_equal(used, rep("secret", 3))
})

test_that("a password that connected after a retry replaces the remembered one", {
  clear_local_db_passwords()
  on.exit(clear_local_db_passwords(), add = TRUE)
  remember_local_db_password("postgres", "old")
  local_mocked_bindings(
    ask_local_db_password = function(user) stop("not asked"),
    connect_with_retry = function(postgres_keys, local_pw, ...) {
      list(connection = "con", local_pw = "new")
    }
  )
  suppressMessages(postgres_connect(force_interactive = TRUE))
  expect_equal(local_db_password("postgres", ask = function(user) stop("not asked")), "new")
})

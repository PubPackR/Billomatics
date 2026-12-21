# generate_password, replace_external_ids_with_internal and save_downloadable_excel_2.

test_that("generate_password has one character of each set at every length", {
  sets <- c("[a-z]", "[A-Z]", "[1-9]", "[^a-zA-Z0-9]")
  for (length in c(4, 5, 12)) {
    passwords <- replicate(50, generate_password(length))
    expect_true(all(nchar(passwords) == length))
    for (set in sets) expect_true(all(grepl(set, passwords)), info = paste(length, set))
  }
  expect_error(generate_password(3), "at least 4")
})

test_that("generate_password works for passwords longer than 256 characters", {
  expect_equal(nchar(generate_password(300)), 300)

  # The shuffle draws indices up to the password length, beyond one byte's 256 values
  indices <- secure_random_index(300, 1000)
  expect_true(all(indices >= 1 & indices <= 300))
  expect_true(any(indices > 256))
})

test_that("generate_password does not repeat after set.seed()", {
  set.seed(1)
  first <- generate_password()
  set.seed(1)
  second <- generate_password()

  expect_false(identical(first, second))
})

test_that("replace_external_ids_with_internal works when the input has its own id column", {
  external <- data.frame(id = c(100, 101), item_id = c("x1", "x2"))
  id_map <- data.frame(id = c(1, 2), external_user_id = c("x1", "x2"))

  replaced <- replace_external_ids_with_internal(external, "item_id", id_map, "external_user_id")
  added <- replace_external_ids_with_internal(external, "item_id", id_map, "external_user_id",
                                              new_column_name = "internal_item_id")

  expect_equal(replaced, data.frame(id = c(100, 101), item_id = c(1, 2)))
  expect_equal(added, data.frame(id = c(100, 101), internal_item_id = c(1, 2)))
})

test_that("replace_external_ids_with_internal is unchanged without an id column", {
  external <- data.frame(item_id = c("x1", "x3"), value = 1:2)
  id_map <- data.frame(id = c(1, 2), external_user_id = c("x1", "x2"))

  expect_equal(replace_external_ids_with_internal(external, "item_id", id_map, "external_user_id"),
               data.frame(item_id = c(1, NA), value = 1:2))
})

# R CMD check sets R_ZIPCMD to "zip" (etc/Rcmd_environ). On Windows without Rtools there is no zip,
# and openxlsx2 then fails to save. Rscript and Shiny leave R_ZIPCMD unset, and openxlsx2 uses its
# own fallback, so the tests save a workbook as they do.
local_working_zip <- function(env = parent.frame()) {
  zip_command <- Sys.getenv("R_ZIPCMD")
  if (nzchar(zip_command) && !nzchar(Sys.which(zip_command))) withr::local_envvar(R_ZIPCMD = "", .local_envir = env)
}

test_that("save_downloadable_excel_2 leaves no unencrypted file in the download folder", {
  skip_if_not_installed("openxlsx2")
  local_working_zip()
  folder <- withr::local_tempdir()
  target <- file.path(folder, "report.xlsx")
  quiet_save <- function() suppressMessages(save_downloadable_excel_2(data.frame(a = 1), "pw", "Report", "d", folder))

  mockery::stub(save_downloadable_excel_2, "requireNamespace", function(...) FALSE)
  expect_error(quiet_save(), "msoc")
  expect_false(file.exists(target))

  mockery::stub(save_downloadable_excel_2, "requireNamespace", function(...) TRUE)
  mockery::stub(save_downloadable_excel_2, "msoc::encrypt", function(...) stop("encryption failed"))
  expect_error(quiet_save(), "encryption failed")
  expect_false(file.exists(target))
})

test_that("save_downloadable_excel_2 encrypts into the download folder and removes its temp file", {
  skip_if_not_installed("openxlsx2")
  local_working_zip()
  folder <- withr::local_tempdir()
  plain <- NULL
  mockery::stub(save_downloadable_excel_2, "requireNamespace", function(...) TRUE)
  mockery::stub(save_downloadable_excel_2, "msoc::encrypt", function(infile, outfile, pass) {
    plain <<- infile
    file.copy(infile, outfile)
  })

  path <- suppressMessages(save_downloadable_excel_2(data.frame(a = 1), "pw", "Report", "d", folder))

  expect_equal(path, file.path(folder, "report.xlsx"))
  expect_true(file.exists(path))
  expect_true(file.exists(file.path(folder, "report.yaml")))
  expect_false(dirname(plain) == folder)
  expect_false(file.exists(plain))
})

test_that("replace_internal_ids_with_external keeps its output for the cases that worked before", {
  internal <- data.frame(user_id = c(1, 3, 9), value = 1:3)
  id_map <- data.frame(id = c(1, 2, 3), external_user_id = c("ext_A", "ext_B", "ext_C"))
  same_name_map <- data.frame(id = c(1, 2, 3), user_id = c("ext_A", "ext_B", "ext_C"))
  replace <- function(...) replace_internal_ids_with_external(internal, "user_id", ...)

  expect_equal(replace(id_map, "external_user_id"),
               data.frame(user_id = c("ext_A", "ext_C", NA), value = 1:3))
  expect_equal(replace(same_name_map, "user_id"),
               data.frame(user_id = c("ext_A", "ext_C", NA), value = 1:3))
  expect_equal(replace(id_map, "external_user_id", new_column_name = "new_external_id"),
               data.frame(value = 1:3, new_external_id = c("ext_A", "ext_C", NA)))
  expect_equal(replace(id_map, "external_user_id", new_column_name = "external_user_id"),
               data.frame(value = 1:3, external_user_id = c("ext_A", "ext_C", NA)))
})

test_that("replace_internal_ids_with_external works when the input has a column named like the external ids", {
  internal <- data.frame(lead_id = c(1, 2), crm_lead_id = c("old1", "old2"))
  id_map <- data.frame(id = c(1, 2), crm_lead_id = c("c1", "c2"))

  expect_equal(replace_internal_ids_with_external(internal, "lead_id", id_map, "crm_lead_id"),
               data.frame(lead_id = c("c1", "c2"), crm_lead_id = c("old1", "old2")))
})

# read_most_recent_data() reads the newest file of one type whose name starts with a prefix.
# MSGraph's SharePoint readers call it. Its only coverage used to be the tests of
# aggregate_export_jp5(), which went with that function.

# An empty folder under a temp dir that is removed after the test
local_files_folder <- function(env = parent.frame()) {
  normalizePath(withr::local_tempdir(.local_envir = env), winslash = "/")
}

# An xlsx file with one column "value", modified at time
write_xlsx_at <- function(folder, file_name, value, time) {
  path <- file.path(folder, file_name)
  openxlsx::write.xlsx(data.frame(value = value), path)
  Sys.setFileTime(path, time)
  path
}

test_that("read_most_recent_data reads the newest xlsx file of the prefix", {
  folder <- local_files_folder()
  now <- Sys.time()
  write_xlsx_at(folder, "exportA_20241201.xlsx", "older A", now - 120)
  write_xlsx_at(folder, "exportA_20241202.xlsx", "newer A", now - 60)
  write_xlsx_at(folder, "exportB_20241203.xlsx", "newest, but B", now - 30)
  # A newer file of another type with the same prefix stays out
  writeLines(c("value", "csv"), file.path(folder, "exportA_20241204.csv"))

  utils::capture.output(
    by_prefix <- read_most_recent_data(folder, filetype = "xlsx", name_starts_with = "exportA"),
    any_prefix <- read_most_recent_data(folder, filetype = "xlsx")
  )

  expect_equal(by_prefix$value, "newer A")
  expect_equal(any_prefix$value, "newest, but B")
})

test_that("read_most_recent_data stops when no file matches the prefix", {
  folder <- local_files_folder()
  write_xlsx_at(folder, "exportB_20241203.xlsx", "B", Sys.time())

  # It lists the folder's files, then stops on the missing file type
  expect_error(utils::capture.output(
    read_most_recent_data(folder, filetype = "xlsx", name_starts_with = "exportA")
  ))
})

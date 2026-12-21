# The export folder, under a temp dir that is removed after the test; path is relative to it.
local_export_folder <- function(env = parent.frame(), path = "tmp") {
  base <- normalizePath(withr::local_tempdir(.local_envir = env), winslash = "/")
  tmp_folder <- file.path(base, path)
  dir.create(tmp_folder, recursive = TRUE)
  paste0(tmp_folder, "/")
}

export_rows <- function(position) {
  data.frame(Referenz = "R1", Belegnummer_documentno = "4711", Position = position,
             Auftragsart_order_type = "ZLRA")
}

test_that("aggregate_export_jp5 returns NULL for an empty folder", {
  tmp_folder <- local_export_folder()

  expect_output(result <- aggregate_export_jp5(tmp_folder = tmp_folder), "no files to export to jp5")
  expect_null(result)
})

test_that("aggregate_export_jp5 combines the exports and deletes only them", {
  tmp_folder <- local_export_folder()
  openxlsx::write.xlsx(export_rows(1), file.path(tmp_folder, "exportA_20241201.xlsx"))
  openxlsx::write.xlsx(export_rows(1), file.path(tmp_folder, "exportB_20241202.xlsx"))
  writeLines("keep me", file.path(tmp_folder, "readme.txt"))

  utils::capture.output(result <- aggregate_export_jp5(tmp_folder = tmp_folder))

  expect_equal(nrow(result), 2)
  # The same document number and position from two exports is told apart by a suffix
  expect_setequal(result$Belegnummer_documentno, c("4711", "4711_2"))
  expect_equal(list.files(tmp_folder), "readme.txt")
})

test_that("aggregate_export_jp5 reads the prefix from the file name, whatever the folder's path", {
  # On Ubuntu tempdir() is itself under /tmp/, so the path holds /tmp/ twice; a folder
  # with another name has no /tmp/ at all
  for (path in c("tmp/nested/tmp", "jp5_export")) {
    tmp_folder <- local_export_folder(path = path)
    openxlsx::write.xlsx(export_rows(1), file.path(tmp_folder, "exportA_20241201.xlsx"))

    utils::capture.output(result <- aggregate_export_jp5(tmp_folder = tmp_folder))

    expect_equal(nrow(result), 1, info = path)
    expect_length(list.files(tmp_folder), 0)
  }
})

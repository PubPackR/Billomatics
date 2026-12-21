# save_shiny_data and read_shiny_data, with the app name fixed.

test_that("save_shiny_data saves a file whose name has regex characters where read_shiny_data finds it", {
  folder <- withr::local_tempdir()
  local_mocked_bindings(name_of_app = function() "app")

  save_shiny_data(list(a = 1), "sub/report(1)+v2.RDS", path_to_shiny_files = folder)
  save_shiny_data(list(b = 2), "top.RDS", path_to_shiny_files = folder)

  expect_true(file.exists(file.path(folder, "app", "sub", "report(1)+v2.RDS")))
  expect_equal(read_shiny_data("sub/report(1)+v2.RDS", path_to_shiny_files = folder), list(a = 1))
  expect_equal(read_shiny_data("top.RDS", path_to_shiny_files = folder), list(b = 2))
})

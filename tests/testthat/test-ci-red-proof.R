# TEMPORARY: proves that a failing test turns the R-CMD-check run red.
# Reverted in the next commit; the squash merge of #50 leaves nothing of it.
test_that("a failing test fails the CI run", {
  expect_true(FALSE)
})

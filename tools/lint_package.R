# Lints the package's R/ with the linters of studyflix-apps "Lint folders" and compares the
# counts per rule with tools/lint_exceptions.txt. The lint job of
# .github/workflows/R-CMD-check.yaml runs it on every pull request.
#
# Usage, from the package root:
#   Rscript tools/lint_package.R            check: exit 1 when a count differs from its line
#   Rscript tools/lint_package.R --update   lower the lines to the counts, remove those at 0
#   Rscript tools/lint_package.R --record   write the counts as they are, raising lines too
#
# The rules are those studyflix-apps tools/lint_rules.md sets for the packages: lintr's
# defaults with the agreed changes, the house rules about function code, and S1 (a
# suppression comment that names no rule). tools/house_linters.R is studyflix-apps
# tools/house_linters.R as of commit 7a591bb6489ab80f0b21aef4bf558298da59357f, unchanged.
# Its linters decide by path where a rule applies; under R/ the rules for do/ scripts (H1,
# H20) never fire. A rule changes there first and is copied here.
#
# tools/lint_exceptions.txt holds one line per rule, "<rule> <count>": the violations R/
# had when the check started. A count above its line, or a rule with hits and no line,
# fails: a new violation. Fix it, or mark a reviewed exception on its line with
# "# nolint: <linter>." (with the final period). A count below its line fails too, until
# the line is lowered with --update, so the list only shrinks.
#
# With LINT_CHANGED_FROM set to a commit, a rule whose count rose points at its hits on the
# lines changed since that commit, as GitHub annotations. Without it, or when none of its
# hits is on a changed line, it lists every hit of the rule.
#
# Needs lintr 3.4.0 and xml2. Another lintr counts differently (3.3.0.1 finds more
# indentation hits than 3.4.0), so a local --record with it would write wrong lines.

# ----- Settings -----
## ----- libraries -----
# None attached: lintr and stats are called with ::.

## ----- functions/scripts -----
# The linters of "Lint folders", house_linters() and once_per_file(), from next to this file.
script <- sub("^--file=", "", grep("^--file=", commandArgs(trailingOnly = FALSE), value = TRUE))
source(file.path(dirname(script), "house_linters.R"))

#' The R files under R/ that git tracks
#'
#' @return a character vector of paths relative to the package root
r_files <- function() {
  # ---- start ---- #
  files <- system2("git", c("ls-files", "--", "R"), stdout = TRUE)
  files[grepl("\\.[Rr]$", files)]
}

#' One line of text for the log, without tabs or line breaks
#'
#' @param text a character vector
#' @return text with every run of tabs and line breaks replaced by one space
one_line <- function(text) {
  # ---- start ---- #
  gsub("[\t\r\n]+", " ", text)
}

#' Every hit in the given files: lintr's and S1's
#'
#' @param files paths relative to the package root
#' @param linters the linters of house_linters()
#' @return a data frame with path, line, rule and message, one row per hit
lint_hits <- function(files, linters) {
  # ---- start ---- #
  per_file <- lapply(files, function(path) {
    lints <- once_per_file(lintr::lint(path, linters = linters, parse_settings = FALSE))
    text <- readLines(path, encoding = "UTF-8", warn = FALSE)
    blanket <- which(grepl(BLANKET_R, text, perl = TRUE, useBytes = TRUE))
    data.frame(
      path = rep(path, length(lints) + length(blanket)),
      line = c(vapply(lints, function(l) as.integer(l$line_number), integer(1)), blanket),
      rule = c(vapply(lints, function(l) l$linter, character(1)),
               rep("blanket_suppression", length(blanket))),
      message = c(vapply(lints, function(l) one_line(l$message), character(1)),
                  rep(BLANKET_MESSAGE, length(blanket)))
    )
  })
  do.call(rbind, c(list(EMPTY_HITS), per_file))
}

#' The counts per rule
#'
#' @param hits the data frame of lint_hits()
#' @return an integer vector named by rule, sorted by rule
count_rules <- function(hits) {
  # ---- start ---- #
  counts <- table(hits$rule)
  # A table of no hits has no names, NULL, which order() cannot take: character(0) instead
  counts <- stats::setNames(as.integer(counts), as.character(names(counts)))
  counts[order(names(counts))]
}

#' The exceptions file: its comment lines at the top and its counts
#'
#' Stops on a malformed line or a rule listed twice.
#'
#' @param path the exceptions file
#' @return a list: header, the comment lines before the first rule; counts, an integer
#'   vector named by rule
read_exceptions <- function(path) {
  # ---- start ---- #
  lines <- character()
  if (file.exists(path)) lines <- readLines(path, encoding = "UTF-8", warn = FALSE)
  is_rule <- !grepl("^#", lines) & nzchar(trimws(lines))
  header <- lines[cumsum(is_rule) == 0]
  body <- lines[is_rule]
  bad <- body[!grepl("^[A-Za-z0-9_.]+ [1-9][0-9]*$", body)]
  if (length(bad) > 0) {
    stop(sprintf("%s: malformed line, expected \"<rule> <count>\": %s", path, bad[[1]]))
  }
  rules <- sub(" .*$", "", body)
  if (anyDuplicated(rules) > 0) {
    stop(sprintf("%s: rule listed twice: %s", path, rules[anyDuplicated(rules)]))
  }
  list(header = header, counts = stats::setNames(as.integer(sub("^.* ", "", body)), rules))
}

#' Write the exceptions file, its header kept, one line per rule with a count above 0
#'
#' @param path the exceptions file
#' @param header the comment lines at the top
#' @param counts an integer vector named by rule
#' @return path, invisibly
write_exceptions <- function(path, header, counts) {
  # ---- start ---- #
  counts <- counts[counts > 0]
  counts <- counts[order(names(counts))]
  # Binary mode, so the file keeps LF line endings on Windows too.
  con <- file(path, open = "wb")
  on.exit(close(con), add = TRUE)
  writeLines(c(header, sprintf("%s %d", names(counts), counts)), con, sep = "\n")
  invisible(path)
}

#' The lines changed since a commit, per file under R/
#'
#' @param from a commit, e.g. HEAD^1, the base a pull request's merge commit merged onto
#' @return a list of integer vectors, named by path: the new file's changed lines
changed_lines <- function(from) {
  # ---- start ---- #
  diff <- system2("git", c("diff", "--unified=0", "--no-color", from, "HEAD", "--", "R"),
                  stdout = TRUE)
  changed <- list()
  path <- NA_character_
  for (line in diff) {
    if (startsWith(line, "+++ ")) {
      path <- if (line == "+++ /dev/null") NA_character_ else sub("^\\+\\+\\+ b/", "", line)
    } else if (!is.na(path) && startsWith(line, "@@")) {
      hunk <- regmatches(line, regexec("\\+([0-9]+)(,([0-9]+))?", line))[[1]]
      start <- as.integer(hunk[[2]])
      size <- if (nzchar(hunk[[4]])) as.integer(hunk[[4]]) else 1L
      if (size > 0) changed[[path]] <- c(changed[[path]], seq(start, length.out = size))
    }
  }
  changed
}

#' Print the hits of one rule whose count rose
#'
#' Points at its hits on changed lines as GitHub annotations; lists every hit of the rule
#' when there is no diff to go by or none of them is on a changed line.
#'
#' @param rule_hits the rows of lint_hits() for the rule
#' @param changed the result of changed_lines(), or NULL
#' @return NULL, invisibly
report_rule <- function(rule_hits, changed) {
  # ---- start ---- #
  on_changed <- if (is.null(changed)) {
    rep(FALSE, nrow(rule_hits))
  } else {
    mapply(function(path, line) line %in% changed[[path]], rule_hits$path, rule_hits$line)
  }
  if (any(on_changed)) {
    shown <- rule_hits[on_changed, ]
    # GitHub's annotation syntax; % and line breaks are escaped as it requires.
    escaped <- gsub("%", "%25", shown$message, fixed = TRUE)
    cat(sprintf("::error file=%s,line=%d::%s: %s\n", shown$path, shown$line, shown$rule,
                escaped), sep = "")
  } else {
    cat(sprintf("  %s:%d: %s\n", rule_hits$path, rule_hits$line, rule_hits$message), sep = "")
  }
  invisible(NULL)
}

## ----- constants -----
LINTR_VERSION <- "3.4.0"
EXCEPTIONS_FILE <- "tools/lint_exceptions.txt"

# studyflix-apps tools/check_lint.py, BLANKET_R: "# nolint" or "# nolint start" that names
# no linter, or names one without the final period lintr needs, and so silences every rule
# on its line. "# nolint: x_linter.", "# nolint start: x_linter." and "# nolint end" are
# fine.
BLANKET_R <- "#.*\\bnolint\\b(?!\\s*:\\s*[\\w ,]+\\.|\\s+start\\s*:\\s*[\\w ,]+\\.|\\s+end\\b)"
BLANKET_MESSAGE <- "a suppression that names no rule silences every rule on its line (S1)"

EMPTY_HITS <- data.frame(
  path = character(), line = integer(), rule = character(), message = character()
)

# ----- Start -----
# R's messages in English, whatever the machine's locale: lintr finds a missing final
# newline by the English text of readLines()' warning, so a German R misses them.
invisible(Sys.setLanguage("en"))

if (packageVersion("lintr") != LINTR_VERSION) {
  stop(sprintf("lintr %s is needed, found %s", LINTR_VERSION, packageVersion("lintr")))
}

args <- commandArgs(trailingOnly = TRUE)
run_mode <- if (length(args) == 0) "check" else sub("^--", "", args[[1]])
if (length(args) > 1 || !run_mode %in% c("check", "update", "record")) {
  stop("usage: Rscript tools/lint_package.R [--update | --record]")
}

files <- r_files()
hits <- lint_hits(files, house_linters())
counts <- count_rules(hits)
exceptions <- read_exceptions(EXCEPTIONS_FILE)
listed <- exceptions$counts

if (run_mode == "record") {
  write_exceptions(EXCEPTIONS_FILE, exceptions$header, counts)
  cat(sprintf("Recorded %d hits of %d rules in %s\n", nrow(hits), length(counts),
              EXCEPTIONS_FILE))
  quit(status = 0)
}

if (run_mode == "update") {
  now <- counts[names(listed)]
  now[is.na(now)] <- 0L
  write_exceptions(EXCEPTIONS_FILE, exceptions$header, pmin(listed, now))
  cat(sprintf("Lowered the lines of %s to the counts; none was raised\n", EXCEPTIONS_FILE))
  quit(status = 0)
}

rules <- sort(union(names(counts), names(listed)))
now <- stats::setNames(counts[rules], rules)
now[is.na(now)] <- 0L
allowed <- stats::setNames(listed[rules], rules)
allowed[is.na(allowed)] <- 0L
rose <- rules[now > allowed]
fell <- rules[now < allowed]

changed <- if (nzchar(Sys.getenv("LINT_CHANGED_FROM"))) {
  changed_lines(Sys.getenv("LINT_CHANGED_FROM"))
} else {
  NULL
}

for (rule in rose) {
  way_out <- if (rule == "blanket_suppression") {
    "name the rule it silences: \"# nolint: <linter>.\", with the final period"
  } else {
    sprintf("fix it, or mark a reviewed exception on its line with \"# nolint: %s.\"", rule)
  }
  cat(sprintf("%s: %d hits, %s allows %d. A new violation: %s\n",
              rule, now[[rule]], EXCEPTIONS_FILE, allowed[[rule]], way_out))
  report_rule(hits[hits$rule == rule, ], changed)
}
for (rule in fell) {
  cat(sprintf(paste0("%s: %d hits, %s allows %d. Lower the line: ",
                     "Rscript tools/lint_package.R --update\n"),
              rule, now[[rule]], EXCEPTIONS_FILE, allowed[[rule]]))
}

if (length(rose) + length(fell) > 0) {
  cat("\nThe counts now, in the file's format:\n")
  cat(sprintf("%s %d\n", names(counts), counts), sep = "")
  quit(status = 1)
}

cat(sprintf("Lint: %d hits in %d files under R/, each rule within its line in %s\n",
            nrow(hits), length(files), EXCEPTIONS_FILE))

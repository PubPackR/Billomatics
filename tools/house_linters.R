# The lintr linters of "Lint folders": lintr's defaults with the agreed changes, plus the
# automatic house rules of tools/lint_rules.md as custom linters. Each linter's name is its
# rule id in tools/lint_exceptions.txt.
#
# Loaded by tools/lint_files.R; every custom linter is tested in tools/test_house_linters.R.
# Needs lintr (>= 3.2) and xml2. Paths decide where a rule applies, so a file is linted under
# its path in the repository (base-apps/<folder>/do/... or .../func/...).

# ---- where a rule applies ----

#' The path with forward slashes
#'
#' @param filename a file path
#' @return the path with every backslash replaced by a slash
normalised_path <- function(filename) {
  # ---- start ---- #
  gsub("\\\\", "/", filename)
}

#' Whether a file is a script directly in do/
#'
#' @param filename a file path
#' @return TRUE for do/<name>.R
is_do_script <- function(filename) {
  # ---- start ---- #
  grepl("(^|/)do/[^/]+\\.[Rr]$", normalised_path(filename))
}

#' Whether a file is a FlowForce entry point, do/main*.R
#'
#' @param filename a file path
#' @return TRUE for do/main*.R
is_main_script <- function(filename) {
  # ---- start ---- #
  grepl("(^|/)do/main[^/]*\\.[Rr]$", normalised_path(filename))
}

#' Whether a file holds functions: under func/, or under a package's R/
#'
#' @param filename a file path
#' @return TRUE for func/... and R/...
is_func_file <- function(filename) {
  # ---- start ---- #
  grepl("(^|/)(func|R)/", normalised_path(filename))
}

# ---- helpers ----

# Tokens that start a function definition: function(x) and \(x).
FUNCTION_TOKENS <- "FUNCTION or OP-LAMBDA"

# The header blocks of the tmp_full_header snippet, in order (H1). Case-insensitive, except
# Start: the tmp_function marker `# ---- start ---- #` above a function is not the script's
# Start line.
HEADER_MARKERS <- c(
  "# ----- Description -----" = "(?i)^#\\s*-+\\s*Description\\b",
  "# ----- Settings -----" = "(?i)^#\\s*-+\\s*Settings\\b",
  "## ----- libraries -----" = "(?i)^##\\s*-+\\s*libraries\\s*-",
  "## ----- functions/scripts -----" = "(?i)^##\\s*-+\\s*functions/scripts\\s*-",
  "## ----- constants -----" = "(?i)^##\\s*-+\\s*constants\\s*-",
  "## ----- data -----" = "(?i)^##\\s*-+\\s*data\\s*-",
  "# ----- Start -----" = "^#\\s*-+\\s*Start\\b"
)

#' A lint on one line of a file, for the file-level linters
#'
#' @param source_expression lintr's file-level source expression
#' @param line_number the line to report
#' @param message the lint message
#' @return a lintr Lint
line_lint <- function(source_expression, line_number, message) {
  # ---- start ---- #
  lines <- unname(source_expression$file_lines)
  lintr::Lint(
    filename = source_expression$filename,
    line_number = line_number,
    column_number = 1L,
    type = "warning",
    message = message,
    line = if (length(lines) >= line_number) lines[[line_number]] else "",
    ranges = list(c(1L, 1L))
  )
}

#' A list of xml2 nodes as a nodeset, for lintr::xml_nodes_to_lints()
#'
#' @param nodes a list of xml_node
#' @return an xml_nodeset
as_nodeset <- function(nodes) {
  # ---- start ---- #
  structure(unname(nodes), class = "xml_nodeset")
}

#' The first line matching each header marker, NA when absent
#'
#' @param lines the file's lines
#' @return an integer vector named like HEADER_MARKERS
header_marker_lines <- function(lines) {
  # ---- start ---- #
  vapply(HEADER_MARKERS, function(pattern) {
    hit <- grep(pattern, lines, perl = TRUE)
    if (length(hit)) hit[[1]] else NA_integer_
  }, integer(1))
}

#' The stages of every dbplyr pipeline that still runs in the database
#'
#' Follows each pipe (%>% or |>) that starts with a tbl() call, up to the first stage that
#' collects: collect(), pull(), as_tibble() or as.data.frame(). Approximate: a lazy table
#' kept in a variable and piped later is not followed.
#'
#' @param xml the parsed expression
#' @return a list of expr nodes, one per lazy stage
lazy_stages <- function(xml) {
  # ---- start ---- #
  collecting <- c("collect", "pull", "as_tibble", "as.data.frame")
  starts <- xml2::xml_find_all(xml, "//expr[expr[1]/SYMBOL_FUNCTION_CALL[text() = 'tbl']]")
  stages <- list()
  for (node in starts) {
    repeat {
      parent <- xml2::xml_parent(node)
      if (xml2::xml_name(parent) != "expr") break
      operator <- xml2::xml_find_first(parent, "./SPECIAL[text() = '%>%'] | ./PIPE")
      lhs <- xml2::xml_find_first(parent, "./expr[1]")
      if (inherits(operator, "xml_missing") || xml2::xml_path(lhs) != xml2::xml_path(node)) break
      stage <- xml2::xml_find_first(parent, "./expr[2]")
      verb <- xml2::xml_text(xml2::xml_find_first(stage, "./expr[1]/SYMBOL_FUNCTION_CALL"))
      if (!is.na(verb) && verb %in% collecting) break
      stages <- c(stages, list(stage))
      node <- parent
    }
  }
  stages
}

#' Whether a node sits inside one of the given stages
#'
#' @param node an xml node
#' @param stages a list of expr nodes
#' @return TRUE when node is one of them or below one
inside_any <- function(node, stages) {
  # ---- start ---- #
  path <- xml2::xml_path(node)
  any(vapply(stages, function(stage) {
    stage_path <- xml2::xml_path(stage)
    path == stage_path || startsWith(path, paste0(stage_path, "/"))
  }, logical(1)))
}

# The values a silent error handler returns (H21), matched on the code without whitespace:
# NULL, NA, FALSE, "", and an empty list, tibble or data frame, also one with typed empty
# columns such as tibble(id = integer()).
EMPTY_COLUMN <- "[A-Za-z_.][A-Za-z0-9_.]*=(integer|character|numeric|double|logical|list)\\(\\)"
SILENT_VALUE <- paste0(
  "(NULL|NA(_[a-z]+_)?|FALSE|\"\"|''|list\\(\\)",
  "|((tibble|dplyr)::)?tibble\\((", EMPTY_COLUMN, ",?)*\\)",
  "|data\\.frame\\((", EMPTY_COLUMN, ",?)*\\))"
)

#' Whether an error handler only returns an empty value or nothing
#'
#' @param handler the expr node of the handler's function definition
#' @return TRUE when the handler's body is empty or one value of SILENT_VALUE
is_silent_handler <- function(handler) {
  # ---- start ---- #
  body <- xml2::xml_find_first(handler, "./expr[last()]")
  if (inherits(body, "xml_missing")) return(FALSE)
  statements <- if (length(xml2::xml_find_all(body, "./OP-LEFT-BRACE"))) {
    xml2::xml_find_all(body, "./expr | ./equal_assign | ./expr_or_assign_or_help")
  } else {
    list(body)
  }
  if (length(statements) == 0) return(TRUE)
  if (length(statements) > 1) return(FALSE)
  text <- gsub("\\s", "", xml2::xml_text(statements[[1]]))
  grepl(sprintf("^(%1$s|invisible\\((%1$s)?\\)|return\\((%1$s)?\\))$", SILENT_VALUE), text)
}

# ---- the house linters ----

#' H1: a do/ script carries the full header, its blocks in order
#'
#' @return a file-level lintr linter
script_header_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    if (!is_do_script(source_expression$filename)) return(list())
    found <- header_marker_lines(unname(source_expression$file_lines))
    lints <- lapply(names(found)[is.na(found)], function(marker) {
      line_lint(source_expression, 1L, sprintf("The header lacks `%s` (H1).", marker))
    })
    present <- found[!is.na(found)]
    out_of_order <- which(diff(present) < 0)
    if (length(out_of_order)) {
      marker <- names(present)[out_of_order[[1]] + 1]
      lints <- c(lints, list(line_lint(
        source_expression, present[[marker]],
        sprintf("`%s` is out of order in the header (H1).", marker)
      )))
    }
    lints
  }, linter_level = "file")
}

#' H2: no placeholder Authors@R or Date line from the header snippet
#'
#' @return a file-level lintr linter
header_placeholder_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    lines <- unname(source_expression$file_lines)
    hits <- grep(
      "^#\\s*(Authors@R:\\s*author|Date:\\s*year\\s*/\\s*month)\\s*$",
      lines, ignore.case = TRUE, perl = TRUE
    )
    lapply(hits, function(line_number) {
      line_lint(source_expression, line_number,
                "A placeholder from the header snippet: fill it in or remove the line (H2).")
    })
  }, linter_level = "file")
}

#' H3: library() and require() only at the top: never inside a function, and in a do/
#' script above `# ----- Start -----`
#'
#' @return a file-level lintr linter
library_placement_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    xml <- source_expression$full_xml_parsed_content
    if (is.null(xml)) return(list())
    calls <- xml2::xml_find_all(
      xml, "//SYMBOL_FUNCTION_CALL[text() = 'library' or text() = 'require']"
    )
    start_line <- NA_integer_
    if (is_do_script(source_expression$filename)) {
      start_line <- header_marker_lines(unname(source_expression$file_lines))[["# ----- Start -----"]]
    }
    lints <- list()
    for (call in calls) {
      line_number <- as.integer(xml2::xml_attr(call, "line1"))
      in_function <- length(xml2::xml_find_all(call, sprintf("ancestor::expr[%s]", FUNCTION_TOKENS)))
      if (in_function) {
        lints <- c(lints, list(line_lint(source_expression, line_number,
          "library() or require() inside a function: load packages at the top (H3).")))
      } else if (!is.na(start_line) && line_number > start_line) {
        lints <- c(lints, list(line_lint(source_expression, line_number,
          "library() or require() below `# ----- Start -----`: move it under `## ----- libraries -----` (H3).")))
      }
    }
    lints
  }, linter_level = "file")
}

#' H6: tbl() takes I("schema.table"), not a bare string
#'
#' @return an expression-level lintr linter
tbl_without_i_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    xml <- source_expression$xml_parsed_content
    if (is.null(xml)) return(list())
    nodes <- xml2::xml_find_all(
      xml, "//expr[expr[1]/SYMBOL_FUNCTION_CALL[text() = 'tbl'] and expr[3][STR_CONST]]"
    )
    lintr::xml_nodes_to_lints(nodes, source_expression,
      lint_message = "tbl() with a bare string: wrap the table in I(\"schema.table\") (H6).",
      type = "warning")
  }, linter_level = "expression")
}

#' Whether a function hands the connection it opens back to its caller
#'
#' True when the call that opens it is the function's last statement, or is assigned to a
#' variable that the last statement returns (`con`, `return(con)`, `invisible(con)`).
#'
#' @param call the SYMBOL_FUNCTION_CALL node of postgres_connect
#' @param fun the expr node of the enclosing function definition
#' @return TRUE when the function returns the connection
returns_connection <- function(call, fun) {
  # ---- start ---- #
  body <- xml2::xml_find_first(fun, "./expr[last()]")
  statements <- if (length(xml2::xml_find_all(body, "./OP-LEFT-BRACE"))) {
    xml2::xml_find_all(body, "./expr | ./equal_assign | ./expr_or_assign_or_help")
  } else {
    list(body)
  }
  if (!length(statements)) return(FALSE)
  last <- statements[[length(statements)]]
  if (startsWith(xml2::xml_path(call), paste0(xml2::xml_path(last), "/"))) return(TRUE)
  statement <- xml2::xml_find_first(call, paste0(
    "ancestor::*[(self::expr or self::equal_assign) and (LEFT_ASSIGN or EQ_ASSIGN)][1]"
  ))
  if (inherits(statement, "xml_missing")) return(FALSE)
  variable <- xml2::xml_text(xml2::xml_find_first(statement, "./expr[1]/SYMBOL"))
  returned <- gsub("\\s", "", xml2::xml_text(last))
  !is.na(variable) && returned %in% c(variable, sprintf("%s(%s)", c("return", "invisible"), variable))
}

#' H7: a function that calls postgres_connect() closes the pool with on.exit()
#'
#' A top-level on.exit() does nothing under Rscript, so scripts are not checked; nor is a
#' function that returns the connection to its caller.
#'
#' @return a file-level lintr linter
pool_close_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    xml <- source_expression$full_xml_parsed_content
    if (is.null(xml)) return(list())
    calls <- xml2::xml_find_all(xml, "//SYMBOL_FUNCTION_CALL[text() = 'postgres_connect']")
    lints <- list()
    for (call in calls) {
      fun <- xml2::xml_find_first(call, sprintf("ancestor::expr[%s][1]", FUNCTION_TOKENS))
      if (inherits(fun, "xml_missing")) next
      if (returns_connection(call, fun)) next
      closes <- xml2::xml_find_first(fun, paste0(
        ".//SYMBOL_FUNCTION_CALL[text() = 'on.exit']/parent::expr/parent::expr",
        "[.//SYMBOL_FUNCTION_CALL[text() = 'poolClose']]"
      ))
      if (inherits(closes, "xml_missing")) {
        lints <- c(lints, list(line_lint(source_expression, as.integer(xml2::xml_attr(call, "line1")),
          "postgres_connect() in a function without on.exit(pool::poolClose(con), add = TRUE) (H7).")))
      }
    }
    lints
  }, linter_level = "file")
}

#' H11: a roxygen block above every top-level function in func/
#'
#' @return a file-level lintr linter
roxygen_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    if (!is_func_file(source_expression$filename)) return(list())
    xml <- source_expression$full_xml_parsed_content
    if (is.null(xml)) return(list())
    lines <- unname(source_expression$file_lines)
    definitions <- xml2::xml_find_all(xml, sprintf(
      "/exprlist/*[(LEFT_ASSIGN or EQ_ASSIGN) and expr[last()][%s]]", FUNCTION_TOKENS
    ))
    lints <- list()
    for (definition in definitions) {
      line_number <- as.integer(xml2::xml_attr(definition, "line1"))
      above <- if (line_number > 1) lines[seq_len(line_number - 1)] else character(0)
      # Blank lines and plain comments (such as "# ---- start ---- #") between the block
      # and the function do not detach the block in roxygen2.
      above <- above[nzchar(trimws(above)) & !grepl("^\\s*#($|[^'])", above)]
      if (!length(above) || !grepl("^\\s*#'", above[[length(above)]])) {
        lints <- c(lints, list(line_lint(source_expression, line_number,
          "A top-level function without a roxygen block (#') above it (H11).")))
      }
    }
    lints
  }, linter_level = "file")
}

#' H15: no credential written into code
#'
#' A non-empty string assigned to, or passed as, a name that ends in password, passwd, pwd,
#' secret, token or api key. A Secret Manager id ("studyflix-...") names a secret without
#' holding it, so it is not counted.
#'
#' @return an expression-level lintr linter
credentials_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    xml <- source_expression$xml_parsed_content
    if (is.null(xml)) return(list())
    names <- xml2::xml_find_all(xml, paste(
      "//SYMBOL_SUB",
      "//*[LEFT_ASSIGN or EQ_ASSIGN]/expr[1]/SYMBOL",
      sep = " | "
    ))
    pattern <- "(password|passwd|pwd|secret|token|api_?key|apikey)$"
    names <- names[grepl(pattern, xml2::xml_text(names), ignore.case = TRUE)]
    values <- lapply(names, function(name) {
      if (xml2::xml_name(name) == "SYMBOL_SUB") {
        xml2::xml_find_first(name, "following-sibling::expr[1]/STR_CONST")
      } else {
        xml2::xml_find_first(name, "parent::expr/following-sibling::expr[1]/STR_CONST")
      }
    })
    nodes <- Filter(function(value) {
      if (inherits(value, "xml_missing")) return(FALSE)
      text <- xml2::xml_text(value)
      nchar(text) > 2 && !grepl("^[\"']studyflix-[a-z0-9-]+[\"']$", text)
    }, values)
    lintr::xml_nodes_to_lints(as_nodeset(nodes), source_expression,
      lint_message = "A string literal as a credential: read it through authentication_process() (H15).",
      type = "warning")
  }, linter_level = "expression")
}

#' H16: as.Date() names tz, unless it parses a string literal or a constant
#'
#' A constant is NA, NA_character_ and the like, or character(): an empty Date column has
#' no day to shift. Nor with format, tryFormats or origin: those parse a string or count
#' days from a number, and no date-time is involved. Not inside a dbplyr pipeline before
#' collect(): there as.Date() becomes CAST(x AS DATE), and dbplyr refuses a tz argument.
#' Approximate as lazy_stages() is: a lazy table kept in a variable is not followed.
#'
#' @return an expression-level lintr linter
as_date_tz_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    xml <- source_expression$xml_parsed_content
    if (is.null(xml)) return(list())
    nodes <- xml2::xml_find_all(xml, paste0(
      "//expr[expr[1]/SYMBOL_FUNCTION_CALL[text() = 'as.Date']",
      " and not(SYMBOL_SUB[text() = 'tz' or text() = 'format' or text() = 'tryFormats'",
      " or text() = 'origin'])",
      " and not(expr[2][STR_CONST or NUM_CONST])",
      " and not(expr[2]/expr[1]/SYMBOL_FUNCTION_CALL[text() = 'character'])]"
    ))
    stages <- lazy_stages(xml)
    nodes <- as_nodeset(Filter(function(node) !inside_any(node, stages), nodes))
    lintr::xml_nodes_to_lints(nodes, source_expression,
      lint_message = "as.Date() without tz: on a date-time it takes the UTC day (H16).",
      type = "warning")
  }, linter_level = "expression")
}

# The stringr functions dbplyr 2.6.0 (the version in r-runtime) translates correctly for
# Postgres (H17). Tested with dbplyr::translate_sql() on simulate_postgres(). Others fail to
# translate (str_extract, str_count, str_pad, str_split, str_glue, ...) or are wrong on some
# input: str_ends(x, fixed("W")) becomes a POSITION() test that is false for "WAW", and
# str_starts() fails on a regex. A few more translate (str_flatten) but are not on this
# tested list, and are flagged all the same. The pattern modifiers are checked apart
# (PATTERN_MODIFIERS). Re-test both when r-runtime moves to another dbplyr.
STRINGR_TRANSLATED <- c(
  "str_detect", "str_like", "str_ilike", "str_replace", "str_replace_all",
  "str_remove", "str_remove_all", "str_c", "str_to_lower", "str_to_upper",
  "str_to_title", "str_trim", "str_squish", "str_sub", "str_length"
)

# stringr's pattern modifiers, which dbplyr 2.6.0 gets right in one place only:
# str_detect(x, fixed(".")) becomes POSITION('.' in x) > 0. Elsewhere fixed() is dropped and
# its pattern sent as a regex, so str_replace_all(x, fixed("."), "") deletes every character;
# regex(), coll() and boundary() go to Postgres as functions it does not have.
PATTERN_MODIFIERS <- c("fixed", "regex", "coll", "boundary")

#' H17: in a dbplyr pipeline before collect(), only the stringr functions that dbplyr
#' translates correctly for Postgres, and fixed() only inside str_detect()
#'
#' Approximate: follows the pipe that starts with a tbl() call, up to the first collect(),
#' pull(), as_tibble() or as.data.frame().
#'
#' @return an expression-level lintr linter
stringr_in_dbplyr_linter <- function() {
  # ---- start ---- #
  allowed <- paste(sprintf("text() = '%s'", STRINGR_TRANSLATED), collapse = " or ")
  modifiers <- paste(sprintf("text() = '%s'", PATTERN_MODIFIERS), collapse = " or ")
  # The SYMBOL_FUNCTION_CALL of fixed() sits in the name expr of the fixed(...) call, whose
  # parent is the call it is an argument of. A modifier in a call flagged already (str_ends)
  # is not flagged again.
  in_str_detect <- "../../parent::expr[expr[1]/SYMBOL_FUNCTION_CALL[text() = 'str_detect']]"
  in_flagged <- sprintf(
    "../../parent::expr[expr[1]/SYMBOL_FUNCTION_CALL[starts-with(text(), 'str_') and not(%s)]]",
    allowed
  )
  lintr::Linter(function(source_expression) {
    xml <- source_expression$xml_parsed_content
    if (is.null(xml)) return(list())
    functions <- list()
    modified <- list()
    for (stage in lazy_stages(xml)) {
      functions <- c(functions, as.list(xml2::xml_find_all(stage, sprintf(
        ".//SYMBOL_FUNCTION_CALL[starts-with(text(), 'str_') and not(%s)]", allowed
      ))))
      modified <- c(modified, as.list(xml2::xml_find_all(stage, sprintf(
        ".//SYMBOL_FUNCTION_CALL[(%s) and not(text() = 'fixed' and %s) and not(%s)]",
        modifiers, in_str_detect, in_flagged
      ))))
    }
    c(
      lintr::xml_nodes_to_lints(as_nodeset(functions), source_expression,
        lint_message = paste(
          "A stringr function dbplyr does not translate correctly for Postgres:",
          "use LIKE in filter(), or collect() first (H17)."
        ),
        type = "warning"),
      lintr::xml_nodes_to_lints(as_nodeset(modified), source_expression,
        lint_message = paste(
          "dbplyr drops or mistranslates fixed(), regex(), coll() and boundary(), except",
          "str_detect(x, fixed(...)): use LIKE in filter(), or collect() first (H17)."
        ),
        type = "warning")
    )
  }, linter_level = "expression")
}

#' H20: a FlowForce entry point do/main*.R uses log4r
#'
#' @return a file-level lintr linter
log4r_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    if (!is_main_script(source_expression$filename)) return(list())
    xml <- source_expression$full_xml_parsed_content
    if (is.null(xml)) return(list())
    uses <- xml2::xml_find_all(xml, paste0(
      "//SYMBOL_PACKAGE[text() = 'log4r'] | //SYMBOL[text() = 'log4r']",
      " | //STR_CONST[text() = '\"log4r\"' or text() = \"'log4r'\"]"
    ))
    if (length(uses)) return(list())
    list(line_lint(source_expression, 1L, "A FlowForce entry point without log4r (H20)."))
  }, linter_level = "file")
}

#' H21: no error handler that only returns an empty value (SILENT_VALUE) or nothing
#'
#' @return an expression-level lintr linter
silent_error_handler_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    xml <- source_expression$xml_parsed_content
    if (is.null(xml)) return(list())
    handlers <- xml2::xml_find_all(xml, sprintf(paste0(
      "//expr[expr[1]/SYMBOL_FUNCTION_CALL[text() = 'tryCatch']]",
      "/SYMBOL_SUB[text() = 'error']/following-sibling::expr[1][%s]"
    ), FUNCTION_TOKENS))
    silent <- handlers[vapply(handlers, is_silent_handler, logical(1))]
    lintr::xml_nodes_to_lints(silent, source_expression,
      lint_message = paste(
        "An error handler that only returns an empty value or nothing:",
        "log it, or let it fail (H21)."
      ),
      type = "warning")
  }, linter_level = "expression")
}

#' H24: no rm(list = ls()) at the top of a file in func/, where sourcing it deletes the
#' sourcing script's variables
#'
#' Inside a function, or with ls() of another environment, it clears only that.
#'
#' @return an expression-level lintr linter
rm_all_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    if (!is_func_file(source_expression$filename)) return(list())
    xml <- source_expression$xml_parsed_content
    if (is.null(xml)) return(list())
    nodes <- xml2::xml_find_all(xml, sprintf(paste0(
      "//expr[expr[1]/SYMBOL_FUNCTION_CALL[text() = 'rm']",
      " and not(SYMBOL_SUB[text() = 'envir'])",
      " and SYMBOL_SUB[text() = 'list']/following-sibling::expr[1]",
      "[expr[1]/SYMBOL_FUNCTION_CALL[text() = 'ls'] and count(expr) = 1]",
      " and not(ancestor::expr[%s])]"
    ), FUNCTION_TOKENS))
    lintr::xml_nodes_to_lints(nodes, source_expression,
      lint_message = "rm(list = ls()) in func/ deletes the variables of the script that sources it (H24).",
      type = "warning")
  }, linter_level = "expression")
}

#' H30: no on.exit() outside a function
#'
#' At the top level of a script, on.exit() never runs under Rscript, neither at the end nor
#' on an error, and under source() it runs right after its own line: a pool "closed" there is
#' closed at once, or never (F1).
#'
#' @return an expression-level lintr linter
on_exit_outside_function_linter <- function() {
  # ---- start ---- #
  lintr::Linter(function(source_expression) {
    xml <- source_expression$xml_parsed_content
    if (is.null(xml)) return(list())
    nodes <- xml2::xml_find_all(xml, sprintf(paste0(
      "//expr[expr[1]/SYMBOL_FUNCTION_CALL[text() = 'on.exit']",
      " and not(ancestor::expr[%s])]"
    ), FUNCTION_TOKENS))
    lintr::xml_nodes_to_lints(nodes, source_expression,
      lint_message = paste(
        "on.exit() outside a function never runs under Rscript, and runs at once under",
        "source(): close the pool at the end of the script instead (H30)."
      ),
      type = "warning")
  }, linter_level = "expression")
}

# ---- the whole set ----

# The linters counted once per file, not once per hit. pipe_consistency_linter with
# pipe = "auto" flags every pipe of a file that mixes %>% and |>, so any new pipe in such a
# file would raise the count, also one written the house way.
ONCE_PER_FILE <- "pipe_consistency_linter"

#' A file's lints with at most one lint per linter of ONCE_PER_FILE, the first
#'
#' @param lints the lints of one file, from lintr::lint()
#' @return a list of lints
once_per_file <- function(lints) {
  # ---- start ---- #
  linters <- vapply(lints, function(l) l$linter, character(1))
  unclass(lints)[!(linters %in% ONCE_PER_FILE & duplicated(linters))]
}

#' Every linter of "Lint folders", named by rule id
#'
#' @return a named list of lintr linters
house_linters <- function() {
  # ---- start ---- #
  defaults <- lintr::linters_with_defaults(
    object_usage_linter = NULL,
    return_linter = NULL,
    object_name_linter = NULL,
    object_length_linter = NULL,
    commented_code_linter = NULL,
    pipe_consistency_linter = lintr::pipe_consistency_linter(pipe = "auto"),
    line_length_linter = lintr::line_length_linter(120L)
  )
  house <- list(
    script_header_linter = script_header_linter(),
    header_placeholder_linter = header_placeholder_linter(),
    library_placement_linter = library_placement_linter(),
    in_schema_linter = lintr::undesirable_function_linter(
      fun = c(in_schema = "use I(\"schema.table\") (H5)"), symbol_is_undesirable = FALSE
    ),
    tbl_without_i_linter = tbl_without_i_linter(),
    pool_close_linter = pool_close_linter(),
    superassignment_linter = lintr::undesirable_operator_linter(
      op = c("<<-" = "it overwrites a variable outside the function (H9)", "->>" = "(H9)")
    ),
    roxygen_linter = roxygen_linter(),
    credentials_linter = credentials_linter(),
    as_date_tz_linter = as_date_tz_linter(),
    stringr_in_dbplyr_linter = stringr_in_dbplyr_linter(),
    log4r_linter = log4r_linter(),
    silent_error_handler_linter = silent_error_handler_linter(),
    readline_linter = lintr::undesirable_function_linter(
      fun = c(readline = "a job runs unattended (H22)"), symbol_is_undesirable = FALSE
    ),
    setwd_linter = lintr::undesirable_function_linter(
      fun = c(setwd = "run-image sets the working directory (H23)"), symbol_is_undesirable = FALSE
    ),
    rm_all_linter = rm_all_linter(),
    on_exit_outside_function_linter = on_exit_outside_function_linter()
  )
  c(defaults, house)
}

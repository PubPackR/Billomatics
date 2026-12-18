# Metabase-API: gemeinsame Zugriffsfunktionen fuer alle Vorhaben, die Metabase
# lesen oder schreiben (SQL-Chatbot-Kontext, Question-Versionierung/CI).
# Auth laeuft ueber authentication_process("metabase", ...) in
# R/general_authentication.R. Diese Datei ist die EINZIGE Stelle mit
# Metabase-HTTP-Logik.

#' Nicht-deterministische Card-Felder
#'
#' Felder, die sich bei jeder Ausfuehrung aendern und deshalb aus exportierten
#' Card-Definitionen entfernt werden, damit Git-Diffs nur echte Aenderungen an
#' Query und Visualisierung zeigen.
#'
#' @export
METABASE_DYNAMIC_FIELDS <- c(
  "updated_at", "created_at", "last_query_start",
  "query_average_duration", "creator_id", "creator",
  "actor_id", "moderation_reviews", "can_write"
)

#' Card-Definition von nicht-deterministischen Feldern bereinigen
#'
#' @param card Liste mit der Card-Definition (Antwort von \code{metabase_get_card}).
#' @param dynamic_fields Character-Vektor der zu entfernenden Feldnamen.
#' @return Liste ohne die dynamischen Felder.
#' @export
metabase_sanitize_card <- function(card, dynamic_fields = METABASE_DYNAMIC_FIELDS) {
  if (!is.list(card)) {
    stop("card muss eine Liste sein.", call. = FALSE)
  }
  if (length(card) > 0 && is.null(names(card))) {
    stop("card muss eine benannte Liste sein.", call. = FALSE)
  }
  card[!names(card) %in% dynamic_fields]
}

#' Metabase-API-Request ausfuehren
#'
#' Duenner Wrapper um httr2 mit Retry bei transienten Fehlern (429/5xx) und
#' klaren Fehlermeldungen. Der API-Key wird NIE in eine Fehlermeldung
#' uebernommen.
#'
#' @param method HTTP-Methode, z.B. "GET" oder "PUT".
#' @param path Character-Vektor der Pfadsegmente, z.B. c("api", "card", "42").
#' @param api_key Metabase-API-Key (Header X-API-Key).
#' @param base_url Basis-URL der Metabase-Instanz.
#' @param query Optionale Named List mit Query-Parametern.
#' @param body Optionaler Request-Body (wird als JSON gesendet).
#' @param max_retries Maximale Wiederholungen bei transienten Fehlern.
#' @param timeout_s Timeout in Sekunden PRO VERSUCH (nicht ueber alle
#'   Versuche hinweg). \code{httr2::req_retry()} legt zusaetzlich vor jedem
#'   Wiederholungsversuch \code{i} (i = 1, 2, ...) eine randomisierte
#'   Exponential-Backoff-Pause von bis zu \code{min(2^i, 60)} Sekunden ein.
#'   Die maximal moegliche Gesamtwartezeit ist daher NICHT nur
#'   \code{timeout_s * (max_retries + 1)}, sondern dieser Wert PLUS die Summe
#'   dieser Backoff-Pausen. Bei den Defaults (\code{timeout_s = 30},
#'   \code{max_retries = 3}) sind das im schlechtesten Fall rund 120 s reine
#'   Timeouts plus bis zu ca. 14 s Backoff (2 + 4 + 8 s), also insgesamt bis
#'   zu ca. 134 s (~2,3 Minuten). Die 60-Sekunden-Deckelung pro Backoff-Pause
#'   greift erst bei deutlich hoeheren \code{max_retries} (ab \code{2^i > 60},
#'   also ab dem 6./7. Wiederholungsversuch) und spielt bei den Defaults noch
#'   keine Rolle. Wer eine enge Obergrenze fuer die Gesamtwartezeit braucht,
#'   sollte sowohl \code{timeout_s} als auch \code{max_retries} senken;
#'   \code{max_retries = 0} entfernt den Backoff vollstaendig (nur ein
#'   einziger Versuch, keine Wiederholung).
#' @param unix_socket_path Optional path of a Unix socket to reach Metabase
#'   through instead of the network: in a job container that run-image starts
#'   with \code{--metabase}, \code{Sys.getenv("METABASE_SOCKET")}. The socket
#'   carries plain HTTP, so \code{base_url} must then be an \code{http://} URL
#'   such as \code{"http://localhost"}. \code{NULL} (the default) connects to
#'   \code{base_url} as before.
#' @return Geparste JSON-Antwort als Liste.
#' @keywords internal
metabase_request <- function(method, path, api_key, base_url,
                             query = NULL, body = NULL, max_retries = 3,
                             timeout_s = 30, unix_socket_path = NULL) {

  if (is.null(api_key) || length(api_key) == 0 || !nzchar(api_key[1])) {
    stop("Metabase-API-Key fehlt oder ist leer.", call. = FALSE)
  }
  if (is.null(base_url) || length(base_url) == 0 || !nzchar(base_url[1])) {
    stop("Metabase-Base-URL fehlt oder ist leer.", call. = FALSE)
  }
  if (is.null(path) || length(path) == 0) {
    stop("Metabase-API-Pfad fehlt oder ist leer.", call. = FALSE)
  }
  if (is.null(timeout_s) || length(timeout_s) == 0 || anyNA(timeout_s) ||
        !is.numeric(timeout_s) || timeout_s[1] <= 0) {
    stop("Metabase-Timeout (timeout_s) muss eine positive Zahl sein.", call. = FALSE)
  }
  # Checked here, because curl would only say "Couldn't connect" for a missing
  # socket and fail the TLS handshake for https through a plain-HTTP socket.
  if (!is.null(unix_socket_path)) {
    if (!is.character(unix_socket_path) || length(unix_socket_path) != 1 ||
          is.na(unix_socket_path) || !nzchar(unix_socket_path)) {
      stop("Metabase-API: unix_socket_path must be one non-empty path. In a job ",
           "container it comes from METABASE_SOCKET, which run-image sets only ",
           "with --metabase.", call. = FALSE)
    }
    # file.exists() expands "~", curl does not: both get the same path.
    unix_socket_path <- path.expand(unix_socket_path)
    # No dir.exists() here: on Unix R tests (st_mode & S_IFDIR) > 0 instead of
    # S_ISDIR (src/main/platform.c), and S_IFSOCK carries the S_IFDIR bit, so R
    # reports every socket as a directory. A directory at the path now reaches
    # curl, which answers "Couldn't connect".
    if (!file.exists(unix_socket_path)) {
      stop("Metabase-API: there is no socket at ", unix_socket_path,
           ". Was the job started with run-image --metabase?", call. = FALSE)
    }
    if (!is.character(base_url) || !isTRUE(startsWith(tolower(base_url[1]), "http://"))) {
      stop("Metabase-API: through a Unix socket, base_url must be an http:// URL ",
           "such as http://localhost, because the socket carries plain HTTP. ",
           "Got: ", base_url[1], call. = FALSE)
    }
  }

  req <- httr2::request(base_url)
  req <- do.call(httr2::req_url_path_append, c(list(req), as.list(path)))
  req <- httr2::req_headers_redacted(req, "X-API-Key" = api_key[1])
  req <- httr2::req_method(req, method)
  req <- httr2::req_timeout(req, timeout_s[1])
  if (!is.null(unix_socket_path)) {
    req <- httr2::req_options(req, unix_socket_path = unix_socket_path)
  }

  if (!is.null(query)) {
    req <- do.call(httr2::req_url_query, c(list(req), query, list(.multi = "explode")))
  }
  if (!is.null(body)) {
    req <- httr2::req_body_json(req, body)
  }

  req <- httr2::req_error(req, is_error = function(resp) FALSE)
  req <- httr2::req_retry(
    req,
    max_tries    = max_retries + 1,
    is_transient = function(resp) httr2::resp_status(resp) %in% c(429L, 500L, 502L, 503L, 504L)
  )

  resp   <- httr2::req_perform(req)
  status <- httr2::resp_status(resp)
  route  <- paste0("/", paste(path, collapse = "/"))

  if (status %in% c(401L, 403L)) {
    # Read only to quote it in the error below; a body that cannot be read is left out
    body_text <- tryCatch(httr2::resp_body_string(resp),
                          error = function(e) NULL) # nolint: silent_error_handler_linter.
    detail <- if (!is.null(body_text) && nzchar(body_text)) {
      paste0(" Antwort: ", substr(body_text, 1, 500))
    } else {
      ""
    }
    stop("Metabase-API: Authentifizierung fehlgeschlagen (HTTP ", status,
         ") fuer ", route, ". Bitte den Metabase-API-Key und dessen ",
         "Berechtigungen pruefen - und pruefen, ob die Antwort ueberhaupt von ",
         "Metabase stammt.", detail, call. = FALSE)
  }
  if (status >= 400L) {
    # Read only to quote it in the error below; a body that cannot be read is left out
    body_text <- tryCatch(
      httr2::resp_body_string(resp),
      error = function(e) NULL # nolint: silent_error_handler_linter.
    )
    detail <- if (!is.null(body_text) && nzchar(body_text)) {
      paste0(" Antwort: ", substr(body_text, 1, 500))
    } else {
      ""
    }
    stop("Metabase-API: Anfrage fehlgeschlagen (HTTP ", status, ") fuer ",
         route, ".", detail, call. = FALSE)
  }

  httr2::resp_body_json(resp)
}

#' Alle sichtbaren Metabase-Collections lesen
#'
#' Liefert die Collections, die der verwendete API-Key sehen darf. Der Umfang
#' wird ueber die Berechtigungen des Keys gesteuert, nicht ueber eine Whitelist.
#'
#' @param api_key Metabase-API-Key.
#' @param base_url Basis-URL der Metabase-Instanz.
#' @param timeout_s Timeout in Sekunden PRO VERSUCH (nicht ueber alle Versuche
#'   hinweg). \code{httr2::req_retry()} legt zusaetzlich vor jedem
#'   Wiederholungsversuch eine randomisierte Exponential-Backoff-Pause ein, so
#'   dass die maximale Gesamtwartezeit NICHT nur
#'   \code{timeout_s * (max_retries + 1)} ist, sondern dieser Wert plus die
#'   Summe der Backoff-Pausen. Bei den Defaults (\code{timeout_s = 30},
#'   \code{max_retries = 3}) sind das im schlechtesten Fall bis zu ca. 134 s
#'   (~2,3 Minuten) statt der reinen 120 s Timeout-Summe (siehe
#'   \code{\link{metabase_request}} fuer die genaue Herleitung). Fuer eine
#'   enge Obergrenze sowohl \code{timeout_s} als auch \code{max_retries}
#'   senken; \code{max_retries = 0} entfernt den Backoff vollstaendig.
#' @param max_retries Maximale Anzahl zusaetzlicher Versuche bei transienten
#'   Fehlern (429/5xx), nach dem ersten Versuch.
#' @inheritParams metabase_request
#' @return Liste der Collections.
#' @export
metabase_get_collections <- function(api_key,
                                     base_url = "https://metabase.studyflix.info",
                                     timeout_s = 30, max_retries = 3,
                                     unix_socket_path = NULL) {
  metabase_request("GET", c("api", "collection"), api_key, base_url,
                   timeout_s = timeout_s, max_retries = max_retries,
                   unix_socket_path = unix_socket_path)
}

#' Inhalte einer Collection lesen
#'
#' @param collection_id ID der Collection.
#' @param api_key Metabase-API-Key.
#' @param base_url Basis-URL der Metabase-Instanz.
#' @param models Optionaler Filter, z.B. "card" oder "dataset".
#' @param timeout_s Timeout in Sekunden PRO VERSUCH (nicht ueber alle Versuche
#'   hinweg). \code{httr2::req_retry()} legt zusaetzlich vor jedem
#'   Wiederholungsversuch eine randomisierte Exponential-Backoff-Pause ein, so
#'   dass die maximale Gesamtwartezeit NICHT nur
#'   \code{timeout_s * (max_retries + 1)} ist, sondern dieser Wert plus die
#'   Summe der Backoff-Pausen. Bei den Defaults (\code{timeout_s = 30},
#'   \code{max_retries = 3}) sind das im schlechtesten Fall bis zu ca. 134 s
#'   (~2,3 Minuten) statt der reinen 120 s Timeout-Summe (siehe
#'   \code{\link{metabase_request}} fuer die genaue Herleitung). Fuer eine
#'   enge Obergrenze sowohl \code{timeout_s} als auch \code{max_retries}
#'   senken; \code{max_retries = 0} entfernt den Backoff vollstaendig.
#' @param max_retries Maximale Anzahl zusaetzlicher Versuche bei transienten
#'   Fehlern (429/5xx), nach dem ersten Versuch.
#' @return Paging-Envelope als Liste (\code{$data}, \code{$total}, \code{$models},
#'   \code{$limit}, \code{$offset}). Die eigentlichen Items liegen unter
#'   \code{$data}; \code{$total} nennt die Gesamtzahl (inkl. ggf. nicht
#'   zurueckgegebener Items).
#' @inheritParams metabase_request
#' @export
metabase_get_collection_items <- function(collection_id, api_key,
                                          base_url = "https://metabase.studyflix.info",
                                          models = NULL,
                                          timeout_s = 30, max_retries = 3,
                                          unix_socket_path = NULL) {
  query <- if (is.null(models)) NULL else list(models = models)
  metabase_request("GET", c("api", "collection", as.character(collection_id), "items"),
                   api_key, base_url, query = query,
                   timeout_s = timeout_s, max_retries = max_retries,
                   unix_socket_path = unix_socket_path)
}

#' Uebersicht aller Cards lesen
#'
#' @param api_key Metabase-API-Key.
#' @param base_url Basis-URL der Metabase-Instanz.
#' @param timeout_s Timeout in Sekunden PRO VERSUCH (nicht ueber alle Versuche
#'   hinweg). \code{httr2::req_retry()} legt zusaetzlich vor jedem
#'   Wiederholungsversuch eine randomisierte Exponential-Backoff-Pause ein, so
#'   dass die maximale Gesamtwartezeit NICHT nur
#'   \code{timeout_s * (max_retries + 1)} ist, sondern dieser Wert plus die
#'   Summe der Backoff-Pausen. Bei den Defaults (\code{timeout_s = 30},
#'   \code{max_retries = 3}) sind das im schlechtesten Fall bis zu ca. 134 s
#'   (~2,3 Minuten) statt der reinen 120 s Timeout-Summe (siehe
#'   \code{\link{metabase_request}} fuer die genaue Herleitung). Fuer eine
#'   enge Obergrenze sowohl \code{timeout_s} als auch \code{max_retries}
#'   senken; \code{max_retries = 0} entfernt den Backoff vollstaendig.
#' @param max_retries Maximale Anzahl zusaetzlicher Versuche bei transienten
#'   Fehlern (429/5xx), nach dem ersten Versuch.
#' @inheritParams metabase_request
#' @return Liste der Cards.
#' @export
metabase_get_cards <- function(api_key,
                               base_url = "https://metabase.studyflix.info",
                               timeout_s = 30, max_retries = 3,
                               unix_socket_path = NULL) {
  metabase_request("GET", c("api", "card"), api_key, base_url,
                   timeout_s = timeout_s, max_retries = max_retries,
                   unix_socket_path = unix_socket_path)
}

#' Vollstaendige Definition einer Card lesen
#'
#' @param card_id ID der Card.
#' @param api_key Metabase-API-Key.
#' @param base_url Basis-URL der Metabase-Instanz.
#' @param timeout_s Timeout in Sekunden PRO VERSUCH (nicht ueber alle Versuche
#'   hinweg). \code{httr2::req_retry()} legt zusaetzlich vor jedem
#'   Wiederholungsversuch eine randomisierte Exponential-Backoff-Pause ein, so
#'   dass die maximale Gesamtwartezeit NICHT nur
#'   \code{timeout_s * (max_retries + 1)} ist, sondern dieser Wert plus die
#'   Summe der Backoff-Pausen. Bei den Defaults (\code{timeout_s = 30},
#'   \code{max_retries = 3}) sind das im schlechtesten Fall bis zu ca. 134 s
#'   (~2,3 Minuten) statt der reinen 120 s Timeout-Summe (siehe
#'   \code{\link{metabase_request}} fuer die genaue Herleitung). Fuer eine
#'   enge Obergrenze sowohl \code{timeout_s} als auch \code{max_retries}
#'   senken; \code{max_retries = 0} entfernt den Backoff vollstaendig.
#' @param max_retries Maximale Anzahl zusaetzlicher Versuche bei transienten
#'   Fehlern (429/5xx), nach dem ersten Versuch.
#' @inheritParams metabase_request
#' @return Liste mit der Card-Definition inklusive dataset_query.
#' @export
metabase_get_card <- function(card_id, api_key,
                              base_url = "https://metabase.studyflix.info",
                              timeout_s = 30, max_retries = 3,
                              unix_socket_path = NULL) {
  metabase_request("GET", c("api", "card", as.character(card_id)), api_key, base_url,
                   timeout_s = timeout_s, max_retries = max_retries,
                   unix_socket_path = unix_socket_path)
}

#' Tabellen-Metadaten lesen
#'
#' Wird gebraucht, um in GUI-Fragen (MBQL) die numerische source-table-ID in
#' einen lesbaren Tabellennamen aufzuloesen.
#'
#' @param api_key Metabase-API-Key.
#' @param base_url Basis-URL der Metabase-Instanz.
#' @param timeout_s Timeout in Sekunden PRO VERSUCH (nicht ueber alle Versuche
#'   hinweg). \code{httr2::req_retry()} legt zusaetzlich vor jedem
#'   Wiederholungsversuch eine randomisierte Exponential-Backoff-Pause ein, so
#'   dass die maximale Gesamtwartezeit NICHT nur
#'   \code{timeout_s * (max_retries + 1)} ist, sondern dieser Wert plus die
#'   Summe der Backoff-Pausen. Bei den Defaults (\code{timeout_s = 30},
#'   \code{max_retries = 3}) sind das im schlechtesten Fall bis zu ca. 134 s
#'   (~2,3 Minuten) statt der reinen 120 s Timeout-Summe (siehe
#'   \code{\link{metabase_request}} fuer die genaue Herleitung). Fuer eine
#'   enge Obergrenze sowohl \code{timeout_s} als auch \code{max_retries}
#'   senken; \code{max_retries = 0} entfernt den Backoff vollstaendig.
#' @param max_retries Maximale Anzahl zusaetzlicher Versuche bei transienten
#'   Fehlern (429/5xx), nach dem ersten Versuch.
#' @inheritParams metabase_request
#' @return Liste der Tabellen.
#' @export
metabase_get_tables <- function(api_key,
                                base_url = "https://metabase.studyflix.info",
                                timeout_s = 30, max_retries = 3,
                                unix_socket_path = NULL) {
  metabase_request("GET", c("api", "table"), api_key, base_url,
                   timeout_s = timeout_s, max_retries = max_retries,
                   unix_socket_path = unix_socket_path)
}

#' Card aktualisieren
#'
#' Fuehrt ein PUT auf die Card aus. Das Update ist last-write-wins: es gibt
#' keine Konflikterkennung gegenueber zwischenzeitlichen Aenderungen anderer
#' Nutzer:innen. Der Aufrufer ist dafuer verantwortlich, in \code{body} nur
#' die tatsaechlich zu schreibenden Felder zu uebergeben, da alle
#' mitgesendeten Felder ohne Rueckfrage uebernommen werden.
#'
#' @param card_id ID der Card.
#' @param body Liste mit den zu setzenden Feldern.
#' @param api_key Metabase-API-Key.
#' @param base_url Basis-URL der Metabase-Instanz.
#' @param timeout_s Timeout in Sekunden PRO VERSUCH (nicht ueber alle Versuche
#'   hinweg). \code{httr2::req_retry()} legt zusaetzlich vor jedem
#'   Wiederholungsversuch eine randomisierte Exponential-Backoff-Pause ein, so
#'   dass die maximale Gesamtwartezeit NICHT nur
#'   \code{timeout_s * (max_retries + 1)} ist, sondern dieser Wert plus die
#'   Summe der Backoff-Pausen. Bei den Defaults (\code{timeout_s = 30},
#'   \code{max_retries = 3}) sind das im schlechtesten Fall bis zu ca. 134 s
#'   (~2,3 Minuten) statt der reinen 120 s Timeout-Summe (siehe
#'   \code{\link{metabase_request}} fuer die genaue Herleitung). Fuer eine
#'   enge Obergrenze sowohl \code{timeout_s} als auch \code{max_retries}
#'   senken; \code{max_retries = 0} entfernt den Backoff vollstaendig.
#' @param max_retries Maximale Anzahl zusaetzlicher Versuche bei transienten
#'   Fehlern (429/5xx), nach dem ersten Versuch.
#' @inheritParams metabase_request
#' @return Liste mit der aktualisierten Card.
#' @export
metabase_update_card <- function(card_id, body, api_key,
                                 base_url = "https://metabase.studyflix.info",
                                 timeout_s = 30, max_retries = 3,
                                 unix_socket_path = NULL) {
  metabase_request("PUT", c("api", "card", as.character(card_id)),
                   api_key, base_url, body = body,
                   timeout_s = timeout_s, max_retries = max_retries,
                   unix_socket_path = unix_socket_path)
}

#' Eine MBQL-Abfrage von Metabase nach SQL kompilieren lassen
#'
#' Metabase kann eine im grafischen Editor gebaute Frage serverseitig in die
#' SQL uebersetzen, die es selbst ausfuehren wuerde. Damit lassen sich auch
#' GUI-Fragen als SQL-Vorbild verwenden, statt sie als "ohne SQL" fuehren zu
#' muessen.
#'
#' Fragen mit Parametern oder Template-Tags koennen fehlschlagen; der Aufrufer
#' entscheidet, ob das ein Abbruch ist.
#'
#' @param dataset_query Die Query-Definition der Card, so wie Metabase sie in
#'   \code{card$dataset_query} liefert (Liste, kein JSON-String).
#' @param api_key Metabase-API-Key.
#' @param base_url Basis-URL der Metabase-Instanz.
#' @param timeout_s Timeout in Sekunden PRO VERSUCH.
#' @param max_retries Maximale Anzahl zusaetzlicher Versuche bei transienten
#'   Fehlern (429/5xx), nach dem ersten Versuch.
#' @return Character-Skalar mit der kompilierten SQL. Bricht mit \code{stop()}
#'   ab, wenn das Feld \code{query} in der Antwort fehlt, leer ist oder kein
#'   Text ist (z.B. eine verschachtelte Liste durch eine API-Aenderung) -
#'   damit im Fehlerfall sauber abgebrochen wird, statt still etwas Falsches
#'   als SQL zurueckzugeben.
#' @inheritParams metabase_request
#' @export
metabase_compile_query <- function(dataset_query, api_key,
                                   base_url = "https://metabase.studyflix.info",
                                   timeout_s = 30, max_retries = 3,
                                   unix_socket_path = NULL) {
  res <- metabase_request("POST", c("api", "dataset", "native"),
                          api_key, base_url, body = dataset_query,
                          timeout_s = timeout_s, max_retries = max_retries,
                          unix_socket_path = unix_socket_path)

  sql <- res[["query"]]
  if (is.null(sql) || length(sql) == 0) {
    stop("Metabase-API: Antwort auf /api/dataset/native enthaelt kein Feld 'query'.",
         call. = FALSE)
  }
  # Erst auf den Typ pruefen, dann erst umwandeln: as.character() wuerde aus
  # z.B. einer verschachtelten Liste (durch eine API-Aenderung) still
  # irgendeinen Text machen und den als SQL zurueckgeben. Die Meldung nennt
  # nur den Typ, nicht den Wert - der koennte beliebig gross sein.
  if (!is.character(sql)) {
    stop("Metabase-API: Feld 'query' in der Antwort auf /api/dataset/native ist kein Text, ",
         "sondern vom Typ '", class(sql)[1], "'.", call. = FALSE)
  }
  if (!nzchar(sql[1])) {
    stop("Metabase-API: Antwort auf /api/dataset/native enthaelt kein Feld 'query'.",
         call. = FALSE)
  }
  sql[1]
}

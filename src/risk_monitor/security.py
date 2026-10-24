import re
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

SENSITIVE_PARAM_NAMES = frozenset({
    "api-key",
    "api_key",
    "apikey",
    "key",
    "token",
    "access_token",
    "auth",
    "secret",
})

SENSITIVE_HEADER_NAMES = frozenset({
    "x-api-key",
    "api-key",
    "authorization",
    "proxy-authorization",
    "x-auth-token",
    "cookie",
})

_QUERY_SECRET_RE = re.compile(
    r"([?&](?:api[-_]?key|apikey|key|token|access_token|auth|secret)=)([^&\s'\"<>]+)",
    re.IGNORECASE,
)

_HEADER_SECRET_RE = re.compile(
    r"((?:x-api-key|api-key|authorization)\s*[:=]\s*['\"]?)([^'\"\s,;}]+)",
    re.IGNORECASE,
)


def sanitize_url(url: str) -> str:
    """Mask sensitive query parameters in a URL while preserving structure.

    Never modifies raw response payloads.
    """
    if not url or not isinstance(url, str):
        return ""
    try:
        parts = urlsplit(url)
        if not parts.query:
            return _QUERY_SECRET_RE.sub(r"\1[REDACTED]", url)
        qsl = parse_qsl(parts.query, keep_blank_values=True)
        sanitized_qsl = []
        for k, v in qsl:
            if k.lower() in SENSITIVE_PARAM_NAMES:
                sanitized_qsl.append((k, "[REDACTED]"))
            else:
                sanitized_qsl.append((k, v))
        # Rebuild query without percent-encoding [REDACTED]
        query_str = "&".join(
            f"{k}=[REDACTED]" if v == "[REDACTED]" else urlencode([(k, v)])
            for k, v in sanitized_qsl
        )
        return urlunsplit((parts.scheme, parts.netloc, parts.path, query_str, parts.fragment))
    except Exception:
        return _QUERY_SECRET_RE.sub(r"\1[REDACTED]", url)


def sanitize_headers(headers: dict | None) -> dict:
    """Return a copy of HTTP headers with sensitive values replaced by [REDACTED]."""
    if not headers:
        return {}
    out = {}
    for k, v in headers.items():
        if str(k).lower() in SENSITIVE_HEADER_NAMES:
            out[k] = "[REDACTED]"
        else:
            out[k] = v
    return out


def sanitize_text(text: str, secrets: list[str] | None = None) -> str:
    """Mask secrets in URLs, headers, reprs, and exception messages.

    IMPORTANT: Do NOT call this on raw response payloads (raw['payload']),
    which must remain untouched for replay reproducibility.
    """
    if not text or not isinstance(text, str):
        return ""
    result = _QUERY_SECRET_RE.sub(r"\1[REDACTED]", text)
    result = _HEADER_SECRET_RE.sub(r"\1[REDACTED]", result)
    if secrets:
        for s in secrets:
            if s and isinstance(s, str) and len(s) >= 4:
                result = result.replace(s, "[REDACTED]")
    return result

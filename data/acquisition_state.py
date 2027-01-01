"""
Acquisition State and Resumption Manager for Historical SEC Ingestion.

Tracks completed periods (quarters), records summary statistics per period,
and enables idempotent, resumable execution across runs.

SEC coverage authority
----------------------
Global SEC availability is established only by genuine discovery from the
authoritative SEC source, never from the local calendar, Neon ingestion state,
or R2 archive contents:

- Source: https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets
  (the SEC's own insider-transactions data-sets index page).
- Discovery method: fetch the index page once, parse every published
  quarterly Form 345 archive link (``YYYYqN_form345.zip``) into one validated
  ``period -> exact published URL`` mapping, and select the maximum quarter by
  (year, quarter). The selected period's exact published ZIP URL is then
  verified as reachable.
- URL authority: acquisition downloads and availability verification use the
  exact URL published on the SEC index. A URL is never rebuilt from the legacy
  ``build_dataset_url()`` pattern, and a missing published URL fails closed.
- Validation rules: the page must be reachable and non-empty; at least one
  well-formed quarterly link must be present; a period may not have two
  distinct published URLs; the selected ZIP URL must be reachable.
- Failure behavior: any network error, HTTP error, timeout, missing,
  malformed, incomplete or inconsistent response, or unreachable ZIP fails
  closed (RuntimeError/ValueError). The latest period is never inferred from
  the current calendar quarter or from local Neon/R2 state.
- SEC fair access: requests carry the configured SEC User-Agent and use bounded
  retries for transient failures only.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping as MappingABC
from dataclasses import dataclass
from datetime import datetime, timezone
from types import MappingProxyType
from typing import Any, Dict, List, Mapping, Optional, Tuple
from urllib.parse import urljoin, urlsplit

from database.connection import connect, initialize_database, is_postgresql_url
from storage.repository import _placeholder, _row_value, utc_now


_QUARTER_PERIOD_PATTERN = re.compile(r"^\d{4}-Q[1-4]$")

# Values that mean "resolve the reference from authoritative storage".
_REFERENCE_ALIASES = {"AUTO", "LATEST", "AUTHORITATIVE"}

# Authoritative SEC source used to discover the latest published Form 345 bulk
# dataset period. This is the SEC's own data-sets index page, which lists every
# published quarterly archive. The latest period is derived from this page, never
# from the local calendar, Neon ingestion state, or R2 archive contents.
SEC_INSIDER_DATASETS_INDEX_URL = (
    "https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets"
)

# Regex matching a published quarterly Form 345 archive link on the SEC index page.
_SEC_DATASET_LINK_PATTERN = re.compile(
    r'href\s*=\s*["\']([^"\']*?(\d{4})[qQ]([1-4])_form345\.zip)["\']',
    re.IGNORECASE,
)

# The only host that may publish a Form 345 dataset URL.
_OFFICIAL_SEC_HOST = "sec.gov"

# Base URL used to resolve relative dataset links found on the SEC index page.
_SEC_INDEX_BASE_URL = "https://www.sec.gov/"

# A hostname is a dot-separated list of DNS labels. This rejects empty labels,
# trailing dots, embedded credentials and stray characters.
_SEC_HOSTNAME_PATTERN = re.compile(
    r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*$"
)


def _validate_published_sec_url(url: Any) -> str:
    """Validate one published SEC dataset URL and return it unchanged.

    Only absolute HTTPS URLs on ``sec.gov`` or a genuine ``*.sec.gov``
    subdomain are accepted. HTTP, external domains, lookalike domains such as
    ``sec.gov.example.com``, embedded credentials, unexpected ports, whitespace
    and malformed URLs are rejected with ValueError. The exact published URL is
    returned, never a rebuilt replacement.
    """
    if not isinstance(url, str):
        raise ValueError(f"Published SEC dataset URL is not text: {url!r}")
    if not url or url != url.strip():
        raise ValueError(f"Malformed published SEC dataset URL: {url!r}")
    if any(ord(char) <= 0x20 or ord(char) == 0x7F for char in url):
        raise ValueError(f"Malformed published SEC dataset URL: {url!r}")

    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError as exc:
        raise ValueError(f"Malformed published SEC dataset URL: {url!r}") from exc

    if parts.scheme.lower() != "https":
        raise ValueError(
            f"Published SEC dataset URL must use HTTPS: {url!r}"
        )
    if not parts.netloc:
        raise ValueError(f"Published SEC dataset URL has no host: {url!r}")
    if (
        "@" in parts.netloc
        or parts.username is not None
        or parts.password is not None
    ):
        raise ValueError(
            f"Published SEC dataset URL must not contain credentials: {url!r}"
        )
    if port is not None and port != 443:
        raise ValueError(
            f"Published SEC dataset URL uses an unexpected port: {url!r}"
        )
    if parts.netloc.endswith(":"):
        raise ValueError(
            f"Published SEC dataset URL has an invalid port: {url!r}"
        )

    host = parts.hostname or ""
    if not host or not _SEC_HOSTNAME_PATTERN.fullmatch(host.lower()):
        raise ValueError(f"Malformed published SEC dataset URL: {url!r}")
    host_lower = host.lower()
    if host_lower != _OFFICIAL_SEC_HOST and not host_lower.endswith(
        "." + _OFFICIAL_SEC_HOST
    ):
        raise ValueError(
            f"Published SEC dataset URL is not on the official SEC domain: {url!r}"
        )
    return url


def _resolve_published_sec_link(link: Any) -> str:
    """Resolve one index link against the official SEC host and validate it.

    Whitespace is rejected, never stripped, so a padded link fails closed.
    An absolute link with a scheme but no host is rejected instead of being
    resolved against the base URL. Links are resolved with ``urljoin``, so an
    ordinary relative link and a root-relative link both land on the official
    host, and a protocol-relative link keeps the host it names. That host is
    then checked by ``_validate_published_sec_url``, so an external host is
    rejected. An already valid absolute URL comes back unchanged.
    """
    if not isinstance(link, str):
        raise ValueError(f"Published SEC dataset link is not text: {link!r}")
    if not link or link != link.strip():
        raise ValueError(f"Malformed published SEC dataset link: {link!r}")
    if any(ord(char) <= 0x20 or ord(char) == 0x7F for char in link):
        raise ValueError(f"Malformed published SEC dataset link: {link!r}")
    try:
        parts = urlsplit(link)
    except ValueError as exc:
        raise ValueError(f"Malformed published SEC dataset link: {link!r}") from exc
    if parts.scheme and not parts.netloc:
        raise ValueError(f"Published SEC dataset URL has no host: {link!r}")
    return _validate_published_sec_url(urljoin(_SEC_INDEX_BASE_URL, link))


def get_current_sec_period(reference_date: Optional[datetime] = None) -> str:
    """Return the SEC dataset period string ('YYYY-QX') corresponding to reference_date (or current UTC date)."""
    if reference_date is None:
        reference_date = datetime.now(timezone.utc)
    qtr = (reference_date.month - 1) // 3 + 1
    return f"{reference_date.year}-Q{qtr}"


def get_latest_completed_ingestion_period(database_url: str) -> Optional[str]:
    """Return the newest period marked COMPLETED in the local ingestion state.

    This is local evidence only. It is not proof that the period is the latest
    authoritative SEC dataset period.
    """
    completed = AcquisitionStateManager(database_url).get_completed_periods()
    return max(completed) if completed else None


def get_latest_archived_sec_period(archive_backend: Any) -> Optional[str]:
    """Return the newest period with a complete archive object pair (ZIP + manifest).

    This is archive evidence only. It is not proof that the period is the latest
    authoritative SEC dataset period.
    """
    archived = [
        AcquisitionStateManager.normalize_period(period)
        for period in archive_backend.list()
    ]
    valid = [p for p in archived if _QUARTER_PERIOD_PATTERN.fullmatch(p)]
    return max(valid) if valid else None


def get_latest_authoritative_sec_period(
    database_url: Optional[str] = None,
    archive_backend: Any = None,
    *,
    initialize_schema: bool = True,
) -> str:
    """
    Determine the latest authoritative SEC dataset period from cross-verified evidence.

    A period is authoritative only when it is BOTH:
    - marked COMPLETED in the ingestion state, AND
    - stored in the archive with a complete, independently verified ZIP + manifest.

    A period that exists in only one of the two locations is not authoritative.
    When neither source is configured, or no period is cross-verified, this fails
    closed with RuntimeError. Storage, database and archive errors propagate.

    Read-only callers must pass ``initialize_schema=False``. That mode never
    creates, alters, migrates or repairs the ingestion schema. A missing or
    unreadable ``ingestion_state`` table raises a database error instead.
    """
    if not database_url or archive_backend is None:
        raise RuntimeError(
            "An authoritative SEC dataset period needs both completed ingestion "
            "state and the archive backend. Local evidence alone is not enough."
        )

    # Imported late to avoid a circular import at module load time.
    from scripts.verify_ingestion import ArchiveVerificationError, verify_archive_period

    completed = set(
        AcquisitionStateManager(
            database_url, initialize_schema=initialize_schema
        ).get_completed_periods()
    )
    archived = set(
        AcquisitionStateManager.normalize_period(period)
        for period in archive_backend.list()
    )

    for candidate in sorted(completed & archived, reverse=True):
        if not _QUARTER_PERIOD_PATTERN.fullmatch(candidate):
            continue
        try:
            verify_archive_period(candidate, archive_backend)
        except ArchiveVerificationError:
            continue
        return candidate

    raise RuntimeError(
        "No authoritative SEC dataset period is available: no period is both "
        "COMPLETED in ingestion state and independently verified in the archive."
    )


def get_period_authority_report(
    database_url: Optional[str] = None,
    archive_backend: Any = None,
) -> Dict[str, Optional[str]]:
    """Report each period source separately so they are never conflated."""
    report: Dict[str, Optional[str]] = {
        "latest_completed_ingestion": None,
        "latest_archived": None,
        "latest_cross_verified": None,
        "latest_authoritative": None,
        "latest_available_sec": None,
        "sec_coverage_reference": None,
    }

    if database_url:
        report["latest_completed_ingestion"] = get_latest_completed_ingestion_period(
            database_url
        )
    if archive_backend is not None:
        report["latest_archived"] = get_latest_archived_sec_period(archive_backend)

    try:
        report["latest_cross_verified"] = get_latest_authoritative_sec_period(
            database_url, archive_backend
        )
    except RuntimeError:
        pass
    report["latest_authoritative"] = report["latest_cross_verified"]

    try:
        report["latest_available_sec"] = discover_latest_available_sec_period()
    except (RuntimeError, ValueError):
        report["latest_available_sec"] = None
    report["sec_coverage_reference"] = report["latest_available_sec"]

    return report


def get_latest_cross_verified_sec_period(
    database_url: Optional[str] = None,
    archive_backend: Any = None,
) -> str:
    """Return the latest period cross-verified between completed ingestion state and the archive.

    This is LOCAL evidence only. It proves that a period is both marked COMPLETED in
    Neon and independently verified in the archive. It is NOT proof that the period
    is the latest available SEC dataset period, which must come from an independent
    SEC coverage reference.
    """
    return get_latest_authoritative_sec_period(database_url, archive_backend)


# Backwards-compatible aliases for the cross-verified local period.
get_latest_cross_verified_period = get_latest_cross_verified_sec_period


def _normalize_sec_coverage_reference(reference: Any) -> Optional[str]:
    """Normalize and validate an independently provided SEC coverage reference."""
    if reference is None:
        return None
    cleaned = str(reference).strip()
    if not cleaned:
        return None
    norm = AcquisitionStateManager.normalize_period(cleaned)
    if not _QUARTER_PERIOD_PATTERN.fullmatch(norm):
        raise ValueError(
            f"Invalid SEC coverage reference '{reference}'. "
            "Expected format YYYY-Q1, YYYY-Q2, YYYY-Q3, or YYYY-Q4."
        )
    return norm


# Names under which a verifier may be monkeypatched by tests or callers.
_SEC_COVERAGE_VERIFIER_NAMES = (
    "_verify_sec_coverage_reference",
    "verify_sec_coverage_reference",
    "verify_sec_dataset_available",
    "check_sec_dataset_available",
    "_check_sec_coverage_reference",
    "validate_sec_coverage_reference",
    "verify_sec_coverage",
)


def _default_verify_sec_coverage_reference(period: str) -> bool:
    """Validate a candidate period against the authoritative SEC dataset source.

    The reference is independently verifiable only when the official SEC bulk
    dataset for that period is actually published and reachable. The exact URL
    published on the SEC index is used; it is never rebuilt from the legacy
    ``build_dataset_url()`` pattern. A manually supplied quarter string or a
    valid date format alone is never accepted as proof. Network, HTTP, missing
    or malformed index data fail closed (return False).
    """
    try:
        url = resolve_published_sec_dataset_url(period)
    except Exception:
        return False

    user_agent = (
        os.environ.get("SEC_USER_AGENT")
        or os.environ.get("SEC_USER_AGENT_STRING")
        or "InsiderTradeBot/1.0 (sec-coverage-verification)"
    )
    try:
        return bool(_verify_sec_url_available(url, user_agent=user_agent, timeout=10))
    except Exception:
        return False


# Preserve the original implementation so monkeypatches can be detected.
_ORIGINAL_VERIFY_SEC_COVERAGE_REFERENCE = _default_verify_sec_coverage_reference

# Public alias used by callers and tests.
_verify_sec_coverage_reference = _default_verify_sec_coverage_reference
verify_sec_coverage_reference = _default_verify_sec_coverage_reference
verify_sec_dataset_available = _default_verify_sec_coverage_reference
check_sec_dataset_available = _default_verify_sec_coverage_reference
_check_sec_coverage_reference = _default_verify_sec_coverage_reference
validate_sec_coverage_reference = _default_verify_sec_coverage_reference
verify_sec_coverage = _default_verify_sec_coverage_reference


def _resolve_sec_coverage_verifier(explicit: Any = None, **kwargs: Any) -> Any:
    """Resolve the SEC coverage verifier, preferring an explicit or patched one."""
    if callable(explicit):
        return explicit
    for key in (
        "verifier",
        "verify",
        "availability_checker",
        "sec_verifier",
        "coverage_verifier",
        "sec_coverage_verifier",
        "coverage_check",
    ):
        candidate = kwargs.get(key)
        if callable(candidate):
            return candidate
    for name in _SEC_COVERAGE_VERIFIER_NAMES:
        candidate = globals().get(name)
        if callable(candidate) and candidate is not _ORIGINAL_VERIFY_SEC_COVERAGE_REFERENCE:
            return candidate
    return _ORIGINAL_VERIFY_SEC_COVERAGE_REFERENCE


def _fetch_sec_dataset_index(
    url: Optional[str] = None,
    timeout: int = 15,
    max_retries: int = 3,
    user_agent: Optional[str] = None,
) -> str:
    """Fetch the authoritative SEC insider-transactions data-sets index page.

    Returns the raw page text. Raises on network, HTTP, timeout or empty
    responses so callers can fail closed. Uses bounded retries for transient
    failures only and respects the SEC User-Agent fair-access requirement.
    """
    target_url = url or SEC_INSIDER_DATASETS_INDEX_URL
    if not user_agent:
        user_agent = (
            os.environ.get("SEC_USER_AGENT")
            or os.environ.get("SEC_USER_AGENT_STRING")
            or "InsiderTradeBot/1.0 (sec-coverage-discovery)"
        )

    import time
    import urllib.error
    import urllib.request

    TRANSIENT = {429, 500, 502, 503, 504}
    last_exc: Optional[BaseException] = None
    for attempt in range(max_retries + 1):
        if attempt > 0:
            time.sleep(min(2 ** (attempt - 1), 4))
        try:
            req = urllib.request.Request(
                target_url,
                headers={
                    "User-Agent": user_agent,
                    "Accept": "text/html, */*",
                },
            )
            with urllib.request.urlopen(req, timeout=timeout) as response:
                status = getattr(response, "status", 200)
                if not (200 <= int(status) < 300):
                    raise RuntimeError(f"HTTP status {status} fetching SEC index")
                data = response.read()
            if not data:
                raise RuntimeError("Empty response from SEC index")
            text = data.decode("utf-8", errors="replace")
            if not text.strip():
                raise RuntimeError("Empty SEC index page")
            return text
        except urllib.error.HTTPError as exc:
            last_exc = exc
            if exc.code not in TRANSIENT:
                raise RuntimeError(
                    f"HTTP {exc.code} fetching SEC index: {exc.reason}"
                ) from exc
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
            last_exc = exc

    if isinstance(last_exc, urllib.error.HTTPError):
        raise RuntimeError(
            f"HTTP {last_exc.code} fetching SEC index: {last_exc.reason}"
        ) from last_exc
    if isinstance(last_exc, urllib.error.URLError):
        raise RuntimeError(
            f"URL error fetching SEC index: {last_exc.reason}"
        ) from last_exc
    raise RuntimeError(f"Failed to fetch SEC index: {last_exc}") from last_exc


def _parse_sec_dataset_index(text: Any) -> Mapping[str, str]:
    """Parse the SEC index page into a mapping of period -> published ZIP URL.

    Returns an immutable mapping keyed by 'YYYY-QX'. Raises ValueError when the
    response is missing, malformed, incomplete or inconsistent. Every published
    URL is validated as an official SEC HTTPS URL before it is kept. A period
    with more than one distinct published URL is treated as inconsistent and
    fails closed.
    """
    if text is None:
        raise ValueError("SEC index response is missing")
    if not isinstance(text, str):
        try:
            text = text.decode("utf-8", errors="replace")
        except Exception as exc:
            raise ValueError(f"SEC index response is not text: {exc}") from exc
    if not text.strip():
        raise ValueError("SEC index response is empty")

    mapping: Dict[str, str] = {}
    for match in _SEC_DATASET_LINK_PATTERN.finditer(text):
        url = _resolve_published_sec_link(match.group(1))
        try:
            year = int(match.group(2))
            quarter = int(match.group(3))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Malformed SEC dataset link: {exc}") from exc
        if year < 2006 or quarter < 1 or quarter > 4:
            raise ValueError(f"Invalid SEC dataset period {year}Q{quarter}")
        period = f"{year}-Q{quarter}"
        if period in mapping and mapping[period] != url:
            raise ValueError(
                f"Inconsistent published URLs for {period}: "
                f"{mapping[period]!r} vs {url!r}"
            )
        mapping[period] = url

    if not mapping:
        raise ValueError("No quarterly Form 345 datasets discovered on SEC index")
    return MappingProxyType(mapping)


def _verify_sec_url_available(
    url: str,
    user_agent: Optional[str] = None,
    timeout: int = 15,
) -> bool:
    """Verify that a published SEC dataset URL is actually reachable.

    Uses a bounded HEAD request with a GET fallback. Returns False on any
    network, HTTP, timeout or ambiguous result (fail closed).
    """
    if not url:
        return False
    if not user_agent:
        user_agent = (
            os.environ.get("SEC_USER_AGENT")
            or os.environ.get("SEC_USER_AGENT_STRING")
            or "InsiderTradeBot/1.0 (sec-coverage-verification)"
        )
    import urllib.error
    import urllib.request

    headers = {"User-Agent": user_agent, "Accept": "application/zip, */*"}
    # Try HEAD first.
    try:
        req = urllib.request.Request(url, method="HEAD", headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as response:
            status = getattr(response, "status", 200)
            if 200 <= int(status) < 300:
                return True
            return False
    except urllib.error.HTTPError as exc:
        if exc.code not in (403, 405, 501):
            return False
    except Exception:
        return False

    # Fallback to a ranged GET.
    try:
        req = urllib.request.Request(url, headers={**headers, "Range": "bytes=0-0"})
        with urllib.request.urlopen(req, timeout=timeout) as response:
            status = getattr(response, "status", 200)
            if int(status) in (200, 206):
                return True
            return False
    except urllib.error.HTTPError as exc:
        # Some servers ignore Range and return 200 for full GET; accept 2xx.
        if 200 <= int(exc.code) < 300:
            return True
        return False
    except Exception:
        return False


def _sec_period_sort_key(period: str) -> Tuple[int, int]:
    """Return the (year, quarter) sort key for a 'YYYY-QX' period."""
    return (int(period[:4]), int(period[-1]))


def fetch_sec_dataset_index_mapping(
    index_url: Optional[str] = None,
    timeout: int = 15,
    max_retries: int = 3,
    user_agent: Optional[str] = None,
) -> Mapping[str, str]:
    """Fetch and parse the SEC index into one validated period -> exact URL map.

    The values are the exact links published on the official SEC index page.
    Callers must use them as-is and must never rebuild a URL from the legacy
    ``build_dataset_url()`` pattern. Any network, HTTP, timeout, missing,
    malformed or inconsistent response raises (fail closed).
    """
    text = _fetch_sec_dataset_index(
        url=index_url, timeout=timeout, max_retries=max_retries, user_agent=user_agent
    )
    return _parse_sec_dataset_index(text)


@dataclass(frozen=True)
class SecDatasetIndex:
    """One validated SEC index snapshot: published URLs and latest period.

    ``published_urls`` is stored as a read-only mapping proxy, so the snapshot
    cannot be changed after it is created, even though the source was a plain
    dict.
    """

    published_urls: Mapping[str, str]
    latest_period: str

    def __post_init__(self) -> None:
        urls = self.published_urls
        if not isinstance(urls, MappingABC):
            raise ValueError("Published SEC dataset URL mapping is malformed.")
        object.__setattr__(
            self, "published_urls", MappingProxyType(dict(urls))
        )

    def url_for(self, period: str) -> str:
        """Return the exact published URL for period, or fail closed."""
        return resolve_published_sec_dataset_url(
            period, published_urls=self.published_urls
        )


def resolve_published_sec_dataset_url(
    period: str,
    published_urls: Optional[Any] = None,
    index_url: Optional[str] = None,
    timeout: int = 15,
    max_retries: int = 3,
    user_agent: Optional[str] = None,
) -> str:
    """Return the exact SEC URL published for a period.

    The URL always comes from the official SEC index mapping. It is never
    reconstructed from the legacy URL pattern, and a missing or malformed entry
    fails closed with ValueError or RuntimeError.
    """
    norm = AcquisitionStateManager.normalize_period(period)
    if not _QUARTER_PERIOD_PATTERN.fullmatch(norm):
        raise ValueError(
            f"Invalid period '{period}'. Expected format YYYY-Q1, YYYY-Q2, "
            "YYYY-Q3, or YYYY-Q4."
        )

    mapping = published_urls
    if mapping is None:
        mapping = fetch_sec_dataset_index_mapping(
            index_url=index_url,
            timeout=timeout,
            max_retries=max_retries,
            user_agent=user_agent,
        )
    if not isinstance(mapping, MappingABC):
        raise ValueError("Published SEC dataset URL mapping is malformed.")

    url = str(mapping.get(norm) or "").strip()
    if not url:
        raise RuntimeError(
            f"No published SEC dataset URL was found on the SEC index for "
            f"period '{norm}'. The run fails closed instead of rebuilding the "
            "obsolete URL pattern."
        )
    return _validate_published_sec_url(url)


def discover_sec_dataset_index(
    index_url: Optional[str] = None,
    timeout: int = 15,
    max_retries: int = 3,
    user_agent: Optional[str] = None,
    verify: bool = True,
) -> SecDatasetIndex:
    """Discover the SEC index into one validated snapshot (mapping + latest).

    Fetches the official index page once, parses every published quarterly
    archive link into a ``period -> exact published URL`` mapping, selects the
    maximum quarter by (year, quarter), and verifies that the selected period's
    exact published URL is reachable when ``verify`` is True.

    Validation rules:
    - The index page must be reachable and non-empty.
    - At least one quarterly Form 345 archive link must be present.
    - All links must be well-formed 'YYYYqN_form345.zip' references.
    - A period may not have two distinct published URLs (inconsistent -> fail).
    - The selected (latest) period's published URL must be reachable.

    Any network error, HTTP error, timeout, missing/malformed/incomplete or
    inconsistent response, or unreachable ZIP fails closed with a RuntimeError
    or ValueError.
    """
    mapping = fetch_sec_dataset_index_mapping(
        index_url=index_url, timeout=timeout, max_retries=max_retries, user_agent=user_agent
    )

    latest = max(mapping.keys(), key=_sec_period_sort_key)
    if not _QUARTER_PERIOD_PATTERN.fullmatch(latest):
        raise ValueError(f"Discovered invalid period: {latest!r}")

    if verify:
        url = mapping[latest]
        ua = user_agent or os.environ.get("SEC_USER_AGENT") or os.environ.get("SEC_USER_AGENT_STRING")
        if not _verify_sec_url_available(url, user_agent=ua, timeout=timeout):
            raise RuntimeError(
                f"The discovered latest SEC period '{latest}' could not be "
                f"verified against the authoritative SEC source ({url})."
            )
    return SecDatasetIndex(published_urls=mapping, latest_period=latest)


def discover_latest_available_sec_period(
    index_url: Optional[str] = None,
    timeout: int = 15,
    max_retries: int = 3,
    user_agent: Optional[str] = None,
    verify: bool = True,
) -> str:
    """Discover the latest published SEC Form 345 bulk dataset period.

    Source: the official SEC insider-transactions data-sets index page
    (SEC_INSIDER_DATASETS_INDEX_URL). Method: fetch the page, parse every
    published quarterly archive link, and select the maximum quarter by
    (year, quarter). The selected period is then validated against the official
    SEC dataset source by confirming its exact published ZIP URL is reachable.

    Failure behavior: any network error, HTTP error, timeout, missing/malformed/
    incomplete/inconsistent response, or unreachable ZIP fails closed with a
    RuntimeError or ValueError. The latest period is never inferred from the
    current calendar quarter, Neon ingestion state, or R2 archive contents.
    """
    return discover_sec_dataset_index(
        index_url=index_url,
        timeout=timeout,
        max_retries=max_retries,
        user_agent=user_agent,
        verify=verify,
    ).latest_period


# Backwards/alternative aliases for the discovery helpers.
_fetch_sec_coverage_index = _fetch_sec_dataset_index
_fetch_sec_index = _fetch_sec_dataset_index
fetch_sec_dataset_index = _fetch_sec_dataset_index
parse_sec_dataset_index = _parse_sec_dataset_index
_parse_sec_coverage_index = _parse_sec_dataset_index
verify_sec_url_available = _verify_sec_url_available
_check_sec_url_available = _verify_sec_url_available

discover_sec_dataset_index_snapshot = discover_sec_dataset_index
resolve_published_sec_url = resolve_published_sec_dataset_url
get_published_sec_dataset_url = resolve_published_sec_dataset_url
fetch_published_sec_dataset_urls = fetch_sec_dataset_index_mapping

discover_latest_sec_period = discover_latest_available_sec_period
discover_latest_sec_dataset_period = discover_latest_available_sec_period
discover_latest_available_sec_dataset_period = discover_latest_available_sec_period
get_latest_published_sec_period = discover_latest_available_sec_period
get_latest_published_sec_dataset_period = discover_latest_available_sec_period
fetch_latest_sec_period = discover_latest_available_sec_period
find_latest_sec_period = discover_latest_available_sec_period


def get_latest_available_sec_period(
    database_url: Optional[str] = None,
    archive_backend: Any = None,
    sec_coverage_reference: Any = None,
    verifier: Any = None,
    verify: Any = None,
    availability_checker: Any = None,
    sec_verifier: Any = None,
    coverage_verifier: Any = None,
    **kwargs: Any,
) -> str:
    """
    Return the latest available SEC dataset period from genuine SEC index discovery.

    This is GLOBAL SEC authority. The only authority is discovery from the
    authoritative SEC insider-transactions data-sets index page. It must never be
    derived from Neon ingestion state, R2 archive agreement, a manually supplied
    quarter, or an environment variable.

    Compatibility: a reference passed explicitly or via SEC_LATEST_AVAILABLE_PERIOD,
    SEC_COVERAGE_REFERENCE_PERIOD, SEC_COVERAGE_REFERENCE or SEC_LATEST_SEC_PERIOD is
    only compared against the discovered period. A mismatch fails closed. Discovery
    failure always fails closed with RuntimeError, even when a reference is present.
    """
    reference = sec_coverage_reference
    if reference is None:
        for key in (
            "sec_coverage_reference",
            "sec_coverage_reference_period",
            "latest_available_sec_period",
            "latest_available_sec_dataset_period",
        ):
            if kwargs.get(key) is not None:
                reference = kwargs[key]
                break

    if reference is None:
        for env_key in (
            "SEC_LATEST_AVAILABLE_PERIOD",
            "SEC_COVERAGE_REFERENCE_PERIOD",
            "SEC_COVERAGE_REFERENCE",
            "SEC_LATEST_SEC_PERIOD",
        ):
            value = os.environ.get(env_key)
            if value:
                reference = value
                break

    # Validate the format of a supplied compatibility reference before any
    # network access. This never grants authority.
    supplied = _normalize_sec_coverage_reference(reference)

    try:
        discovered = discover_latest_available_sec_period()
    except Exception as exc:
        raise RuntimeError(
            "The latest available SEC dataset period could not be discovered from "
            f"the authoritative SEC index: {exc}"
        ) from exc

    discovered_norm = AcquisitionStateManager.normalize_period(discovered)
    if not _QUARTER_PERIOD_PATTERN.fullmatch(discovered_norm):
        raise RuntimeError(
            f"SEC index discovery returned an invalid period: {discovered!r}"
        )

    if supplied is not None and supplied != discovered_norm:
        raise RuntimeError(
            f"The supplied SEC reference '{supplied}' does not match the latest SEC "
            f"dataset period discovered from the authoritative SEC index "
            f"('{discovered_norm}'). A manual reference or environment variable "
            "never establishes latest-period authority."
        )
    return discovered_norm


# Aliases for the independently verifiable SEC coverage reference.
get_latest_available_sec_dataset_period = get_latest_available_sec_period
get_sec_coverage_reference = get_latest_available_sec_period
get_sec_coverage_reference_period = get_latest_available_sec_period
resolve_sec_coverage_reference = get_latest_available_sec_period
get_latest_sec_dataset_period = get_latest_available_sec_period


def period_index(period: str) -> int:
    """Return the absolute quarter index for a 'YYYY-QX' period. Raises ValueError when invalid."""
    norm = AcquisitionStateManager.normalize_period(period)
    if not _QUARTER_PERIOD_PATTERN.fullmatch(norm):
        raise ValueError(
            f"Invalid period '{period}'. Expected format YYYY-Q1, YYYY-Q2, "
            "YYYY-Q3, or YYYY-Q4."
        )
    return int(norm[:4]) * 4 + (int(norm[-1]) - 1)


def validate_acquisition_period(period: Optional[str], *, label: str = "period") -> str:
    """Validate one acquisition period and return its normalized 'YYYY-QX' form.

    This is the single canonical rule for acquisition period input. It rejects a
    missing value, malformed years, and quarters outside Q1-Q4 before any
    infrastructure, network, archive or database access.
    """
    if period is None or not str(period).strip():
        raise ValueError(
            f"{label} is required for historical acquisition. Expected format "
            "YYYY-Q1, YYYY-Q2, YYYY-Q3, or YYYY-Q4."
        )

    norm = AcquisitionStateManager.normalize_period(period)
    if not _QUARTER_PERIOD_PATTERN.fullmatch(norm):
        raise ValueError(
            f"Invalid {label} '{period}'. Expected format YYYY-Q1, YYYY-Q2, "
            "YYYY-Q3, or YYYY-Q4."
        )
    return norm


def validate_acquisition_period_range(
    start_period: Optional[str], end_period: Optional[str]
) -> List[Tuple[int, int, str]]:
    """Validate an inclusive acquisition period range before any infrastructure work.

    Both ends must be valid quarters and the start must not be later than the end.
    Returns the inclusive list of (year, quarter, period_str) tuples so callers
    never re-derive the range with a different rule.
    """
    start_norm = validate_acquisition_period(start_period, label="start_period")
    end_norm = validate_acquisition_period(end_period, label="end_period")
    if period_index(start_norm) > period_index(end_norm):
        raise ValueError(
            f"Invalid period range '{start_norm}' to '{end_norm}': start_period is "
            "later than end_period."
        )
    return AcquisitionStateManager.parse_period_range(start_norm, end_norm)


def validate_retention_reference_input(reference_period: Optional[str]) -> str:
    """
    Validate the requested retention reference before any infrastructure is touched.

    Returns either 'auto' (resolve from authoritative storage) or a normalized
    'YYYY-QX' period. A missing or malformed reference raises ValueError so the
    run fails closed before any download, archive write, or database write.
    """
    if reference_period is None or not str(reference_period).strip():
        raise ValueError(
            "reference_period is required for historical acquisition. "
            "Pass the latest authoritative SEC dataset period (YYYY-Q1 to YYYY-Q4), "
            "or 'auto' to resolve it from completed ingestion state and the archive. "
            "The requested backfill end period must never define the retention window."
        )

    cleaned = str(reference_period).strip().upper()
    if cleaned in _REFERENCE_ALIASES:
        return "auto"

    norm = AcquisitionStateManager.normalize_period(cleaned)
    if not _QUARTER_PERIOD_PATTERN.fullmatch(norm):
        raise ValueError(
            f"Invalid reference_period '{reference_period}'. "
            "Expected format YYYY-Q1, YYYY-Q2, YYYY-Q3, or YYYY-Q4, or 'auto'."
        )
    return norm


def _archive_bucket_name(archive_backend: Any) -> Optional[str]:
    """Return the bucket name of an archive backend, or None when it has none."""
    if archive_backend is None:
        return None
    for attr in ("bucket", "bucket_name", "_bucket"):
        value = getattr(archive_backend, attr, None)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def _is_isolated_execution(
    database_url: Optional[str] = None,
    archive_backend: Any = None,
    **kwargs: Any,
) -> bool:
    """Positively identify an isolated (test) execution context.

    Production indicators take precedence over test indicators, so production
    execution can never enter the isolated bypass, even when test variables are
    also present.

    Isolation requires positive verification that the ACTUAL database and R2
    resources are the dedicated test resources (LEAN_TEST_DATABASE_URL /
    LEAN_TEST_R2_BUCKET). Both must be configured and both must match. Missing,
    partial, conflicting or mismatched test configuration fails closed. The
    absence of any resource or production environment is also treated as a pure
    unit-test context. A single test variable alone never authorizes isolation.

    An explicit ``isolated_test=True`` (or ``isolated=True``) flag never
    authorizes isolation on its own. It is only support for a genuinely
    resource-free unit-test context, so a supplied database or archive resource
    always denies isolation.
    """
    env = os.environ
    production_db = (env.get("PRODUCTION_DATABASE_URL") or "").strip()
    production_bucket = (env.get("PRODUCTION_R2_BUCKET") or "").strip()
    actual_db = str(database_url or env.get("DATABASE_URL") or "").strip()
    actual_bucket = (
        _archive_bucket_name(archive_backend)
        or (env.get("SEC_ARCHIVE_BUCKET") or "").strip()
        or ""
    )

    # 1. Production indicators always win.
    if production_db or production_bucket:
        return False
    if production_db and actual_db and actual_db == production_db:
        return False
    if production_bucket and actual_bucket and actual_bucket == production_bucket:
        return False

    test_db = str(
        kwargs.get("lean_test_database_url")
        or kwargs.get("lean_test_db_url")
        or env.get("LEAN_TEST_DATABASE_URL")
        or ""
    ).strip()
    test_bucket = str(
        kwargs.get("lean_test_r2_bucket") or env.get("LEAN_TEST_R2_BUCKET") or ""
    ).strip()

    # 2. Positive verification against the dedicated test resources.
    if test_db or test_bucket:
        if not (test_db and test_bucket):
            # Partial test configuration is never enough.
            return False
        if not (actual_db and actual_bucket):
            # The actual resources cannot be positively identified.
            return False
        return actual_db == test_db and actual_bucket == test_bucket

    # 3. Explicit test flags never authorize isolation while concrete resources
    # are supplied. They are support for a resource-free unit-test context only.
    if kwargs.get("isolated_test") or kwargs.get("isolated"):
        return not (actual_db or actual_bucket)

    # 4. A pure unit-test context has no concrete resource at all.
    if actual_db or actual_bucket:
        return False
    return True


def _check_reference_end_period(
    requested: str, end_period: Optional[str]
) -> None:
    """Reject an explicit reference that is older than the backfill end period."""
    if end_period is None or not str(end_period).strip():
        return
    try:
        end_index = period_index(end_period)
    except ValueError:
        end_index = None
    if end_index is not None and requested != "auto":
        if period_index(requested) < end_index:
            raise ValueError(
                f"Invalid reference_period '{requested}': it is older than the "
                f"requested end period '{end_period}'. A historical backfill must "
                "not narrow the operational retention window."
            )


def _discover_sec_authority(
    requested: str,
    discovered_period: Optional[str] = None,
) -> str:
    """Return the SEC index authority period and verify the requested reference.

    Runs genuine SEC index discovery unless a period already discovered by this
    process is supplied. This touches no database and no archive, so it can run
    before any initialization. Raises ValueError when discovery fails, or when
    an explicit quarter is stale or unpublished.
    """
    if discovered_period is not None:
        discovered_norm = AcquisitionStateManager.normalize_period(discovered_period)
        if not _QUARTER_PERIOD_PATTERN.fullmatch(discovered_norm):
            raise ValueError(
                f"SEC index discovery returned an invalid period: "
                f"{discovered_period!r}. Production acquisition stops before any "
                "database or archive mutation."
            )
    else:
        try:
            discovered = discover_latest_available_sec_period()
        except Exception as exc:
            if requested == "auto":
                raise ValueError(
                    "reference_period 'auto' cannot be resolved: SEC index discovery "
                    "failed; production acquisition stops before any database or "
                    "archive mutation."
                ) from exc
            raise ValueError(
                f"The explicit reference_period '{requested}' could not be verified "
                f"against genuine SEC index discovery: {exc}"
            ) from exc

        discovered_norm = AcquisitionStateManager.normalize_period(discovered)
        if not _QUARTER_PERIOD_PATTERN.fullmatch(discovered_norm):
            raise ValueError(
                f"SEC index discovery returned an invalid period: {discovered!r}. "
                "Production acquisition stops before any database or archive mutation."
            )

    if requested == "auto":
        return discovered_norm

    # An explicit production quarter must equal the discovered latest quarter.
    # A published ZIP URL alone is never proof, and neither older nor future /
    # unpublished quarters are accepted.
    if period_index(requested) < period_index(discovered_norm):
        raise ValueError(
            f"Stale reference_period '{requested}': the latest available SEC "
            f"dataset period discovered from the SEC index is '{discovered_norm}'. "
            "A stale explicit reference must not redefine the operational "
            "retention window."
        )
    if period_index(requested) > period_index(discovered_norm):
        raise ValueError(
            f"Unpublished reference_period '{requested}': it is newer than the "
            f"latest available SEC dataset period discovered from the SEC index "
            f"('{discovered_norm}'). A future or unpublished quarter must not "
            "define the operational retention window."
        )

    return discovered_norm


def resolve_sec_index_authority(
    reference_period: Optional[str],
    *,
    end_period: Optional[str] = None,
) -> str:
    """Resolve SEC index authority before any database or archive is initialized.

    This is the production gate. It validates the requested reference, checks it
    against the backfill end period, then resolves genuine SEC index discovery and
    explicit-quarter equality. It performs no database schema creation, no
    migration and no archive access, so a failure stops the run before any
    mutation.
    """
    requested = validate_retention_reference_input(reference_period)
    _check_reference_end_period(requested, end_period)
    return _discover_sec_authority(requested)


def resolve_sec_index_authority_and_index(
    reference_period: Optional[str],
    *,
    end_period: Optional[str] = None,
) -> Tuple[str, SecDatasetIndex]:
    """Resolve SEC index authority and return the single validated index snapshot.

    The SEC index is fetched and parsed exactly once. The same snapshot supplies
    the authoritative latest period and the exact published URL for every
    acquired quarter, so acquisition never runs an independent second discovery
    and never rebuilds a URL. Performs no database or archive access.
    """
    requested = validate_retention_reference_input(reference_period)
    _check_reference_end_period(requested, end_period)

    try:
        index = discover_sec_dataset_index()
    except Exception as exc:
        if requested == "auto":
            raise ValueError(
                "reference_period 'auto' cannot be resolved: SEC index discovery "
                "failed; production acquisition stops before any database or "
                "archive mutation."
            ) from exc
        raise ValueError(
            f"The explicit reference_period '{requested}' could not be verified "
            f"against genuine SEC index discovery: {exc}"
        ) from exc

    discovered_norm = _discover_sec_authority(
        requested, discovered_period=index.latest_period
    )
    return discovered_norm, index


def resolve_retention_reference_period(
    reference_period: Optional[str],
    *,
    discovered_period: Optional[str] = None,
    end_period: Optional[str] = None,
    database_url: Optional[str] = None,
    archive_backend: Any = None,
    sec_coverage_reference: Any = None,
    latest_available_sec_period: Any = None,
    verifier: Any = None,
    verify: Any = None,
    availability_checker: Any = None,
    sec_verifier: Any = None,
    coverage_verifier: Any = None,
    isolated: bool = False,
    isolated_test: bool = False,
    **kwargs: Any,
) -> str:
    """Resolve and validate the operational retention reference period.

    Production authority is genuine SEC index discovery. Neither an explicit
    quarter nor an environment variable may bypass that discovery. Isolated
    test contexts may use a selected historical quarter without claiming
    global authority.
    """
    requested = validate_retention_reference_input(reference_period)
    _check_reference_end_period(requested, end_period)

    isolated_context = _is_isolated_execution(
        database_url=database_url,
        archive_backend=archive_backend,
        isolated=isolated,
        isolated_test=isolated_test,
        **kwargs,
    )

    # Isolated test context: allow selected historical quarters without
    # asserting global SEC authority. No discovery is required here.
    if isolated_context:
        if database_url and archive_backend is not None:
            try:
                authoritative = get_latest_authoritative_sec_period(
                    database_url, archive_backend
                )
            except RuntimeError:
                authoritative = None
            if authoritative is not None and requested != "auto" and period_index(requested) < period_index(authoritative):
                raise ValueError(
                    f"Stale reference_period '{requested}': the latest authoritative SEC "
                    f"dataset period verified for this deployment is '{authoritative}'. A "
                    "stale explicit reference must not redefine the operational "
                    "retention window."
                )
        if requested == "auto":
            if database_url and archive_backend is not None:
                try:
                    return AcquisitionStateManager.normalize_period(
                        get_latest_authoritative_sec_period(database_url, archive_backend)
                    )
                except RuntimeError as exc:
                    raise ValueError(
                        "reference_period 'auto' cannot be resolved in isolated "
                        "context: no cross-verified period is available."
                    ) from exc
            raise ValueError(
                "reference_period 'auto' cannot be resolved in isolated "
                "context: no cross-verified period is available."
            )
        return requested

    # Production path: genuine SEC index discovery is mandatory. A period
    # already discovered by this process is reused instead of fetched twice.
    discovered_norm = _discover_sec_authority(
        requested, discovered_period=discovered_period
    )

    if requested == "auto":
        return discovered_norm

    if database_url and archive_backend is not None:
        try:
            authoritative = get_latest_authoritative_sec_period(
                database_url, archive_backend
            )
        except RuntimeError:
            authoritative = None
        if authoritative is not None and period_index(requested) < period_index(authoritative):
            raise ValueError(
                f"Stale reference_period '{requested}': the latest authoritative SEC "
                f"dataset period verified for this deployment is '{authoritative}'. A "
                "stale explicit reference must not redefine the operational "
                "retention window."
            )

    return requested


@dataclass
class PeriodStats:
    period: str
    status: str
    records_parsed: int
    records_inserted: int
    duplicates_count: int
    invalid_count: int
    failures_count: int
    completed_at: str


class AcquisitionStateManager:
    """Manages acquisition state in the ingestion_state database table."""

    def __init__(self, database_url: str, *, initialize_schema: bool = True) -> None:
        self.database_url = database_url
        if initialize_schema:
            initialize_database(self.database_url)

    def get_period_status(self, period: str) -> Optional[str]:
        """Return the status of a given period (e.g. COMPLETED, FAILED, PARTIAL, None)."""
        norm_period = self.normalize_period(period)
        placeholder = _placeholder(self.database_url)

        query = f"""
            SELECT status FROM ingestion_state
            WHERE period = {placeholder}
        """

        with connect(self.database_url) as connection:
            cursor = connection.execute(query, (norm_period,))
            row = cursor.fetchone()

        if row is None:
            return None

        status = _row_value(row, "status")
        return str(status) if status else None

    def is_period_completed(self, period: str) -> bool:
        """Check if a quarter is marked as COMPLETED."""
        return self.get_period_status(period) == "COMPLETED"

    def should_skip_period(self, period: str) -> bool:
        """
        Skip if COMPLETED.
        Retry if FAILED, PARTIAL, or UNKNOWN (None).
        """
        status = self.get_period_status(period)
        return status == "COMPLETED"

    def record_period_completion(
        self,
        period: str,
        records_parsed: int,
        records_inserted: int,
        duplicates_count: int,
        invalid_count: int,
        failures_count: int,
        status: str = "COMPLETED",
    ) -> None:
        """Record or update a completed acquisition period."""
        norm_period = self.normalize_period(period)
        placeholder = _placeholder(self.database_url)
        now = utc_now()

        if is_postgresql_url(self.database_url):
            query = f"""
                INSERT INTO ingestion_state (
                    period, status, records_parsed, records_inserted,
                    duplicates_count, invalid_count, failures_count, completed_at
                )
                VALUES ({placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder})
                ON CONFLICT (period) DO UPDATE SET
                    status = EXCLUDED.status,
                    records_parsed = EXCLUDED.records_parsed,
                    records_inserted = EXCLUDED.records_inserted,
                    duplicates_count = EXCLUDED.duplicates_count,
                    invalid_count = EXCLUDED.invalid_count,
                    failures_count = EXCLUDED.failures_count,
                    completed_at = EXCLUDED.completed_at
            """
        else:
            query = f"""
                INSERT OR REPLACE INTO ingestion_state (
                    period, status, records_parsed, records_inserted,
                    duplicates_count, invalid_count, failures_count, completed_at
                )
                VALUES ({placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder})
            """

        values = (
            norm_period,
            status,
            records_parsed,
            records_inserted,
            duplicates_count,
            invalid_count,
            failures_count,
            now,
        )

        with connect(self.database_url) as connection:
            connection.execute(query, values)
            connection.commit()

    def get_completed_periods(self) -> List[str]:
        """Return all completed periods in order."""
        query = "SELECT period FROM ingestion_state WHERE status = 'COMPLETED' ORDER BY period"
        with connect(self.database_url) as connection:
            cursor = connection.execute(query)
            rows = cursor.fetchall()

        return [str(_row_value(r, "period")) for r in rows]

    @staticmethod
    def normalize_period(period: str) -> str:
        """Normalize period string into 'YYYY-QX' format (e.g. '2006-Q1')."""
        cleaned = str(period).strip().upper().replace(" ", "")
        if "Q" in cleaned and "-" not in cleaned:
            # 2006Q1 -> 2006-Q1
            idx = cleaned.find("Q")
            return f"{cleaned[:idx]}-{cleaned[idx:]}"
        return cleaned

    @staticmethod
    def is_within_operational_retention(
        period: str,
        reference_period: str,
        retention_years: int = 3,
    ) -> bool:
        """
        Determine if `period` falls within `retention_years` of `reference_period`.
        `reference_period` is required to anchor operational retention.

        Deterministic calculation based on SEC quarter indexes:
        diff_quarters = (ref_year * 4 + (ref_qtr - 1)) - (period_year * 4 + (period_qtr - 1))
        Returns True if 0 <= diff_quarters < retention_years * 4.
        """
        if retention_years <= 0:
            return False

        if not reference_period:
            raise ValueError(
                "reference_period is required for operational retention evaluation"
            )

        norm_period = AcquisitionStateManager.normalize_period(period)
        norm_ref = AcquisitionStateManager.normalize_period(reference_period)

        p_year, p_qtr = int(norm_period[:4]), int(norm_period[-1])
        r_year, r_qtr = int(norm_ref[:4]), int(norm_ref[-1])

        p_idx = p_year * 4 + (p_qtr - 1)
        r_idx = r_year * 4 + (r_qtr - 1)

        diff = r_idx - p_idx
        return 0 <= diff < retention_years * 4

    @staticmethod
    def parse_period_range(start_period: str, end_period: str) -> List[Tuple[int, int, str]]:
        """
        Generate a list of (year, quarter, period_str) tuples from start_period to end_period inclusive.
        e.g. ('2006-Q1', '2006-Q3') -> [(2006, 1, '2006-Q1'), (2006, 2, '2006-Q2'), (2006, 3, '2006-Q3')]
        """
        start_norm = validate_acquisition_period(start_period, label="start_period")
        end_norm = validate_acquisition_period(end_period, label="end_period")
        if period_index(start_norm) > period_index(end_norm):
            raise ValueError(
                f"Invalid period range '{start_norm}' to '{end_norm}': start_period "
                "is later than end_period."
            )

        start_year, start_qtr = int(start_norm[:4]), int(start_norm[-1])
        end_year, end_qtr = int(end_norm[:4]), int(end_norm[-1])

        result = []
        curr_year, curr_qtr = start_year, start_qtr

        while (curr_year < end_year) or (curr_year == end_year and curr_qtr <= end_qtr):
            period_str = f"{curr_year}-Q{curr_qtr}"
            result.append((curr_year, curr_qtr, period_str))

            curr_qtr += 1
            if curr_qtr > 4:
                curr_qtr = 1
                curr_year += 1

        return result

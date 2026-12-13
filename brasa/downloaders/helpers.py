import io
import json
import logging
import zipfile
from datetime import date, datetime
from pathlib import Path
from typing import IO

from brasa.downloaders.downloaders import (
    B3FilesURLDownloader,
    B3PagedURLEncodedDownloader,
    B3PregaoDownloader,
    B3URLEncodedDownloader,
    BCBCurrencyDownloader,
    BCBSGSDownloader,
    DatetimeDownloader,
    FormatURLDownloader,
    SettlementPricesDownloader,
    SimpleDownloader,
)
from brasa.engine import MarketDataDownloader
from brasa.engine.exceptions import (
    CorruptedContentException,
    DownloadException,
    InvalidContentException,
)

logger = logging.getLogger(__name__)


def _apply_download_config(downloader, md_downloader):
    """Copy format + timeout config from the template onto the downloader.

    Args:
        downloader: A SimpleDownloader-derived instance.
        md_downloader: The MarketDataDownloader carrying ``format``/``timeout``.

    Returns:
        The same downloader, with ``fmt`` and (when set) ``timeout`` applied.
    """
    downloader.fmt = md_downloader.format
    if md_downloader.timeout is not None:
        downloader.timeout = md_downloader.timeout
    return downloader


def _make_download(cls):
    """Build a canonical download function for a SimpleDownloader subclass."""

    def _download(
        md_downloader: MarketDataDownloader, **kwargs
    ) -> tuple[IO | None, dict[str, str]]:
        downloader = _apply_download_config(
            cls(md_downloader.url, md_downloader.verify_ssl, **kwargs),
            md_downloader,
        )
        return downloader.download(), dict(downloader.response.headers)

    return _download


simple_download = _make_download(SimpleDownloader)
datetime_download = _make_download(DatetimeDownloader)
b3_pregao_download = _make_download(B3PregaoDownloader)
format_download = _make_download(FormatURLDownloader)
b3_url_encoded_download = _make_download(B3URLEncodedDownloader)
b3_paged_url_encoded_download = _make_download(B3PagedURLEncodedDownloader)
settlement_prices_download = _make_download(SettlementPricesDownloader)
b3_files_download = _make_download(B3FilesURLDownloader)


def bcb_sgs_download(
    _md_downloader: MarketDataDownloader, **kwargs
) -> tuple[IO | None, dict[str, str]]:
    downloader = BCBSGSDownloader(**kwargs)
    return downloader.download(), {}


def bcb_currency_download(
    _md_downloader: MarketDataDownloader, **kwargs
) -> tuple[IO | None, dict[str, str]]:
    downloader = BCBCurrencyDownloader(**kwargs)
    return downloader.download(), {}


def validate_empty_file(fname: str) -> None:
    with Path(fname).open("rb") as fp:
        fp.seek(0, io.SEEK_END)
        size = fp.tell()
    if size == 0:
        raise InvalidContentException("Downloaded file is empty")


_ZIP_SIGNATURE = b"PK\x03\x04"


def validate_zip_members(fname: str) -> None:
    """Fail when a file looks like a zip but is not a valid one.

    Meant for ``retry_validator:``: B3 sometimes serves an outer zip whose
    inner zip is not complete yet, and a later download gets a good file.

    Args:
        fname: Path of a file left after unzipping the download.

    Raises:
        CorruptedContentException: The file starts with the zip signature or
            its name ends in ``.zip``, but it is not a valid zip.
    """
    path = Path(fname)
    with path.open("rb") as fp:
        head = fp.read(4)
    looks_like_zip = head == _ZIP_SIGNATURE or path.suffix.lower() == ".zip"
    if looks_like_zip and not zipfile.is_zipfile(path):
        raise CorruptedContentException(f"inner zip {path.name} is broken")


def validate_json_empty_file(fname: str) -> None:
    with Path(fname).open("rb") as fp:
        if fp.readlines() == []:
            raise InvalidContentException("JSON file is empty")
        fp.seek(0)
        obj = json.load(fp)
        if len(obj) == 0:
            raise InvalidContentException("JSON file is empty")
        if isinstance(obj, dict) and "results" in obj and not obj["results"]:
            raise InvalidContentException("JSON 'results' is empty")


def validate_bcb_currency_file(fname: str) -> None:
    """Reject a PTAX bulletin file that holds a bulletin without a timestamp.

    The PTAX API sometimes serves a provisional bulletin with
    ``dataHoraCotacao: null`` whose prices differ from the official one
    published later, so the whole download is invalid and should be fetched
    again later (WIL-125).

    Args:
        fname: Path to the downloaded JSON file (a list of bulletins).

    Raises:
        InvalidContentException: If the file is empty or a bulletin has no
            ``dataHoraCotacao``.
    """
    validate_json_empty_file(fname)
    with Path(fname).open("rb") as fp:
        bulletins = json.load(fp)
    untimed = sum(1 for b in bulletins if b.get("dataHoraCotacao") is None)
    if untimed:
        raise InvalidContentException(
            f"{untimed} bulletin(s) without dataHoraCotacao "
            "(provisional quote): download again later"
        )


def _render_import_path(raw_path: str, kwargs: dict) -> str:
    """Render an import path pattern: strftime(refdate) then format(**rest).

    Args:
        raw_path: Path pattern, may contain strftime codes and ``{name}``
            placeholders.
        kwargs: Acquisition arguments. A ``refdate`` of type date/datetime
            drives strftime; remaining non-date values fill ``.format``.

    Returns:
        The concrete rendered path.

    Raises:
        DownloadException: If a ``{placeholder}`` has no matching argument.
    """
    rendered = raw_path
    refdate = kwargs.get("refdate")
    if isinstance(refdate, (datetime, date)):
        rendered = refdate.strftime(rendered)
    fmt_kwargs = {
        k: v for k, v in kwargs.items() if not isinstance(v, (datetime, date))
    }
    try:
        rendered = rendered.format(**fmt_kwargs)
    except KeyError as e:
        raise DownloadException(
            f"import path placeholder {e} has no matching argument: {raw_path}"
        ) from e
    return rendered


def local_file_import(
    md_downloader, _import_path: str | None = None, **kwargs
) -> tuple[IO, dict]:
    """Acquisition function that reads bytes from a local file.

    Mirrors the download-function contract ``fn(md, **kwargs) -> (fp, headers)``
    but the transport is the local filesystem. The returned dict carries local
    provenance instead of HTTP headers.

    Args:
        md_downloader: The MarketDataDownloader (provides ``path`` / ``format``).
        _import_path: Explicit path pattern (from ``--path`` / ``path=`` override).
            Takes precedence over a ``path`` kwarg and over ``md_downloader.path``.
        **kwargs: Acquisition arguments used to render the path pattern.

    Returns:
        Tuple of (open binary file pointer, provenance dict).

    Raises:
        DownloadException: If no path is provided or the source file is missing.
    """
    raw_path = (
        _import_path or kwargs.pop("path", None) or getattr(md_downloader, "path", None)
    )
    if raw_path is None:
        raise DownloadException(
            "no import path provided (set --path or a template path:)"
        )

    path = _render_import_path(raw_path, kwargs)
    source = Path(path)
    if not source.is_file():
        raise DownloadException(f"import source not found: {path}")

    fmt = (getattr(md_downloader, "format", "") or "").lower()
    suffix = source.suffix.lstrip(".").lower()
    if fmt and suffix and suffix != fmt:
        logger.warning(
            "import file extension '.%s' does not match template format '%s': %s",
            suffix,
            fmt,
            path,
        )

    stat = source.stat()
    provenance = {
        "acquisition": "import",
        "source_path": str(source.resolve()),
        "original_name": source.name,
        "mtime": datetime.fromtimestamp(stat.st_mtime).isoformat(),
        "source_size": stat.st_size,
        "imported_at": datetime.now().isoformat(),
    }
    return source.open("rb"), provenance

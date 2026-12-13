"""Template management for market data sources.

This module handles loading and representing YAML template configurations
that define how to download, read, and write market data from various sources.
"""

from __future__ import annotations

import hashlib
import importlib.util
import logging
import os
import random
import sys
import time
import tomllib
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, ClassVar

import pandas as pd
import yaml
from packaging.specifiers import InvalidSpecifier, SpecifierSet

from brasa.fieldsets import Fieldset
from brasa.fieldsets.field import Field

from .config import load_config
from .core import load_function_by_name
from .exceptions import TemplateFolderError
from .layers import DEFAULT_ETL_LAYER, DEFAULT_LAYER, DataLayer
from .resources import DISTRIBUTION, package_version

if TYPE_CHECKING:
    from .cache import CacheMetadata


@dataclass
class DatasetConfig:
    """Configuration for a single dataset in a multi-output template.

    Attributes:
        name: The output name for this dataset (e.g., 'indexes_info')
        tag: The source identifier/XML tag (e.g., 'IndxInf')
        fields: Field definitions for this dataset
        validations: Inline validation rules for this dataset (``brasa validate``)
    """

    name: str
    tag: str
    fields: Fieldset
    validations: list | None = None


class MarketDataETL:
    """Configuration for pipeline-based ETL (Extract-Transform-Load) processes."""

    def __init__(self, etl: dict, template_id: str) -> None:
        for n, v in etl.items():
            self.__dict__[n] = v
        self.template_id = template_id
        if "pipeline" not in etl:
            raise ValueError(
                f"Template '{template_id}' uses function-based ETL, which has "
                "been removed — define an 'etl.pipeline' instead"
            )
        from .pipeline.etl_executor import ETLPipeline

        self._pipeline = ETLPipeline.from_config(etl["pipeline"])

    @property
    def is_pipeline(self) -> bool:
        """Pipeline is the only ETL mechanism; kept for consumer compatibility."""
        return True

    @property
    def pipeline(self):
        """Get the ETL pipeline."""
        return self._pipeline

    def get_input_datasets(self) -> list[str]:
        """Get the list of input dataset names this ETL depends on.

        Returns:
            List of dataset names that are inputs to this ETL.
        """
        return self._pipeline.get_input_datasets()


class MarketDataReader:
    """Configuration for reading market data files.

    Defines how to read downloaded files and convert them to DataFrames.
    Uses the declarative pipeline approach.
    """

    def __init__(self, reader: dict, template_id: str = ""):
        self.attributes = {}
        self._template_id = template_id
        for n, v in reader.items():
            self.attributes[n] = v
        self.locale = reader.get("locale", "en_US")
        self.encoding = reader.get("encoding", "utf-8")
        self.decimal = reader.get("decimal", ".")
        self.thousands = reader.get("thousands", ",")
        self.separator = reader.get("separator", ",")
        self.multi = reader.get("multi", {})
        self.parts: list | None = None
        self.fields: Fieldset | None = None
        self.datasets: dict[str, DatasetConfig] | None = None
        self.output_filename_format = reader.get("output-filename-format", "%Y-%m-%d")

        self._pipeline = None
        if "pipeline" in reader:
            from .pipeline import ReaderPipeline

            self._pipeline = ReaderPipeline.from_config(reader["pipeline"])

    @property
    def has_pipeline(self) -> bool:
        """Check if this reader uses the pipeline approach."""
        return self._pipeline is not None

    def set_parts(self, parts: list) -> None:
        """Set template parts for multi-part file reading."""
        self.parts = parts

    def set_fields(self, fields: Fieldset) -> None:
        """Set field definitions for the reader."""
        self.fields = fields

    def set_datasets(self, datasets: dict[str, DatasetConfig]) -> None:
        """Set dataset configurations for multi-output reading.

        Also builds the multi mapping from datasets (tag -> output_name).

        Args:
            datasets: Dictionary mapping output names to DatasetConfig objects.
        """
        self.datasets = datasets
        # Build multi mapping from datasets: tag -> output_name
        self.multi = {cfg.tag: name for name, cfg in datasets.items()}

    def get_attribute(self, key: str, default: Any = None) -> Any:
        """Get an attribute from the reader configuration."""
        return self.attributes.get(key, default)

    def read(self, meta: CacheMetadata) -> pd.DataFrame | dict[str, pd.DataFrame]:
        """Read data using the configured pipeline.

        Args:
            meta: Cache metadata containing file paths and context.

        Returns:
            DataFrame or dictionary of DataFrames with the read data.
        """
        if self._pipeline is None:
            raise ValueError("Reader has no pipeline configured")
        return self._pipeline.execute(
            meta=meta,
            reader_config=self.attributes,
            fields=self.fields,
            datasets=self.datasets,
            template_id=self._template_id,
        )


class MarketDataWriter:
    """Configuration for writing processed market data.

    Defines partitioning, layer, dataset name, and other write options for parquet output.

    Attributes:
        partitioning: List of column names for Hive-style partitioning.
        layer: The data layer for this dataset (input, staging, curated).
        dataset: The output dataset name. If not specified, defaults to template ID.
    """

    def __init__(self, writer: dict, template_id: str = ""):
        for n, v in writer.items():
            self.__dict__[n] = v
        self.partitioning = writer.get("partitioning", [])
        # Parse layer from config, default to INPUT if not specified
        layer_str = writer.get("layer")
        self._layer = DataLayer.from_string(layer_str) if layer_str else DEFAULT_LAYER
        # Parse dataset name, default to template_id if not specified
        self._dataset = writer.get("dataset", template_id)
        self._template_id = template_id

    @property
    def dataset(self) -> str:
        """Get the output dataset name.

        Returns:
            The dataset name. Falls back to template_id if not explicitly set.
        """
        return self._dataset if self._dataset else self._template_id

    @dataset.setter
    def dataset(self, value: str) -> None:
        """Set the output dataset name.

        Args:
            value: The dataset name to use for output.
        """
        self._dataset = value

    @property
    def layer(self) -> DataLayer:
        """Get the data layer for this writer.

        Returns:
            The DataLayer enum value.
        """
        return self._layer

    @layer.setter
    def layer(self, value: DataLayer | str) -> None:
        """Set the data layer for this writer.

        Args:
            value: Either a DataLayer enum or string representation.
        """
        if isinstance(value, str):
            self._layer = DataLayer.from_string(value)
        else:
            self._layer = value


logger = logging.getLogger(__name__)


def _extract_status_code_from_exception(err: Exception) -> int | None:
    """Extract HTTP status code from a nested exception chain.

    Parses patterns like ``status_code = 404`` from exception messages
    in the full chain (__cause__, __context__).

    Args:
        err: The exception to inspect.

    Returns:
        The HTTP status code as integer, or None if not found.
    """
    import re

    current: BaseException | None = err
    while current is not None:
        match = re.search(r"status_code\s*=\s*(\d+)", str(current))
        if match:
            return int(match.group(1))
        current = current.__cause__ or current.__context__
    return None


def _is_retriable_failure(
    err: Exception,
    status_code: int | None,
    retry_on_status_codes: list[int],
    retry_on_download_exception: bool,
) -> bool:
    """Determine if a failure is transient and should be retried.

    Implements RTRY-002 and RTRY-003 from the retry specification.

    Args:
        err: The exception that occurred.
        status_code: Extracted HTTP status code or None.
        retry_on_status_codes: List of transient HTTP status codes.
        retry_on_download_exception: Whether to retry generic
            DownloadExceptions without status codes.

    Returns:
        True if the failure is retriable, False otherwise.
    """
    from .exceptions import (
        CorruptedContentException,
        DownloadException,
        DuplicatedFolderException,
        InvalidContentException,
        NoDataException,
    )

    # RTRY-003: Non-retriable exception types
    _non_retriable = (
        InvalidContentException
        | CorruptedContentException
        | DuplicatedFolderException
        | NoDataException
    )
    if isinstance(err, _non_retriable):
        return False
    cause = err.__cause__
    if isinstance(cause, _non_retriable):
        return False

    # RTRY-002: Retry on transient HTTP status codes
    if status_code is not None:
        return status_code in retry_on_status_codes

    # Retry on DownloadException when configured
    is_dl_exc = isinstance(err, DownloadException) or (
        cause is not None and isinstance(cause, DownloadException)
    )
    return retry_on_download_exception if is_dl_exc else False


class MarketDataDownloader:
    """Configuration for downloading market data from remote sources.

    Defines URL patterns, download functions, and file format handling.

    Attributes:
        download_delay: Delay in seconds between consecutive downloads.
            Used to avoid rate limiting on APIs that restrict request frequency.
            Default is 0 (no delay).
        retry_attempts: Number of additional attempts after the first failure.
            Total attempts = 1 + retry_attempts. Default is 0 (no retries).
        retry_delay: Initial delay in seconds before retry #1. Default is 0.0.
        retry_backoff: Multiplier applied after each failed retry
            (delay = delay * retry_backoff). Must be >= 1.0. Default is 1.0.
        retry_on_status_codes: HTTP status codes considered transient.
            Default is [408, 425, 429, 500, 502, 503, 504].
        retry_on_download_exception: Retry when a DownloadException occurs
            without explicit HTTP status extraction. Default is True.
    """

    _DEFAULT_RETRY_STATUS_CODES: ClassVar[list[int]] = [
        408,
        425,
        429,
        500,
        502,
        503,
        504,
    ]

    def __init__(self, downloader: dict) -> None:
        self.url = None
        self.format = ""
        self.decoded_format = ""
        for n, v in downloader.items():
            self.__dict__[n] = v
        self.args = downloader.get("args", {})
        self.encoding = downloader.get("encoding", "utf-8")
        self.verify_ssl = downloader.get("verify_ssl", True)
        self.download_delay = downloader.get("download_delay", 0)
        # Request timeout (None → downloader default); scalar or (connect, read).
        self.timeout = downloader.get("timeout")
        self.download_function = load_function_by_name(downloader["function"])
        validator: str = downloader.get(
            "validator", "brasa.downloaders.validate_empty_file"
        )
        self.validate_function = load_function_by_name(validator)
        # Failures of this check end as CORRUPTED (retried on the next run).
        retry_validator: str | None = downloader.get("retry_validator")
        self.retry_validate_function = (
            load_function_by_name(retry_validator) if retry_validator else None
        )
        self._extra_key = downloader.get("extra-key")
        if self._extra_key == "date":
            self.extra_key = datetime.now().isoformat()[:10]
        elif self._extra_key == "datetime":
            self.extra_key = datetime.now().isoformat()
        else:
            self.extra_key = ""

        # Retry configuration (REQ-001)
        self.retry_attempts: int = downloader.get("retry_attempts", 0)
        self.retry_delay: float = downloader.get("retry_delay", 0.0)
        self.retry_backoff: float = downloader.get("retry_backoff", 1.0)
        self.retry_on_status_codes: list[int] = downloader.get(
            "retry_on_status_codes", self._DEFAULT_RETRY_STATUS_CODES
        )
        self.retry_on_download_exception: bool = downloader.get(
            "retry_on_download_exception", True
        )
        self._validate_retry_config()

    def _validate_retry_config(self) -> None:
        """Validate retry configuration values.

        Raises:
            ValueError: If any retry configuration value is invalid.
        """
        if self.retry_attempts < 0:
            raise ValueError(f"retry_attempts must be >= 0, got {self.retry_attempts}")
        if self.retry_delay < 0:
            raise ValueError(f"retry_delay must be >= 0, got {self.retry_delay}")
        if self.retry_backoff < 1.0:
            raise ValueError(f"retry_backoff must be >= 1.0, got {self.retry_backoff}")
        for code in self.retry_on_status_codes:
            if not (100 <= code <= 599):
                raise ValueError(
                    f"retry_on_status_codes values must be in [100, 599], got {code}"
                )

    def download_args(self, **kwargs) -> dict:
        """Prepare download arguments by merging defaults with provided kwargs."""
        args = {}
        for key, val in self.args.items():
            if key in kwargs:
                args[key] = kwargs[key]
            elif val is not None:
                args[key] = val
            else:
                raise ValueError(f"Missing argument {key}")
        return args

    def download(
        self,
        on_attempt_failure: Any | None = None,
        acquisition_function: Any | None = None,
        retry_attempts: int | None = None,
        **kwargs,
    ) -> tuple[IO | None, Any, dict]:
        """Execute the download with optional retry policy.

        When retry_attempts > 0, transient failures are retried using
        an exponential-backoff strategy controlled by retry_delay and
        retry_backoff.  Non-retriable exceptions (InvalidContentException,
        CorruptedContentException, DuplicatedFolderException) propagate
        immediately (RTRY-003).

        Args:
            on_attempt_failure: Optional callback invoked after each
                failed retriable attempt **before** the next retry.
                Signature: ``(attempt: int, err: Exception,
                status_code: int | None) -> None``.
            acquisition_function: Optional override for the download function.
                When provided, it is called instead of ``self.download_function``.
                ``self.download_function`` is never reassigned.
            retry_attempts: Override for the number of retry attempts. When
                provided, it replaces ``self.retry_attempts`` for this call only.
            **kwargs: Arguments to pass to the download function.

        Returns:
            Tuple of (file pointer, response object, retry_info).
            retry_info is a dict with keys:
            - ``attempts_used``: Number of retries executed (0 = first try ok).
            - ``attempts_configured``: Value of ``retry_attempts``.
            - ``success_on_attempt``: 1-based attempt that succeeded, or None.

        Raises:
            DownloadException: If download fails after all retry attempts.
        """
        from .exceptions import (
            CorruptedContentException,
            DownloadException,
            DuplicatedFolderException,
            InvalidContentException,
            NoDataException,
        )

        args = self.download_args(**kwargs)
        effective_retry = (
            retry_attempts if retry_attempts is not None else self.retry_attempts
        )
        max_attempts = 1 + effective_retry
        current_delay = self.retry_delay

        last_err: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            fp: IO | None = None
            response: Any = None
            caught_err: Exception | None = None

            try:
                acquire = acquisition_function or self.download_function
                fp, response = acquire(self, **args)
            except Exception as err:
                caught_err = err

            # --- Soft failure: fp is None — never retry ---
            if caught_err is None and fp is None:
                raise DownloadException("Download returned null file pointer.")

            # --- Exception-based failure ---
            if caught_err is not None:
                # RTRY-003: non-retriable exceptions propagate immediately, without wrapping
                if isinstance(
                    caught_err,
                    (
                        InvalidContentException,
                        CorruptedContentException,
                        DuplicatedFolderException,
                        NoDataException,
                    ),
                ):
                    raise caught_err

                last_err = caught_err
                wrapped = (
                    caught_err
                    if isinstance(caught_err, DownloadException)
                    else DownloadException("Problem downloading data.")
                )
                if not isinstance(caught_err, DownloadException):
                    wrapped.__cause__ = caught_err

                status_code = _extract_status_code_from_exception(wrapped)
                retriable = _is_retriable_failure(
                    wrapped,
                    status_code,
                    self.retry_on_status_codes,
                    self.retry_on_download_exception,
                )

                if not retriable or attempt == max_attempts:
                    if isinstance(caught_err, DownloadException):
                        raise caught_err
                    raise wrapped from caught_err

                # RSTS-005: persist intermediate failed attempt
                if on_attempt_failure is not None:
                    on_attempt_failure(attempt, wrapped, status_code)

                logger.info(
                    "Download attempt %d/%d failed "
                    "(status_code=%s), retrying in %.1fs: %s",
                    attempt,
                    max_attempts,
                    status_code,
                    current_delay,
                    str(last_err),
                )
                if current_delay > 0:
                    # jitter avoids thundering-herd retries across a batch
                    time.sleep(current_delay * random.uniform(0.5, 1.5))
                current_delay *= self.retry_backoff
                continue

            # --- Success ---
            if attempt > 1:
                logger.info(
                    "Download succeeded on attempt %d/%d",
                    attempt,
                    max_attempts,
                )
            retry_info = {
                "attempts_used": attempt - 1,
                "attempts_configured": effective_retry,
                "success_on_attempt": attempt,
            }
            return fp, response, retry_info

        # Should never reach here, but satisfy type checker
        raise DownloadException("Problem downloading data.") from last_err

    def validate(self, fname: str) -> None:
        """Validate a downloaded file."""
        return self.validate_function(fname)

    def retry_validate(self, fname: str) -> None:
        """Run the ``retry_validator:`` check on a downloaded file, if declared."""
        if self.retry_validate_function is not None:
            self.retry_validate_function(fname)


class MarketDataTemplate:
    """Main template class that loads and represents a complete data source configuration.

    Loads a YAML template file and creates appropriate reader, writer, and downloader
    configurations.
    """

    def __init__(self, template_path) -> None:
        self.template_path = template_path
        self.has_reader = False
        self.has_downloader = False
        self.has_parts = False
        self.id = ""
        self.is_etl = False
        self.template = self.load_template()

    def _process_template_section(
        self, section_name: str, section_data: Any, template: dict
    ) -> None:
        """Process a single section of the template configuration."""
        self.__dict__[section_name] = section_data

        if section_name == "downloader":
            self.has_downloader = True
            self.downloader = MarketDataDownloader(section_data)
        elif section_name == "importer":
            self.has_downloader = True
            section_data.setdefault("function", "brasa.downloaders.local_file_import")
            self.downloader = MarketDataDownloader(section_data)
        elif section_name == "reader":
            self.has_reader = True
            self.reader = MarketDataReader(section_data, template_id=self.id)
        elif section_name == "writer":
            self.writer = MarketDataWriter(section_data, template_id=self.id)
        elif section_name == "fields":
            self._process_fields(section_data)
        elif section_name == "datasets":
            self._process_datasets(section_data)
        elif section_name == "parts":
            self.has_parts = True
            self.parts = section_data
        elif section_name == "etl":
            self.etl = MarketDataETL(section_data, template["id"])
            self.is_etl = True
        elif section_name == "update":
            self._process_update(section_data)

    def _process_update(self, update_data: dict) -> None:
        """Process the update section of the template.

        Validates the strategy field if present.

        Args:
            update_data: The update configuration dict.

        Raises:
            ValueError: If strategy is not a valid UpdateStrategy.
        """
        from .update_strategy import UpdateStrategy

        self.update = update_data

        if "strategy" in update_data:
            strategy_str = update_data["strategy"]
            # Validate that it's a known strategy
            valid_strategies = {s.value for s in UpdateStrategy}
            if strategy_str not in valid_strategies:
                raise ValueError(
                    f"Unknown update strategy '{strategy_str}' in template {self.id}. "
                    f"Valid strategies: {', '.join(sorted(valid_strategies))}"
                )

    def _process_fields(self, fields_data: list) -> None:
        """Process the fields section of the template."""
        valid_fields = [f for f in fields_data if f.get("name") is not None]
        flds = [Field.from_dict(f) for f in valid_fields]
        fs = Fieldset()
        fs.add_fields(*flds)
        self.fields = fs

    def _process_datasets(self, datasets_data: dict) -> None:
        """Process the datasets section of the template."""
        self.datasets = {}
        for dataset_name, dataset_config in datasets_data.items():
            tag = dataset_config.get("tag", dataset_name)
            raw_fields = dataset_config.get("fields", [])
            valid_fields = [f for f in raw_fields if f.get("name") is not None]
            flds = [Field.from_dict(f) for f in valid_fields]
            fs = Fieldset()
            fs.add_fields(*flds)
            self.datasets[dataset_name] = DatasetConfig(
                name=dataset_name,
                tag=tag,
                fields=fs,
                validations=dataset_config.get("validations"),
            )
        # Clear top-level fields when using datasets
        self.fields = None

    def load_template(self) -> dict:
        """Load and parse the YAML template file."""
        with Path(self.template_path).open(encoding="utf-8") as f:
            template = yaml.safe_load(f)

        # First pass: extract the template ID
        self.id = template.get("id", "")

        # Initialize datasets to None
        self.datasets: dict[str, DatasetConfig] | None = None

        # Second pass: process all template sections
        for section_name, section_data in template.items():
            self._process_template_section(section_name, section_data, template)

        # Ensure writer exists with appropriate default layer
        if not hasattr(self, "writer") or self.writer is None:
            # Create default writer based on template type
            default_writer_config: dict = {"partitioning": []}
            self.writer = MarketDataWriter(default_writer_config, template_id=self.id)

        # If ETL template without explicit layer, default to staging
        has_explicit_layer = "writer" in template and "layer" in template.get(
            "writer", {}
        )
        if (
            self.is_etl
            and self.writer._layer == DEFAULT_LAYER
            and not has_explicit_layer
        ):
            self.writer._layer = DEFAULT_ETL_LAYER

        # Configure reader with fields/datasets/parts
        if self.has_reader:
            if self.has_parts:
                self.reader.set_parts(self.parts)
            elif self.datasets is not None:
                self.reader.set_datasets(self.datasets)
            else:
                self.reader.set_fields(self.fields)
        return template


# Module-level cache for loaded templates
_template_cache: dict[str, MarketDataTemplate] = {}


# Folders already warned about (one warning per folder per process).
_warned_folders: set[Path] = set()

# Any of these makes a directory a template folder, even without templates/.
_FOLDER_PARTS = ("templates", "plans", "validations", "steps.py", "steps", "brasa.toml")


NO_TEMPLATE_FOLDERS = (
    "No template folders configured. Run `brasa init` or set BRASA_TEMPLATE_PATH."
)


def _configured_entries() -> list[Path]:
    """Return the configured template folder paths, in priority order.

    ``BRASA_TEMPLATE_PATH`` entries come first, then the ``template_path``
    entries from the user config file (both split on ``os.pathsep``, in listed
    order). Entries are expanded (``~`` and ``$VARS``); they may not exist.

    Returns:
        The configured paths.
    """
    chunks = [
        os.environ.get("BRASA_TEMPLATE_PATH", ""),
        str(load_config().get("template_path", "")),
    ]
    return [
        Path(os.path.expandvars(e)).expanduser()
        for chunk in chunks
        for e in chunk.split(os.pathsep)
        if e
    ]


def _get_template_roots() -> list[Path]:
    """Return the configured template folders that exist, in priority order.

    Non-existent directories are skipped, and roots are de-duplicated by
    resolved absolute path (first occurrence wins).

    Returns:
        Existing template folder roots, highest priority first.
    """
    roots: list[Path] = []
    seen: set[Path] = set()
    for path in _configured_entries():
        if not path.is_dir():
            continue
        resolved = path.resolve()
        if resolved in seen:
            continue
        seen.add(resolved)
        roots.append(path)
    return roots


def missing_template_folders() -> list[Path]:
    """Return the configured template folders that don't exist.

    They are skipped when templates load; ``brasa info`` and the
    no-folder error name them.

    Returns:
        The missing paths, in priority order.
    """
    return [path for path in _configured_entries() if not path.is_dir()]


@dataclass(frozen=True)
class TemplateFolder:
    """A template folder and the status of its ``brasa.toml``.

    Attributes:
        root: The folder itself.
        templates_dir: Where templates are read from: ``root/templates`` when
            it exists, else None.
        name: The ``name`` declared in ``brasa.toml``, if any.
        requires: The ``requires-brasa`` specifier from ``brasa.toml``, if any.
        error: A printable problem (bad manifest or version mismatch), if any.
    """

    root: Path
    templates_dir: Path | None
    name: str | None = None
    requires: str | None = None
    error: str | None = None


def _read_manifest(root: Path) -> tuple[str | None, str | None, str | None]:
    """Read ``root/brasa.toml`` and check it against the installed version.

    Args:
        root: The template folder.

    Returns:
        ``(name, requires, error)``; all None when the folder has no manifest.
    """
    manifest = root / "brasa.toml"
    if not manifest.is_file():
        return None, None, None
    try:
        data = tomllib.loads(manifest.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as exc:
        return None, None, f"{manifest}: invalid TOML ({exc})"
    name = data["name"] if isinstance(data.get("name"), str) else None
    value = data.get("requires-brasa")
    if value is None:
        return name, None, f"{manifest}: missing 'requires-brasa'"
    try:
        spec = SpecifierSet(value) if isinstance(value, str) and value.strip() else None
    except InvalidSpecifier:
        spec = None
    if spec is None:
        return name, None, f"{manifest}: invalid 'requires-brasa' value {value!r}"
    version = package_version()
    if not spec.contains(version, prereleases=True):
        return (
            name,
            value,
            f"Template folder {root} requires brasa {value} (installed: {version}). "
            f"Upgrade with `pip install -U {DISTRIBUTION}`, or update the templates "
            "in that folder.",
        )
    return name, value, None


def get_template_folders() -> list[TemplateFolder]:
    """Return the template folders in priority order, with manifest status.

    Never raises for a bad or mismatched ``brasa.toml``: the problem goes in
    the folder's ``error`` so that ``brasa info`` can show it. Loading
    templates raises it (see :func:`_discover_templates`).

    Returns:
        One :class:`TemplateFolder` per existing folder, highest priority first.
    """
    folders: list[TemplateFolder] = []
    for root in _get_template_roots():
        templates_dir: Path | None = root / "templates"
        if not templates_dir.is_dir():
            templates_dir = None
            looks_like_folder = any((root / p).exists() for p in _FOLDER_PARTS)
            if not looks_like_folder and root not in _warned_folders:
                _warned_folders.add(root)
                n = len(list(root.glob("*.yaml")))
                hint = (
                    f" (found {n} .yaml file(s) at its top level: move them into "
                    f"{root / 'templates'})"
                    if n
                    else ""
                )
                logger.warning(
                    "Template folder %s has no templates/ subfolder; "
                    "no templates loaded from it%s",
                    root,
                    hint,
                )
        name, requires, error = _read_manifest(root)
        folders.append(TemplateFolder(root, templates_dir, name, requires, error))
    return folders


@dataclass(frozen=True)
class TemplateEntry:
    """A discovered template and where it came from.

    Attributes:
        name: The template name (YAML file stem).
        path: The winning YAML file that will be loaded for this name.
        source: The template folder the winner came from.
        shadows: True when a lower-priority folder also defines this name
            (display-only; never affects which file loads).
        source_name: The ``name`` from the source folder's ``brasa.toml``.
    """

    name: str
    path: Path
    source: Path
    shadows: bool
    source_name: str | None = None


def _checked_folders() -> list[TemplateFolder]:
    """Return the template folders, raising if any of them has an error.

    Raises:
        TemplateFolderError: When no template folder exists (naming any
            configured folder that is missing), or with all folder errors
            (bad or mismatched ``brasa.toml``), one per line.
    """
    folders = get_template_folders()
    if not folders:
        missing = missing_template_folders()
        detail = (
            "\nConfigured but not found: " + ", ".join(map(str, missing))
            if missing
            else ""
        )
        raise TemplateFolderError(NO_TEMPLATE_FOLDERS + detail)
    errors = [f.error for f in folders if f.error]
    if errors:
        raise TemplateFolderError("\n".join(errors))
    return folders


# Custom step modules already imported, by resolved file path.
_loaded_step_files: set[Path] = set()


def _import_steps(path: Path) -> None:
    """Import one custom steps module under a unique module name.

    Args:
        path: A folder's ``steps.py`` or ``steps/__init__.py``.

    Raises:
        TemplateFolderError: If the import fails (a syntax error, a step name
            that is already registered, ...); the message names the file.
    """
    digest = hashlib.sha256(str(path.parent.resolve()).encode()).hexdigest()[:12]
    name = f"brasa_user_steps_{digest}"
    package = path.name == "__init__.py"
    spec = importlib.util.spec_from_file_location(
        name, path, submodule_search_locations=[str(path.parent)] if package else None
    )
    if spec is None or spec.loader is None:
        raise TemplateFolderError(f"Failed to import custom steps from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except Exception as exc:
        del sys.modules[name]
        raise TemplateFolderError(
            f"Failed to import custom steps from {path}: {exc}"
        ) from exc


def _load_folder_steps(folders: list[TemplateFolder]) -> None:
    """Import each folder's ``steps.py`` and ``steps/`` package, once per process.

    Importing runs the modules' ``@StepRegistry.register`` decorators, so
    their steps become available to templates. A failed import is retried
    (and fails again) on the next discovery.

    Args:
        folders: The template folders, in priority order.
    """
    for folder in folders:
        for path in (folder.root / "steps.py", folder.root / "steps" / "__init__.py"):
            key = path.resolve()
            if path.is_file() and key not in _loaded_step_files:
                _import_steps(path)
                _loaded_step_files.add(key)


def _discover_templates() -> dict[str, TemplateEntry]:
    """Discover templates across all template folders, first folder wins.

    Templates are read from each folder's ``templates/`` subfolder,
    recursively, skipping any path with a ``legacy`` component below it. The first folder to define a name wins; a
    later folder defining the same name flips the winner's ``shadows``.

    Returns:
        Mapping of template name to its winning :class:`TemplateEntry`.

    Raises:
        TemplateFolderError: If a folder's ``brasa.toml`` is invalid or does
            not accept the installed version, or a folder defines the same
            template name twice.
    """
    folders = _checked_folders()
    _load_folder_steps(folders)
    winners: dict[str, TemplateEntry] = {}
    for folder in folders:
        if folder.templates_dir is None:
            continue
        local: dict[str, Path] = {}
        for f in sorted(folder.templates_dir.rglob("*.yaml")):
            # Kept as a feature: `legacy` path components below the templates
            # dir are never discovered — park WIP/retired templates there.
            if "legacy" in f.relative_to(folder.templates_dir).parts:
                continue
            name = f.stem
            if name in local:
                raise TemplateFolderError(
                    f"Duplicate template name '{name}' in template folder "
                    f"{folder.root}: {local[name]} and {f}"
                )
            local[name] = f
            existing = winners.get(name)
            if existing is None:
                winners[name] = TemplateEntry(
                    name=name,
                    path=f,
                    source=folder.root,
                    shadows=False,
                    source_name=folder.name,
                )
            elif not existing.shadows:
                winners[name] = replace(existing, shadows=True)
    return winners


def list_templates() -> list[str]:
    """List all available template names.

    Returns:
        Sorted list of template names (without .yaml extension), discovered
        across the template folders.
    """
    return sorted(_discover_templates())


def list_template_sources() -> list[TemplateEntry]:
    """Return discovered template entries, sorted by name.

    Returns:
        One :class:`TemplateEntry` per template name, for provenance display.
    """
    return [entry for _, entry in sorted(_discover_templates().items())]


@dataclass(frozen=True)
class PlanEntry:
    """A discovered download plan and where it came from.

    Attributes:
        name: The plan name (YAML file stem).
        path: The winning plan file.
        source: The template folder the winner came from.
        shadows: True when a lower-priority folder also has this plan name.
        source_name: The ``name`` from the source folder's ``brasa.toml``.
    """

    name: str
    path: Path
    source: Path
    shadows: bool
    source_name: str | None = None


def _discover_plans() -> dict[str, PlanEntry]:
    """Discover download plans in each folder's ``plans/``, first folder wins.

    Returns:
        Mapping of plan name to its winning :class:`PlanEntry`.

    Raises:
        TemplateFolderError: If a folder's ``brasa.toml`` is invalid or does
            not accept the installed version.
    """
    winners: dict[str, PlanEntry] = {}
    for folder in _checked_folders():
        for f in sorted((folder.root / "plans").glob("*.yaml")):
            existing = winners.get(f.stem)
            if existing is None:
                winners[f.stem] = PlanEntry(f.stem, f, folder.root, False, folder.name)
            elif not existing.shadows:
                winners[f.stem] = replace(existing, shadows=True)
    return winners


def list_plan_sources() -> list[PlanEntry]:
    """Return the discovered download plans, sorted by name.

    Returns:
        One :class:`PlanEntry` per plan name.
    """
    return [entry for _, entry in sorted(_discover_plans().items())]


def find_plan(name: str) -> Path:
    """Return the file of the download plan called ``name``.

    Args:
        name: The plan name (file stem in a folder's ``plans/``).

    Returns:
        Path of the winning plan file.

    Raises:
        ValueError: If no template folder has a plan with that name.
    """
    plans = _discover_plans()
    if name in plans:
        return plans[name].path
    hint = (
        f"Available plans: {', '.join(sorted(plans))}"
        if plans
        else "No plans found in the template folders."
    )
    raise ValueError(f"Download plan '{name}' not found. {hint}")


def clear_template_cache() -> None:
    """Clear all cached templates.

    Useful for development and testing when templates are modified.
    """
    _template_cache.clear()
    _warned_folders.clear()


def retrieve_template(template_name: str) -> MarketDataTemplate:
    """Load a template by name from the discovered template roots.

    Templates are cached after first load. Use clear_template_cache() to
    clear all cached templates.

    Args:
        template_name: Name of the template (without .yaml extension).

    Returns:
        Loaded MarketDataTemplate instance.

    Raises:
        ValueError: If the template is not found or if the template ID
            does not match the filename.
    """
    if template_name in _template_cache:
        return _template_cache[template_name]

    entry = _discover_templates().get(template_name)
    if entry is None:
        available = list_templates()
        available_str = ", ".join(available[:10])
        if len(available) > 10:
            available_str += f", ... ({len(available)} total)"
        raise ValueError(
            f"Template '{template_name}' not found. "
            f"Available templates: {available_str}"
        )

    template = MarketDataTemplate(entry.path)

    # Validate that template ID matches filename
    if template.id != template_name:
        raise ValueError(
            f"Template ID mismatch: file '{template_name}.yaml' has id '{template.id}'. "
            f"The template ID must match the filename."
        )

    _template_cache[template_name] = template
    return template

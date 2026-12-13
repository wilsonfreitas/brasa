"""retry_validator: downloader tag whose failures end as CORRUPTED (WIL-261)."""

import io
import zipfile
from pathlib import Path

import pytest

import brasa
from brasa.downloaders import (
    validate_empty_file,
    validate_json_empty_file,
    validate_zip_members,
)
from brasa.engine.cache import CacheManager, CacheMetadata
from brasa.engine.download import _validate_downloaded_files
from brasa.engine.exceptions import CorruptedContentException, InvalidContentException
from brasa.engine.template import MarketDataTemplate, _template_cache
from brasa.util import DownloadArgs

TPL_ID = "test-retry-validator"


def _zip_bytes(name: str, content: bytes) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(name, content)
    return buf.getvalue()


def _truncated_zip_bytes() -> bytes:
    data = _zip_bytes("BVBG.028.xml", b"<a>" + b"x" * 4000 + b"</a>")
    return data[: len(data) // 2]


@pytest.fixture
def make_template(tmp_path):
    def _make(extra: str = "") -> MarketDataTemplate:
        tpl_yaml = tmp_path / f"{TPL_ID}.yaml"
        tpl_yaml.write_text(
            f"id: {TPL_ID}\n"
            "downloader:\n"
            "  function: brasa.downloaders.simple_download\n"
            "  url: http://example.invalid\n"
            "  format: zip\n"
            f"{extra}"
            "  args:\n"
            "    refdate: ~\n"
        )
        template = MarketDataTemplate(str(tpl_yaml))
        _template_cache[TPL_ID] = template
        return template

    yield _make
    _template_cache.pop(TPL_ID, None)


RETRY = "  retry_validator: brasa.downloaders.validate_zip_members\n"


def _cache_file(name: str, content: bytes) -> str:
    """Write a file under the cache root and return its relative path."""
    man = CacheManager()
    rel = str(Path("raw") / TPL_ID / "wil261" / name)
    target = Path(man.cache_path(rel))
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)
    return rel


def test_retry_validator_loaded_when_declared(make_template):
    template = make_template(RETRY)
    assert template.downloader.retry_validate_function is validate_zip_members


def test_retry_validator_absent_is_none_and_default_validator_kept(make_template):
    template = make_template()
    assert template.downloader.retry_validate_function is None
    assert template.downloader.validate_function is validate_empty_file


def test_validate_downloaded_files_retry_failure_raises_corrupted(make_template):
    template = make_template(RETRY)
    rel = _cache_file("IN261126.zip", _truncated_zip_bytes())
    with pytest.raises(
        CorruptedContentException, match="^Downloaded content is corrupted for"
    ):
        _validate_downloaded_files(template, [rel], CacheManager())


def test_retry_validator_runs_before_validator(make_template):
    template = make_template(
        RETRY + "  validator: brasa.downloaders.validate_json_empty_file\n"
    )
    assert template.downloader.validate_function is validate_json_empty_file
    rel = _cache_file("IN261126.zip", _truncated_zip_bytes())
    with pytest.raises(CorruptedContentException):
        _validate_downloaded_files(template, [rel], CacheManager())


def test_validator_failure_still_invalid(make_template):
    template = make_template(RETRY)
    rel = _cache_file("data.txt", b"")
    with pytest.raises(InvalidContentException):
        _validate_downloaded_files(template, [rel], CacheManager())


def test_import_broken_inner_zip_is_corrupted_then_retried(make_template, tmp_path):
    make_template(RETRY)
    broken = tmp_path / "broken.zip"
    broken.write_bytes(_zip_bytes("IN261126.zip", _truncated_zip_bytes()))
    good = tmp_path / "good.zip"
    good.write_bytes(_zip_bytes("data.xml", b"<a>ok</a>"))

    report = brasa.import_marketdata(
        TPL_ID, path=str(broken), refdate="2026-11-26", verbosity=brasa.Verbosity.QUIET
    )
    assert [r.status.name for r in report.results] == ["CORRUPTED"]

    cache = CacheManager()
    meta = CacheMetadata(TPL_ID)
    meta.extra_key = ""
    meta.download_args = DownloadArgs({"refdate": "2026-11-26"})
    assert cache.get_last_download_status(meta)["code"] == "C"
    assert not cache.has_meta(meta)

    report = brasa.import_marketdata(
        TPL_ID, path=str(good), refdate="2026-11-26", verbosity=brasa.Verbosity.QUIET
    )
    assert [r.status.name for r in report.results] == ["PASSED"]

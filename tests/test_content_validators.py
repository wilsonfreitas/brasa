"""Typed exceptions for content validation and parser failures (audit Q2.7)."""

import io
import zipfile

import pytest

from brasa.downloaders.helpers import (
    validate_empty_file,
    validate_json_empty_file,
    validate_zip_members,
)
from brasa.engine.exceptions import CorruptedContentException, InvalidContentException


def test_validate_empty_file_raises_invalid_content(tmp_path):
    f = tmp_path / "empty.bin"
    f.write_bytes(b"")
    with pytest.raises(InvalidContentException):
        validate_empty_file(str(f))


def test_validate_empty_file_passes_on_content(tmp_path):
    f = tmp_path / "data.bin"
    f.write_bytes(b"x")
    validate_empty_file(str(f))


def test_validate_json_empty_file_raises_invalid_content(tmp_path):
    for content in (b"", b"{}", b"[]"):
        f = tmp_path / "data.json"
        f.write_bytes(content)
        with pytest.raises(InvalidContentException):
            validate_json_empty_file(str(f))


def test_validate_json_empty_file_passes_on_content(tmp_path):
    f = tmp_path / "data.json"
    f.write_bytes(b'{"a": 1}')
    validate_json_empty_file(str(f))


def test_validate_json_empty_results_raises_invalid_content(tmp_path):
    for content in (
        b'{"page": {"totalPages": 1}, "results": []}',
        b'{"page": {"totalPages": 1}, "results": null}',
    ):
        f = tmp_path / "data.json"
        f.write_bytes(content)
        with pytest.raises(InvalidContentException):
            validate_json_empty_file(str(f))


def test_validate_json_non_empty_results_passes(tmp_path):
    f = tmp_path / "data.json"
    f.write_bytes(b'{"results": [{"a": 1}]}')
    validate_json_empty_file(str(f))


def test_validate_json_without_results_key_passes(tmp_path):
    for content in (b'{"a": 1}', b'[{"a": 1}]'):
        f = tmp_path / "data.json"
        f.write_bytes(content)
        validate_json_empty_file(str(f))


def _zip_bytes() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("BVBG.028.xml", "<a>" + "x" * 4000 + "</a>")
    return buf.getvalue()


def _truncated_zip_bytes() -> bytes:
    data = _zip_bytes()
    return data[: len(data) // 2]


def test_validate_zip_members_truncated_zip_raises(tmp_path):
    f = tmp_path / "IN261126.zip"
    f.write_bytes(_truncated_zip_bytes())
    with pytest.raises(
        CorruptedContentException, match="inner zip IN261126.zip is broken"
    ):
        validate_zip_members(str(f))


def test_validate_zip_members_truncated_zip_without_zip_name_raises(tmp_path):
    f = tmp_path / "data.bin"
    f.write_bytes(_truncated_zip_bytes())
    with pytest.raises(CorruptedContentException):
        validate_zip_members(str(f))


def test_validate_zip_members_zip_name_not_a_zip_raises(tmp_path):
    f = tmp_path / "PR261201.zip"
    f.write_bytes(b"<html>error</html>")
    with pytest.raises(CorruptedContentException):
        validate_zip_members(str(f))


def test_validate_zip_members_valid_zip_passes(tmp_path):
    f = tmp_path / "inner.zip"
    f.write_bytes(_zip_bytes())
    validate_zip_members(str(f))


def test_validate_zip_members_plain_file_passes(tmp_path):
    f = tmp_path / "BVBG.028.xml"
    f.write_bytes(b"<?xml version='1.0'?><a/>")
    validate_zip_members(str(f))
    empty = tmp_path / "empty.txt"
    empty.write_bytes(b"")
    validate_zip_members(str(empty))

import gzip
from io import BytesIO
from unittest.mock import Mock

import pytest
import requests
from urllib3.response import HTTPResponse

from openeo.rest import OpenEoApiPlainError, OpenEoRestError
from openeo.rest._connection import RestApiConnection

URL = "https://example.invalid/result"


def response(status, body=b"", **headers):
    result = requests.Response()
    result.status_code = status
    result.headers.update(headers)
    result.raw = BytesIO(body)
    return result


def download(target, *responses, ranged=True, size=7, encoding=None):
    session = requests.Session()
    session.trust_env = False
    headers = {"Accept-Ranges": "bytes", "Content-Length": str(size)} if ranged else {}
    if encoding:
        headers["Content-Encoding"] = encoding
    session.send = Mock(side_effect=[response(200, **headers), *responses])
    connection = RestApiConnection(URL, session=session)
    connection.download_url(URL, target, range_size=4, chunk_size=2)
    assert all(call.kwargs["stream"] for call in session.send.call_args_list)
    return [call.args[0].headers.get("Range") for call in session.send.call_args_list[1:]]


def test_download_ranges(tmp_path):
    target = tmp_path / "result"
    first = response(206, b"0123", **{"Content-Range": "bytes 0-3/7"})
    last = response(206, b"456", **{"content-range": "Bytes 4-6/7"})
    assert download(target, first, last) == ["bytes=0-3", "bytes=4-6"]
    assert target.read_bytes() == b"0123456"


@pytest.mark.parametrize("after_partial", [False, True])
def test_download_range_ignored(tmp_path, after_partial):
    target = tmp_path / "result"
    first = response(206, b"0123", **{"Content-Range": "bytes 0-3/7"}) if after_partial else response(200, b"0123456")
    ranges = download(target, first, response(200, b"0123456"))
    assert ranges == (["bytes=0-3", "bytes=4-6"] if after_partial else ["bytes=0-3"])
    assert target.read_bytes() == b"0123456"


@pytest.mark.parametrize(
    "status, content_range, body",
    [
        (204, None, b""),
        (206, None, b"456"),
        (206, "bytes 3-5/7", b"456"),
        (206, "bytes 4-6/8", b"456"),
        (206, "bytes 4-6/7", b"45"),
        (206, "bytes 4-6/7", b"4567"),
        (200, None, b"012345"),
        (200, None, b"01234567"),
    ],
)
def test_download_invalid_range(tmp_path, status, content_range, body):
    first = response(206, b"0123", **{"Content-Range": "bytes 0-3/7"})
    headers = {"Content-Range": content_range} if content_range else {}
    with pytest.raises(OpenEoRestError):
        download(tmp_path / "result", first, response(status, body, **headers))


def test_download_without_ranges(tmp_path):
    target = tmp_path / "result"
    assert download(target, response(200, b"0123456"), ranged=False) == [None]
    assert target.read_bytes() == b"0123456"


def test_download_empty_file(tmp_path):
    target = tmp_path / "result"
    assert download(target, size=0) == []
    assert target.read_bytes() == b""


def test_download_range_http_error(tmp_path):
    with pytest.raises(OpenEoApiPlainError) as error:
        download(tmp_path / "result", response(416, b"Range Not Satisfiable"))
    assert error.value.http_status_code == 416


@pytest.mark.parametrize("encoded_head", [True, False])
def test_download_encoded_file(tmp_path, encoded_head):
    target = tmp_path / "result"
    body = gzip.compress(b"0123456")
    headers = {"Content-Encoding": "gzip", "Content-Length": str(len(body))}
    full = response(200, **headers)
    full.raw = HTTPResponse(body=BytesIO(body), headers=headers, preload_content=False)
    if encoded_head:
        assert download(target, full, size=len(body), encoding="gzip") == [None]
    else:
        assert download(target, full) == ["bytes=0-3"]
    assert target.read_bytes() == b"0123456"


def test_download_encoded_partial_response(tmp_path):
    partial = response(206, b"0123", **{"Content-Encoding": "gzip", "Content-Range": "bytes 0-3/7"})
    with pytest.raises(OpenEoRestError):
        download(tmp_path / "result", partial)

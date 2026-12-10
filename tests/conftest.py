import os
import socket
from pathlib import Path
from unittest import mock

import pytest

pytest.register_assert_rewrite(
    "openeo.internal.documentation",
)


from openeo.testing.io import TestDataLoader
from openeo.util import ensure_dir

pytest_plugins = "pytester"

# Make tests more predictable and avoid loading real configs in tests.
os.environ["XDG_CONFIG_HOME"] = str(Path(__file__).parent / "data/user_dirs/config")
os.environ["XDG_DATA_HOME"] = str(Path(__file__).parent / "data/user_dirs/data")
# Windows does not use the *nix environment variables XDG_CONFIG_HOME and XDG_DATA_HOME
# It has only one corresponding folder for both config and data: APPDATA
os.environ["APPDATA"] = str(Path(__file__).parent / "data/user_dirs/AppData/Roaming")


@pytest.fixture(autouse=True)
def _fail_fast_dns_for_test_tld(monkeypatch):
    """
    Make DNS lookups of hostnames under the reserved ".test" TLD (RFC 2606) fail immediately,
    instead of waiting on the actual DNS resolver (slow and unpredictable),
    e.g. for code paths that bypass `requests_mock` (like pystac's urllib3 based IO).
    """
    orig_getaddrinfo = socket.getaddrinfo

    def getaddrinfo(host, *args, **kwargs):
        if isinstance(host, (str, bytes)) and (host.decode() if isinstance(host, bytes) else host).endswith(".test"):
            raise socket.gaierror(socket.EAI_NONAME, f"Name or service not known (blocked in tests): {host!r}")
        return orig_getaddrinfo(host, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)


@pytest.fixture
def tmp_openeo_config_home(tmp_path):
    """
    Fixture to set `OPENEO_CONFIG_HOME` env var to temp path,
    which is used as default for get_user_config_dir, get_user_data_dir, AuthConfig, PrivateJsonFile, ...
    """
    path = ensure_dir(Path(str(tmp_path)) / "openeo-conf")
    with mock.patch.dict("os.environ", {"OPENEO_CONFIG_HOME": str(path)}):
        yield path


@pytest.fixture
def test_data() -> TestDataLoader:
    return TestDataLoader(root=Path(__file__).parent / "data")

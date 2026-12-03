from __future__ import annotations

import collections
import json
import re
from typing import (
    Callable,
    Dict,
    Iterable,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Union,
)

from openeo import BatchJob, Connection, DataCube
from openeo.rest.vectorcube import VectorCube
from openeo.testing.stac import StacDummyBuilder
from openeo.utils.http import HTTP_201_CREATED, HTTP_202_ACCEPTED, HTTP_204_NO_CONTENT

OPENEO_BACKEND = "https://openeo.test/"


class OpeneoTestingException(Exception):
    pass


class DummyBackend:
    """
    Dummy backend that handles sync/batch execution requests
    and allows inspection of posted process graphs
    """

    # TODO: move to openeo.testing
    # TODO: unify "batch_jobs", "batch_jobs_full" and "extra_job_metadata_fields"?
    # TODO: unify "sync_requests" and "sync_requests_full"?
    # TODO: support checking bearer token

    __slots__ = (
        "_requests_mock",
        "connection",
        "file_formats",
        "sync_requests",
        "sync_requests_full",
        "batch_jobs",
        "batch_jobs_full",
        "validation_requests",
        "next_result",
        "next_validation_errors",
        "_forced_job_status",
        "_fail_on_job_start",
        "job_status_updater",
        "job_id_generator",
        "extra_job_metadata_fields",
        "next_batch_job_usage",
    )

    # Default result (can serve both as JSON or binary data)
    DEFAULT_RESULT = b'{"what?": "Result data"}'

    def __init__(
        self,
        requests_mock,
        connection: Connection,
    ):
        self._requests_mock = requests_mock
        self.connection = connection
        self.file_formats = {"input": {}, "output": {}}
        self.sync_requests = []
        self.sync_requests_full = []
        self.batch_jobs = {}
        self.batch_jobs_full = {}
        self.validation_requests = []
        self.next_result = self.DEFAULT_RESULT
        self.next_validation_errors = []
        self.extra_job_metadata_fields = []
        self._forced_job_status: Dict[str, str] = {}
        self._fail_on_job_start = {}

        # "usage" metadata to report on finished batch jobs
        self.next_batch_job_usage: dict = {
            "cpu": {"unit": "cpu-seconds", "value": 1234.5},
        }

        # Job status update hook:
        #   callable that is called on starting a job, and getting job metadata
        #   allows to dynamically change how the status of a job evolves
        #   By default: immediately set to "finished" once job is started
        self.job_status_updater = lambda job_id, current_status: "finished"

        # Optional job id generator hook:
        #   callable that generates a job id, e.g. based on the process graph.
        #   When set to None, or the callable returns None, or it returns an existing job id:
        #   things fall back to auto-increment job ids ("job-000", "job-001", "job-002", ...)
        self.job_id_generator: Optional[Callable[[dict], str]] = None

        requests_mock.post(
            connection.build_url("/result"),
            content=self._handle_post_result,
        )
        requests_mock.post(
            connection.build_url("/jobs"),
            content=self._handle_post_jobs,
        )
        requests_mock.post(
            re.compile(connection.build_url(r"/jobs/(job-\d+)/results$")), content=self._handle_post_job_results
        )
        requests_mock.get(re.compile(connection.build_url(r"/jobs/(job-\d+)$")), json=self._handle_get_job)
        requests_mock.get(
            re.compile(connection.build_url(r"/jobs/(job-\d+)/results$")), json=self._handle_get_job_results
        )
        requests_mock.delete(
            re.compile(connection.build_url(r"/jobs/(job-\d+)/results$")), json=self._handle_delete_job_results
        )
        requests_mock.head(
            re.compile(connection.build_url("/jobs/(.*?)/results/result.data$")),
            headers={"Content-Length": "666"}
        )
        requests_mock.get(
            re.compile(connection.build_url("/jobs/(.*?)/results/result.data$")),
            content=self._handle_get_job_result_asset,
        )
        requests_mock.get(
            re.compile(connection.build_url(r"/jobs/(.*?)/logs($|\?.*)")),
            # TODO: need to fine-tune dummy logs?
            json={"logs": [], "links": []},
        )
        requests_mock.post(connection.build_url("/validation"), json=self._handle_post_validation)

    @classmethod
    def at_url(cls, root_url: str, *, requests_mock, capabilities: Optional[dict] = None) -> DummyBackend:
        """
        Factory to build dummy backend from given root URL
        including creation of connection and mocking of capabilities doc
        """
        root_url = root_url.rstrip("/") + "/"
        requests_mock.get(root_url, json=build_capabilities(**(capabilities or {})))
        connection = Connection(root_url)
        return cls(requests_mock=requests_mock, connection=connection)

    def setup_credentials_oidc(self, *, issuer: str = "https://oidc.test", id: str = "oi"):
        self._requests_mock.get(
            self.connection.build_url("/credentials/oidc"),
            json={
                "providers": [
                    {
                        "id": id,
                        "issuer": issuer,
                        "title": id,
                        "scopes": ["openid"],
                    }
                ]
            },
        )
        return self

    def setup_collection(
        self,
        collection_id: str,
        *,
        temporal: Union[bool, Tuple[str, str]] = True,
        bands: Sequence[str] = ("B1", "B2", "B3"),
        spatial_x: Dict | None = None,
        spatial_y: Dict | None = None,
    ):
        # TODO: also mock `/collections` overview
        # TODO: option to override cube_dimensions as a whole, or override dimension names
        cube_dimensions = {
            "x": {"type": "spatial", "axis": "x", **(spatial_x or {})},
            "y": {"type": "spatial", "axis": "y", **(spatial_y or {})},
        }

        if temporal:
            cube_dimensions["t"] = {
                "type": "temporal",
                "extent": temporal if isinstance(temporal, tuple) else [None, None],
            }
        if bands:
            cube_dimensions["bands"] = {"type": "bands", "values": list(bands)}

        self._requests_mock.get(
            self.connection.build_url(f"/collections/{collection_id}"),
            # TODO: add more metadata?
            json={
                "id": collection_id,
                # define temporal  and band dim
                "cube:dimensions": cube_dimensions,
            },
        )
        return self

    def setup_file_format(
        self,
        name: str,
        type: str = "output",
        gis_data_types: Iterable[str] = ("raster",),
        parameters: Optional[dict] = None,
    ):
        self.file_formats[type][name] = {
            "title": name,
            "gis_data_types": list(gis_data_types),
            "parameters": parameters or {},
        }
        self._requests_mock.get(self.connection.build_url("/file_formats"), json=self.file_formats)
        return self

    def _handle_post_result(self, request, context):
        """handler of `POST /result` (synchronous execute)"""
        post_data = request.json()
        pg = post_data["process"]["process_graph"]
        self.sync_requests_full.append(post_data)
        self.sync_requests.append(pg)
        result = self.next_result
        if isinstance(result, (dict, list)):
            result = json.dumps(result).encode("utf-8")
        elif isinstance(result, str):
            result = result.encode("utf-8")
        assert isinstance(result, bytes)
        # TODO: also allow customization of request id like `job_id_generator`?
        context.headers["OpenEO-Identifier"] = f"r-{len(self.sync_requests):03d}"
        return result

    def _handle_post_jobs(self, request, context):
        """handler of `POST /jobs` (create batch job)"""
        post_data = request.json()
        pg = post_data["process"]["process_graph"]

        # Generate (new) job id
        job_id = self.job_id_generator and self.job_id_generator(process_graph=pg)
        if not job_id or job_id in self.batch_jobs:
            # As fallback: use auto-increment job ids ("job-000", "job-001", "job-002", ...)
            job_id = f"job-{len(self.batch_jobs):03d}"
        assert job_id not in self.batch_jobs

        # Full post data dump
        self.batch_jobs_full[job_id] = post_data

        # Batch job essentials
        job_data = {"job_id": job_id, "pg": pg, "status": "created"}
        for field in ["title", "description"]:
            if field in post_data:
                job_data[field] = post_data[field]
        for field in self.extra_job_metadata_fields:
            job_data[field] = post_data.get(field)
        self.batch_jobs[job_id] = job_data
        context.status_code = HTTP_201_CREATED
        context.headers["openeo-identifier"] = job_id

    def _get_job_id(self, request) -> str:
        match = re.match(r"^/jobs/(job-\d+)(/|$)", request.path)
        if not match:
            raise OpeneoTestingException(f"Failed to extract job_id from {request.path}")
        job_id = match.group(1)
        assert job_id in self.batch_jobs
        return job_id

    def _set_job_status(self, job_id: str, status: str):
        """Forced override of job status (e.g. for "canceled" or "error")"""
        self.batch_jobs[job_id]["status"] = self._forced_job_status[job_id] = status

    def _get_job_status(self, job_id: str, current_status: str) -> str:
        if job_id in self._forced_job_status:
            return self._forced_job_status[job_id]
        return self.job_status_updater(job_id=job_id, current_status=current_status)

    def setup_job_start_failure(
        self,
        *,
        job_id: Union[str, None] = None,
        status_code: int = 500,
        response_body: Union[None, str, dict] = None,
    ):
        """
        Setup for failure when starting a job.
        :param job_id: job id to fail on, or None (wildcard) for all jobs
        """
        if response_body is None:
            response_body = {"code": "Internal", "message": "No job starting for you, buddy"}
        if not isinstance(response_body, bytes):
            response_body = json.dumps(response_body).encode("utf-8")
        self._fail_on_job_start[job_id] = {"status_code": status_code, "response_body": response_body}

    def _handle_post_job_results(self, request, context):
        """Handler of `POST /job/{job_id}/results` (start batch job)."""
        job_id = self._get_job_id(request)
        assert self.batch_jobs[job_id]["status"] == "created"
        failure = self._fail_on_job_start.get(job_id) or self._fail_on_job_start.get(None)
        if not failure:
            self.batch_jobs[job_id]["status"] = self._get_job_status(
                job_id=job_id, current_status=self.batch_jobs[job_id]["status"]
            )
            context.status_code = HTTP_202_ACCEPTED
        else:
            self._set_job_status(job_id=job_id, status="error")
            context.status_code = failure["status_code"]
            return failure["response_body"]

    def _handle_get_job(self, request, context):
        """Handler of `GET /job/{job_id}` (get batch job status and metadata)."""
        job_id = self._get_job_id(request)
        # Allow updating status with `job_status_updater` once job got past status "created"
        if self.batch_jobs[job_id]["status"] != "created":
            self.batch_jobs[job_id]["status"] = self._get_job_status(
                job_id=job_id, current_status=self.batch_jobs[job_id]["status"]
            )
        result = {
            # TODO: add some more required fields like "process" and "created"?
            "id": job_id,
            "status": self.batch_jobs[job_id]["status"],
        }
        if self.batch_jobs[job_id]["status"] == "finished":  # HACK some realistic values for a small job
            result["costs"] = 123
            result["usage"] = self.next_batch_job_usage
        return result

    def _handle_get_job_results(self, request, context):
        """Handler of `GET /job/{job_id}/results` (list batch job results)."""
        job_id = self._get_job_id(request)
        assert self.batch_jobs[job_id]["status"] == "finished"
        return {
            "id": job_id,
            "assets": {"result.data": {"href": self.connection.build_url(f"/jobs/{job_id}/results/result.data")}},
        }

    def _handle_delete_job_results(self, request, context):
        """Handler of `DELETE /job/{job_id}/results` (cancel job)."""
        job_id = self._get_job_id(request)
        self._set_job_status(job_id=job_id, status="canceled")
        context.status_code = HTTP_204_NO_CONTENT

    def _handle_get_job_result_asset(self, request, context):
        """Handler of `GET /job/{job_id}/results/result.data` (get batch job result asset)."""
        job_id = self._get_job_id(request)
        assert self.batch_jobs[job_id]["status"] == "finished"
        return self.next_result

    def _handle_post_validation(self, request, context):
        """Handler of `POST /validation` (validate process graph)."""
        pg = request.json()["process_graph"]
        self.validation_requests.append(pg)
        if isinstance(self.next_validation_errors, list):
            return {"errors": self.next_validation_errors}
        else:
            return self.next_validation_errors

    def get_sync_pg(self) -> dict:
        """Get one and only synchronous process graph"""
        assert len(self.sync_requests) == 1
        return self.sync_requests[0]

    def get_sync_post_data(self) -> dict:
        """Get post data of the one and only synchronous job."""
        assert len(self.sync_requests_full) == 1
        return self.sync_requests_full[0]

    def get_batch_pg(self) -> dict:
        """
        Get process graph of the one and only batch job.
        Fails when there is none or more than one.
        """
        assert len(self.batch_jobs) == 1
        return self.batch_jobs[max(self.batch_jobs.keys())]["pg"]

    def get_batch_post_data(self) -> dict:
        """
        Get post data of the one and only batch job.
        Fails when there is none or more than one.
        """
        assert len(self.batch_jobs_full) == 1
        return self.batch_jobs_full[max(self.batch_jobs_full.keys())]

    def get_validation_pg(self) -> dict:
        """
        Get process graph of the one and only validation request.
        """
        assert len(self.validation_requests) == 1
        return self.validation_requests[0]

    def get_pg(self, process_id: Optional[str] = None) -> dict:
        """
        Get one and only batch process graph (sync or batch)

        :param process_id: just return single process graph node with this process_id
        :return: process graph (flat graph representation) or process graph node
        """
        pgs = self.sync_requests + [b["pg"] for b in self.batch_jobs.values()]
        if len(pgs) != 1:
            raise OpeneoTestingException(f"Expected single process graph, but collected {len(pgs)}")
        pg = pgs[0]
        if process_id:
            # Just return single node (by process_id)
            found = [node for node in pg.values() if node.get("process_id") == process_id]
            if len(found) != 1:
                raise OpeneoTestingException(
                    f"Expected single process graph node with process_id {process_id!r}, but found {len(found)}: {found}"
                )
            return found[0]
        return pg

    def execute(self, cube: Union[DataCube, VectorCube], process_id: Optional[str] = None) -> dict:
        """
        Execute given cube (synchronously) and return observed process graph (or subset thereof).

        :param cube: cube to execute on dummy back-end
        :param process_id: just return single process graph node with this process_id
        :return: process graph (flat graph representation) or process graph node
        """
        cube.execute()
        return self.get_pg(process_id=process_id)

    def setup_simple_job_status_flow(
        self,
        *,
        queued: int = 1,
        running: int = 4,
        final: str = "finished",
        final_per_job: Optional[Mapping[str, str]] = None,
    ):
        """
        Set up simple job status flow:

            queued (a couple of times) -> running (a couple of times) -> finished/error.

        Final state can be specified generically with arg `final`
        and, optionally, further fine-tuned per job with `final_per_job`.
        """
        template = ["queued"] * queued + ["running"] * running
        job_stacks = collections.defaultdict(template.copy)
        final_per_job = final_per_job or {}

        def get_status(job_id: str, current_status: str) -> str:
            stack = job_stacks[job_id]
            # Pop first item each time, unless we're in final state
            return stack.pop(0) if len(stack) > 0 else final_per_job.get(job_id, final)

        self.job_status_updater = get_status


def build_capabilities(
    *,
    api_version: str = "1.0.0",
    stac_version: str = "0.9.0",
    basic_auth: bool = True,
    oidc_auth: bool = True,
    collections: bool = True,
    collection_queryables: bool = False,
    processes: bool = True,
    sync_processing: bool = True,
    validation: bool = False,
    batch_jobs: bool = True,
    udp: bool = False,
) -> dict:
    """Build a dummy capabilities document for testing purposes."""

    endpoints = []
    if basic_auth:
        endpoints.append({"path": "/credentials/basic", "methods": ["GET"]})
    if oidc_auth:
        endpoints.append({"path": "/credentials/oidc", "methods": ["GET"]})
    if basic_auth or oidc_auth:
        endpoints.append({"path": "/me", "methods": ["GET"]})

    if collections:
        endpoints.append({"path": "/collections", "methods": ["GET"]})
        endpoints.append({"path": "/collections/{collection_id}", "methods": ["GET"]})
        if collection_queryables:
            endpoints.append({"path": "/collections/{collection_id}/queryables", "methods": ["GET"]})
    if processes:
        endpoints.append({"path": "/processes", "methods": ["GET"]})
    if sync_processing:
        endpoints.append({"path": "/result", "methods": ["POST"]})
    if validation:
        endpoints.append({"path": "/validation", "methods": ["POST"]})
    if batch_jobs:
        endpoints.extend(
            [
                {"path": "/jobs", "methods": ["GET", "POST"]},
                {"path": "/jobs/{job_id}", "methods": ["GET", "DELETE"]},
                {"path": "/jobs/{job_id}/results", "methods": ["GET", "POST", "DELETE"]},
                {"path": "/jobs/{job_id}/logs", "methods": ["GET"]},
            ]
        )
    if udp:
        endpoints.extend(
            [
                {"path": "/process_graphs", "methods": ["GET"]},
                {"path": "/process_graphs/{process_graph_id", "methods": ["GET", "PUT", "DELETE"]},
            ]
        )

    capabilities = {
        "api_version": api_version,
        "stac_version": stac_version,
        "id": "dummy",
        "title": "Dummy openEO back-end",
        "description": "Dummy openeEO back-end",
        "endpoints": endpoints,
        "links": [],
    }
    return capabilities


class JobResultCollectionMocker:
    """
    Helper to mock job result metadata (openEO 1.1 Collection style)
    with items and assets.

    Usage:

    - Define a fixture to create an instance with injected `requests_mock`
      and `connection`. E.g.:

          @pytest.fixture
          def result_collection_mocker(requests_mock, con) -> JobResultCollectionMocker:
              return JobResultCollectionMocker(requests_mock=requests_mock, connection=con)

    - Call `setup_job_results` to mock the job results collection,
      items, assets, ... E.g.:

          job = result_collection_mocker.setup_job_results(
              items={
                  "item1": {"assets": {"asset1": {"path": "asset1.tiff"}}},
              }
          )
    """

    def __init__(self, *, requests_mock, connection: Connection):
        self.requests_mock = requests_mock
        self.connection = connection

    def setup_job_results(
        self,
        *,
        job_id: str = "job-123",
        items: dict,
        add_collection_assets: bool = True,
        linked_docs: Iterable[dict] = (),
    ) -> BatchJob:
        collection_links = []
        collection_assets = {}
        for item_id, item_data in items.items():
            assets = {}
            for asset_key, asset_data in item_data.get("assets", {}).items():
                asset = self.setup_asset(job_id=job_id, asset_data=asset_data)
                assets[asset_key] = asset
                collection_assets[f"{item_id}-{asset_key}"] = asset

            item_href = self.setup_item(job_id=job_id, item_id=item_id, item_data=item_data, assets=assets)
            collection_links.append({"rel": "item", "href": item_href, **item_data.get("link_extra", {})})

        for doc in linked_docs:
            collection_links.append(self.setup_linked_document(job_id=job_id, doc=doc))

        collection_href = self.connection.build_url(f"/jobs/{job_id}/results")
        collection_doc = StacDummyBuilder.collection(
            id=f"{job_id}-results",
            stac_version="1.1.0",
            links=collection_links,
            assets=collection_assets if add_collection_assets else {},
        )
        self.requests_mock.get(collection_href, json=collection_doc)

        job = BatchJob(job_id, connection=self.connection)
        return job

    def setup_error(self, href, error: dict):
        self.requests_mock.get(
            href,
            status_code=error.get("status", 500),
            text=error.get("message", "Unspecified error"),
        )

    def setup_item(self, *, job_id: str, item_id: str, item_data: dict, assets: dict) -> dict:
        path = item_data.get("full_path") or f"/j/{job_id}/r/i/{item_id}.json"
        href = self.connection.build_url(path)
        if error := item_data.get("error"):
            self.setup_error(href, error=error)
        else:
            doc = StacDummyBuilder.item(
                id=item_id,
                stac_version="1.1.0",
                assets=assets,
            )
            self.requests_mock.get(href, json=doc)
        return href

    def setup_asset(self, *, job_id: str, asset_data: dict) -> dict:
        path = asset_data.get("full_path") or f"/j/{job_id}/r/a/{asset_data.get('path', 'asset.tiff')}"
        href = self.connection.build_url(path)
        if error := asset_data.get("error"):
            self.requests_mock.head(href, headers={})
            self.setup_error(href, error=error)
        else:
            content = asset_data.get("content", b"TIFF-DUMMY-DATA")
            self.requests_mock.head(href, headers={"Content-Length": f"{len(content)}"})
            self.requests_mock.get(href, content=content)
        return StacDummyBuilder.asset(
            href=href, type=asset_data.get("type", "image/tiff; application=geotiff"), **asset_data.get("extra", {})
        )

    def setup_linked_document(self, *, job_id: str, doc: dict):
        path = doc.get("full_path") or f"/j/{job_id}/r/d/{doc.get('path', 'doc.txt')}"
        href = self.connection.build_url(path)
        if "json" in doc:
            text = json.dumps(doc["json"])
        else:
            text = doc.get("text", "hello world")
        self.requests_mock.head(href, headers={"Content-Length": f"{len(text)}"})
        self.requests_mock.get(href, text=text)
        return {"rel": doc.get("rel", "doc"), "href": href, **doc.get("link_extra", {})}

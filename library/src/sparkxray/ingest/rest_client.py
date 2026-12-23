"""Every request sparkxray sends a Spark History Server or driver UI, through one httpx2 client per ingest.

httpx2 is imported here alone, and only when a log is read over REST. At most `IN_FLIGHT`
requests run at once. A connection error, a 429 or a 5xx is retried 3 times, after 1 s, 2 s and
4 s, because each may pass on its own. The client sends no credentials: a server behind authentication is reached through a tunnel
the caller already runs, such as an SSH port-forward or `kubectl port-forward`.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import TracebackType
from typing import Any
from typing import TypeVar

import httpx2

from sparkxray.errors import UnreachableServerError
from sparkxray.errors import UnusableServerAnswerError

IN_FLIGHT = 4
_TIMEOUT = httpx2.Timeout(60.0, connect=10.0)
_RETRIES = 3
_FIRST_BACKOFF_SECONDS = 1.0
_CHUNK_BYTES = 1 << 20

_Item = TypeVar('_Item')
_Result = TypeVar('_Result')

Parameters = Mapping[str, str | int]


class RestClient:
    """A client for one server's REST API, rooted at its `/api/v1`."""

    def __init__(self, api_root: str) -> None:
        self.api_root = api_root.rstrip('/')
        self._client = httpx2.Client(timeout=_TIMEOUT, limits=httpx2.Limits(max_connections=IN_FLIGHT), follow_redirects=True)

    def __enter__(self) -> RestClient:
        return self

    def __exit__(self, kind: type[BaseException] | None, error: BaseException | None, traceback: TracebackType | None) -> None:
        self._client.close()

    def url(self, path: str) -> str:
        return f'{self.api_root}/{path.lstrip("/")}'

    def json(self, path: str, parameters: Parameters | None = None) -> Any:
        """The JSON the server answers at `path` below the API root, or None where it answers 404."""
        url = self.url(path)
        response = self._retried(url, lambda: self._client.get(url, params=parameters))
        if response.status_code == 404:
            return None
        _refuse_status(url, response)
        try:
            return response.json()
        except ValueError as error:
            raise UnusableServerAnswerError(
                f'{url} answered with what is not JSON, so it is not the Spark REST API: {response.text[:200]!r}',
                field='location',
                hint='pass the address of a Spark History Server or driver UI',
            ) from error

    def download(self, path: str, target: Path) -> int:
        """Stream what the server answers at `path` into `target`, and return the status it answered with.

        That is 200, or with nothing written, 404 or a 503 that outlasted the retries. A History
        Server answers 404 where it has no event log for an application, and 503 where it could
        not read one. A server too busy to answer sends the same 503.
        """
        url = self.url(path)

        def attempt() -> httpx2.Response:
            with self._client.stream('GET', url) as response:
                if response.status_code != 200:
                    response.read()  # so a refusal can quote the body after the stream closes
                    return response
                with target.open('wb') as out:
                    for chunk in response.iter_bytes(_CHUNK_BYTES):
                        out.write(chunk)
                return response

        response = self._retried(url, attempt)
        if response.status_code not in (404, 503):
            _refuse_status(url, response)
        return response.status_code

    def in_parallel(self, function: Callable[[_Item], _Result], items: Sequence[_Item]) -> list[_Result]:
        """`function` over `items` in order, `IN_FLIGHT` at a time."""
        if len(items) <= 1:
            return [function(item) for item in items]
        with ThreadPoolExecutor(max_workers=IN_FLIGHT) as pool:
            return list(pool.map(function, items))

    def _retried(self, url: str, attempt: Callable[[], httpx2.Response]) -> httpx2.Response:
        """The response of the first attempt that neither failed to connect nor answered a 429 or a 5xx, or of the last."""
        backoff = _FIRST_BACKOFF_SECONDS
        for retry in range(_RETRIES + 1):
            try:
                response = attempt()
            except httpx2.TransportError as error:
                if retry == _RETRIES:
                    raise UnreachableServerError(
                        f'{url} did not answer after {_RETRIES} retries: {type(error).__name__}: {error}',
                        field='location',
                        hint='check that the server is running and reachable, through a tunnel where it needs one',
                    ) from error
            else:
                if not _may_pass(response) or retry == _RETRIES:
                    return response
            time.sleep(backoff)
            backoff *= 2
        raise AssertionError('unreachable: the last retry returns or raises')


def _may_pass(response: httpx2.Response) -> bool:
    """Whether the status is one a busy or restarting server sends, so the same request may succeed later."""
    return response.status_code == 429 or response.status_code >= 500


def _refuse_status(url: str, response: httpx2.Response) -> None:
    if response.status_code < 400:
        return  # its body may be a stream already read to its end, so nothing below may quote it
    answer = f'{url} answered {response.status_code}: {response.text[:200]!r}'
    if _may_pass(response):
        raise UnreachableServerError(
            f'{answer}, after {_RETRIES} retries',
            field='location',
            hint='run the same command again once the server is less busy or is fixed',
        )
    raise UnusableServerAnswerError(
        answer, field='location', hint='a server behind authentication is reached through a tunnel that signs in for you'
    )

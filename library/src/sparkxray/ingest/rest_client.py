"""Every request sparkxray sends a Spark History Server or driver UI, through one httpx2 client per ingest.

httpx2 is imported here alone, and only when a log is read over REST. At most `IN_FLIGHT`
requests run at once. A request is sent at most 3 times. A connection error, a 429, a 502, a 503
or a 504 is sent again, because each may pass on its own. Between attempts the client waits the
server's Retry-After, or else a random fraction of 2^(n-1) seconds, and never more than 20 s. Any
other answer is the server's, so it is never sent again. The client sends no credentials: a
server behind authentication is reached through a tunnel the caller already runs, such as an SSH
port-forward or `kubectl port-forward`.
"""

from __future__ import annotations

import datetime as dt
import email.utils
import random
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
_ATTEMPTS = 3
# The statuses a busy or restarting server sends, so the same request may pass when sent again.
_RETRIED_STATUSES = frozenset({429, 502, 503, 504})
_WAIT_CAP_SECONDS = 20.0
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
        """The response of the first attempt that neither failed to connect nor answered a retried status, or of the last."""
        for number in range(1, _ATTEMPTS + 1):
            response = None
            try:
                response = attempt()
            except httpx2.TransportError as error:
                if number == _ATTEMPTS:
                    raise UnreachableServerError(
                        f'{url} did not answer after {_attempts_text(number)}: {type(error).__name__}: {error}',
                        field='location',
                        hint='check that the server is running and reachable, through a tunnel where it needs one',
                    ) from error
            else:
                if response.status_code not in _RETRIED_STATUSES or number == _ATTEMPTS:
                    return response
            time.sleep(_wait_seconds(number, response))
        raise AssertionError('unreachable: the last attempt returns or raises')


def _wait_seconds(number: int, response: httpx2.Response | None) -> float:
    """The pause after attempt `number`: the server's Retry-After, else up to 2^(number-1) seconds at random, capped."""
    asked = _retry_after_seconds(response.headers.get('Retry-After', '')) if response is not None else None
    if asked is not None:
        return min(asked, _WAIT_CAP_SECONDS)
    return min(random.uniform(0, 2 ** (number - 1)), _WAIT_CAP_SECONDS)


def _retry_after_seconds(header: str) -> float | None:
    """A Retry-After header as seconds, read as a count of seconds or as an HTTP date, or None where it is neither."""
    header = header.strip()
    if header.isdigit():
        return float(header)
    try:
        at = email.utils.parsedate_to_datetime(header)
    except (TypeError, ValueError):
        return None
    if at.tzinfo is None:
        at = at.replace(tzinfo=dt.UTC)
    return max((at - dt.datetime.now(dt.UTC)).total_seconds(), 0.0)


def _attempts_text(number: int) -> str:
    return '1 attempt' if number == 1 else f'{number} attempts'


def _no_answer(response: httpx2.Response) -> bool:
    """Whether the status means no answer came: a 429 or any 5xx, of which only `_RETRIED_STATUSES` are sent again."""
    return response.status_code == 429 or response.status_code >= 500


def _refuse_status(url: str, response: httpx2.Response) -> None:
    if response.status_code < 400:
        return  # its body may be a stream already read to its end, so nothing below may quote it
    answer = f'{url} answered {response.status_code}: {response.text[:200]!r}'
    if _no_answer(response):
        attempts = _ATTEMPTS if response.status_code in _RETRIED_STATUSES else 1
        raise UnreachableServerError(
            f'{answer}, after {_attempts_text(attempts)}',
            field='location',
            hint='run the same command again once the server is less busy or is fixed',
        )
    raise UnusableServerAnswerError(
        answer, field='location', hint='a server behind authentication is reached through a tunnel that signs in for you'
    )

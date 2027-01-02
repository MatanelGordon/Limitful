"""The part of `httpx` the provider recipe uses, answered from memory.

The recipe is imported as written on the page; `httpx` is not a dependency of
this package.
"""

from collections.abc import Callable


class HTTPError(Exception):
    """A transport or status failure."""


class Response:
    def __init__(
        self,
        status_code: int = 200,
        *,
        headers: dict[str, str] | None = None,
        body: object = None,
    ) -> None:
        self.status_code = status_code
        self.headers = headers or {}
        self._body = body

    def json(self) -> dict[str, int]:
        assert isinstance(self._body, dict)
        return self._body

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise HTTPError(f"status {self.status_code}")


class AsyncClient:
    """Records every request and answers it with `reply`, or fails while `down`."""

    def __init__(self, reply: Callable[[str, str], Response] | None = None) -> None:
        self.requests: list[tuple[str, str, object]] = []
        self.reply = reply or (lambda method, url: Response())
        self.down = False

    async def request(self, method: str, url: str, *, json: object = None) -> Response:
        self.requests.append((method, url, json))
        if self.down:
            raise HTTPError("unreachable")
        return self.reply(method, url)

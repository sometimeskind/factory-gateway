"""The fetch of one URL for a factory run (homelab#4563, chunk 3 of homelab#4535): one GET at a
public address, and the text it answers with.

The run chooses the URL and the web writes the answer, so neither may steer the gateway, which
stands inside the network:

- **The address is checked, and the connection goes to that address.** A name is resolved once.
  Every address it has must be public, and the request is sent to one of them by its number, so a
  second resolution can't put another in its place. The host's name still goes in the `Host`
  header and in the TLS handshake, and the certificate is verified against it.
- **A redirect is a new URL**, and is checked as the first one was.
- **Each request has a connection of its own**, straight on httpx's transport. There is no client
  that could add a cookie, a credential or the environment's proxy, or that writes each URL to
  the log. No connection is used again, so none that was verified for one name serves another.
- **What comes back is bounded** in time, bytes and characters. It is decompressed here, since a
  client's own decompression has no bound.
"""

from __future__ import annotations

import asyncio
import re
import socket
import zlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from ipaddress import IPv4Address
from urllib.parse import urljoin

import httpx

from factory_gateway.actions import WEB_FETCH, Refused, requested

# README.md, "The web fetch", names these limits, and so does the tool's description.
MAX_SECONDS = 30.0
MAX_REDIRECTS = 5
MAX_BYTES = 1024 * 1024
MAX_CHARACTERS = 100_000
PORTS = (80, 443)

_REDIRECTS = (301, 302, 303, 307, 308)
_TEXT = re.compile(r"text/[\w.+-]+|application/([\w.+-]+\+)?(json|xml)", re.ASCII)
# The character sets a page may name. Python has other codecs, and a server could pick one that is
# slow on the text it sends. A page that names none of these is read as UTF-8.
_CHARSETS = re.compile(
    r"utf-?(8|16|32)([-_]?(le|be))?|(us-)?ascii|iso-?8859-\d{1,2}|latin-?1|windows-\d{3,4}"
    r"|koi8-[ru]|shift_jis|euc-(jp|kr)|gb2312|gbk|gb18030|big5",
    re.ASCII | re.IGNORECASE,
)


class NotFetched(Exception):
    """There is no page. `sent` says whether any request may have gone out. The reason holds
    neither a URL nor anything a server wrote."""

    def __init__(self, reason: str, *, sent: bool) -> None:
        super().__init__(reason)
        self.reason = reason
        self.sent = sent


@dataclass(frozen=True)
class Page:
    """What a server answered. All of it but `cut` is the web's own."""

    # The last one, after any redirects.
    url: str
    status: int
    content_type: str
    text: str
    # Whether there was more than `text` holds.
    cut: bool


async def resolve(host: str) -> list[str]:
    """The IPv4 addresses of a name."""
    loop = asyncio.get_running_loop()
    found = await loop.getaddrinfo(host, None, family=socket.AF_INET, type=socket.SOCK_STREAM)
    return [str(address[0]) for *_, address in found]


def _direct() -> Callable[[], httpx.AsyncBaseTransport]:
    """Connections that verify a server's certificate, and that use no proxy."""
    tls = httpx.create_ssl_context()
    return lambda: httpx.AsyncHTTPTransport(verify=tls)


class Fetcher:
    def __init__(
        self,
        transport: Callable[[], httpx.AsyncBaseTransport] | None = None,
        resolve: Callable[[str], Awaitable[list[str]]] = resolve,
        seconds: float = MAX_SECONDS,
    ) -> None:
        """`transport` makes the connection of one request."""
        self._transport = transport or _direct()
        self._resolve = resolve
        self._seconds = seconds

    async def fetch(self, url: str) -> Page:
        """GET the URL, once, and follow its redirects. Raises NotFetched."""
        try:
            async with asyncio.timeout(self._seconds):
                return await self._follow(url)
        except NotFetched:
            raise
        except TimeoutError:
            reason = f"there was no whole answer within {self._seconds:g} seconds"
        except Exception as error:
            # The kind only: the message may quote the URL or the server.
            reason = f"the request did not complete ({type(error).__name__})"
        raise NotFetched(reason, sent=True)

    async def _follow(self, url: str) -> Page:
        for hop in range(MAX_REDIRECTS + 1):
            try:
                target, address = await self._checked(url)
            except Refused as refused:
                where = f"redirect {hop} was refused: " if hop else ""
                raise NotFetched(where + refused.reason, sent=hop > 0) from None
            async with self._transport() as transport:
                response = await transport.handle_async_request(_get(target, address))
                try:
                    location = response.headers.get("location")
                    if response.status_code not in _REDIRECTS or location is None:
                        return await _page(url, response)
                finally:
                    await response.aclose()
            try:
                url = urljoin(url, location)
            except ValueError:
                raise NotFetched("a redirect has no readable URL", sent=True) from None
        raise NotFetched(f"there were more than {MAX_REDIRECTS} redirects", sent=True)

    async def _checked(self, url: str) -> tuple[httpx.URL, str]:
        """The URL and the public address to ask for it. The host is read by the parser that
        also builds the request, so that both mean the same one. Raises Refused."""
        requested(WEB_FETCH, url)
        try:
            target = httpx.URL(url)
        except httpx.InvalidURL:
            raise Refused("the URL can't be read") from None
        # None is the scheme's own port. 0 is a port, and not one of these.
        if target.port is not None and target.port not in PORTS:
            raise Refused("the URL's port is not 80 or 443")
        host = target.raw_host.decode("ascii")
        if ":" in host:
            raise Refused("the host is an IPv6 address, and only IPv4 is used")
        try:
            addresses = await self._resolve(host)
        except (OSError, UnicodeError):
            addresses = []
        if not addresses:
            raise Refused("no IPv4 address was found for the host")
        if not all(_public(address) for address in addresses):
            raise Refused("the host has an address that is not public")
        return target, addresses[0]


def _public(address: str) -> bool:
    """`is_global` alone lets multicast through."""
    ip = IPv4Address(address)
    return ip.is_global and not (ip.is_multicast or ip.is_reserved)


def _get(target: httpx.URL, address: str) -> httpx.Request:
    """The request for the target at this address, with these headers and no other."""
    return httpx.Request(
        "GET",
        target.copy_with(host=address),
        headers={
            "Host": target.netloc.decode("ascii"),
            "User-Agent": "web-fetch",
            "Accept": "text/*, application/json, application/xml, */*;q=0.1",
            "Accept-Encoding": "gzip",
            "Connection": "close",
        },
        # The name that TLS asks for and verifies the certificate against.
        extensions={"sni_hostname": target.raw_host.decode("ascii")},
    )


async def _page(url: str, response: httpx.Response) -> Page:
    """The answer as text, when it is some."""
    content_type = response.headers.get("content-type", "").partition(";")[0].strip().lower()
    if not _TEXT.fullmatch(content_type):
        raise NotFetched("the answer's content type is not text, JSON or XML", sent=True)
    body, cut = await _body(response)
    charset = response.charset_encoding or ""
    if not _CHARSETS.fullmatch(charset):
        charset = "utf-8"
    try:
        text = body.decode(charset, errors="replace")
    except LookupError:
        text = body.decode("utf-8", errors="replace")
    return Page(
        url=url,
        status=response.status_code,
        content_type=content_type,
        text=text[:MAX_CHARACTERS],
        cut=cut or len(text) > MAX_CHARACTERS,
    )


async def _body(response: httpx.Response) -> tuple[bytes, bool]:
    """The body, decompressed, up to its limit, and whether there was more of it. What is over
    the limit is neither read nor decompressed."""
    encoding = response.headers.get("content-encoding", "identity").strip().lower()
    if encoding not in ("identity", "gzip"):
        raise NotFetched("the answer is compressed in a way that was not asked for", sent=True)
    unzip = zlib.decompressobj(zlib.MAX_WBITS | 16) if encoding == "gzip" else None
    body = bytearray()
    async for chunk in response.aiter_raw():
        # Never 0, which would mean no limit to zlib.
        room = MAX_BYTES + 1 - len(body)
        body += chunk[:room] if unzip is None else unzip.decompress(chunk, room)
        if len(body) > MAX_BYTES:
            return bytes(body[:MAX_BYTES]), True
        if unzip is not None and unzip.eof:
            return bytes(body), bool(unzip.unused_data)
    # A gzip body that ends before its own end is not whole.
    return bytes(body), unzip is not None

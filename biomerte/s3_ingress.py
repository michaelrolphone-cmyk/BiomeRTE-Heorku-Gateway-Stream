"""Stream the original signed S3 HTTP exchange over an outbound Mac data lane."""

import asyncio
import re
import zlib
from aiohttp.compression_utils import BrotliDecompressor
from xml.etree import ElementTree
from aiohttp import WSMsgType, web

from .rover_transport import Ingress, derived

CHUNK = 64 * 1024
HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "expect",
}


def unavailable(code="ServiceUnavailable", status=503):
    root = ElementTree.Element("Error")
    ElementTree.SubElement(root, "Code").text = code
    return web.Response(
        status=status, body=ElementTree.tostring(root), content_type="application/xml"
    )


@web.middleware
async def content_encoding(request, handler):
    # The HTTP parser must pass S3 the exact signed object bytes. Retain normal
    # aiohttp decoding on the existing JSON/control routes, after their auth checks.
    encoding = request.headers.get("Content-Encoding", "").lower()
    if (
        request.path != "/s3"
        and not request.path.startswith("/s3/")
        and encoding in ("gzip", "deflate", "br", "zstd")
    ):
        original_read = request.read
        decoded = None

        async def read():
            nonlocal decoded
            if decoded is None:
                raw = await original_read()
                try:
                    if encoding in ("gzip", "deflate"):
                        window = (
                            31
                            if encoding == "gzip"
                            else 15
                            if raw[:1] and raw[0] & 15 == 8
                            else -15
                        )
                        decoded = zlib.decompress(raw, window) if raw else b""
                    elif encoding == "br":
                        decoded = BrotliDecompressor().decompress_sync(raw)
                    else:
                        from aiohttp.compression_utils import ZSTDDecompressor

                        decoded = ZSTDDecompressor().decompress_sync(raw)
                except (ValueError, RuntimeError, ImportError, zlib.error) as exc:
                    raise web.HTTPBadRequest(text="Invalid compressed request body") from exc
            return decoded

        request.read = read
    return await handler(request)


class WorkspaceIngress(Ingress):
    def __init__(self, secret):
        super().__init__(secret)
        self.key = derived(secret, "workspace-s3-link-v1")

    def mount(self, app):
        app.router.add_get("/internal/workspace-s3/link", self.bridge)
        app.router.add_get("/internal/workspace-s3/data/{id}", self.data)
        app.router.add_route("*", "/", self.objects)
        app.router.add_route("*", "/s3", self.objects)
        app.router.add_route("*", "/s3/{tail:.*}", self.objects)

    @web.middleware
    async def signed_requests(self, request, handler):
        # A bucket can share a name with a gateway route (e.g. /health).
        # The credential scope selects S3; the workspace authenticates the raw request.
        auth = request.headers.get("Authorization", "")
        if auth.startswith("AWS4-HMAC-SHA256 ") and re.search(
            r"(?:^|[ ,])Credential=[^,\s]+/s3/aws4_request(?:\s*,|$)", auth
        ):
            return await self.objects(request)
        if request.query.get(
            "X-Amz-Algorithm"
        ) == "AWS4-HMAC-SHA256" and request.query.get("X-Amz-Credential", "").endswith(
            "/s3/aws4_request"
        ):
            return await self.objects(request)
        return await handler(request)

    async def objects(self, request):
        if (
            not request.headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 ")
            and request.query.get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256"
        ):
            return unavailable("AccessDenied", 403)
        if self.link is None or self.link.closed or self.full():
            return unavailable()
        excluded = HOP | {
            s.strip().lower() for s in request.headers.get("Connection", "").split(",")
        }
        headers = [(k, v) for k, v in request.headers.items() if k.lower() not in excluded]
        notice = {
            "type": "s3",
            "method": request.method,
            "target": request.raw_path,
            "headers": headers,
        }
        response = None
        try:
            async with self.open_live_lane(self.link, notice) as socket:

                async def upload():
                    async for part in request.content.iter_chunked(CHUNK):
                        await socket.send_bytes(part)
                    await socket.send_str("end")

                sender = asyncio.create_task(upload())
                try:

                    async def receive_response():
                        head = await socket.receive_json()
                        reply = web.StreamResponse(status=head["status"], headers=head["headers"])
                        await reply.prepare(request)
                        return reply

                    reader = asyncio.create_task(receive_response())
                    try:
                        done, _ = await asyncio.wait(
                            (sender, reader), return_when=asyncio.FIRST_COMPLETED
                        )
                        if sender in done:
                            sender.result()
                        response = await reader
                        async for message in socket:
                            if message.type == WSMsgType.TEXT and message.data == "end":
                                await response.write_eof()
                                return response
                            if message.type != WSMsgType.BINARY:
                                break
                            await response.write(message.data)
                        raise ConnectionError("Storage response interrupted")
                    finally:
                        reader.cancel()
                        await asyncio.gather(reader, return_exceptions=True)
                finally:
                    sender.cancel()
                    await asyncio.gather(sender, return_exceptions=True)
        except (OSError, TimeoutError, RuntimeError, ValueError, TypeError, KeyError):
            if response is not None and response.prepared:
                if request.transport is not None:
                    request.transport.close()
                return response
            return unavailable()

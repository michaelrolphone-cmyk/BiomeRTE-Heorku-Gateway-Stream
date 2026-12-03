import gzip
import unittest
from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer
from biomerte.public_server import application
from biomerte.s3_ingress import content_encoding


class WorkspaceIngressTest(unittest.IsolatedAsyncioTestCase):
    async def test_disconnected_unsigned_and_signed_without_breaking_routes(self):
        app = application(
            {"inspect_url": "https://example.com/inspect", "secrets": {"a" * 64: "s" * 40}}
        )
        async with TestServer(app) as server, ClientSession() as client:
            async with client.get(server.make_url("/health")) as reply:
                self.assertFalse((await reply.json())["workspace_s3_connected"])
            for path in ("/s3", "/s3/bucket/key"):
                async with client.get(server.make_url(path)) as reply:
                    self.assertEqual(reply.status, 403)
                async with client.get(
                    server.make_url(path), headers={"Authorization": "AWS4-HMAC-SHA256 invalid"}
                ) as reply:
                    self.assertEqual(reply.status, 503)
            async with client.get(server.make_url("/internal/workspace-s3/link")) as reply:
                self.assertEqual(reply.status, 401)

    async def test_original_s3_bytes_and_existing_compressed_json(self):
        app = web.Application(
            middlewares=[content_encoding], handler_args={"auto_decompress": False}
        )

        async def echo(request):
            data = await request.read()
            self.assertEqual(data, await request.read())
            return web.Response(body=data)

        app.router.add_post("/{tail:.*}", echo)
        raw = b'{"service":"controller"}'
        zipped = gzip.compress(raw)
        async with TestServer(app) as server, ClientSession() as client:
            for path, want in [("/services/command", raw), ("/s3/bucket/key", zipped)]:
                async with client.post(
                    server.make_url(path), data=zipped, headers={"Content-Encoding": "gzip"}
                ) as reply:
                    self.assertEqual(await reply.read(), want)

    async def test_root_clients_receive_s3_xml_and_existing_routes_still_work(self):
        app = application(
            {
                "inspect_url": "https://example.com/inspect",
                "secrets": {"a" * 64: "s" * 40},
            }
        )
        scope = "TEST/20261203/us-east-1/s3/aws4_request"
        auth = {
            "Authorization": "AWS4-HMAC-SHA256 Credential="
            + scope
            + ", SignedHeaders=host, Signature=abc"
        }
        async with TestServer(app) as server, ClientSession() as client:
            async with client.get(server.make_url("/")) as reply:
                self.assertEqual(reply.status, 403)
                self.assertEqual(reply.content_type, "application/xml")
            for path in ("/", "/documentation", "/health", "/api/key", "/s3/bucket"):
                async with client.get(server.make_url(path), headers=auth) as reply:
                    self.assertEqual(reply.status, 503)
                    self.assertEqual(reply.content_type, "application/xml")
            async with client.get(
                server.make_url("/documentation/key"),
                params={
                    "X-Amz-Algorithm": "AWS4-HMAC-SHA256",
                    "X-Amz-Credential": scope,
                },
            ) as reply:
                self.assertEqual(reply.status, 503)
            async with client.get(server.make_url("/health")) as reply:
                self.assertEqual((await reply.json())["state"], "ready")

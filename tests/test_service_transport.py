import asyncio
import base64
import copy
import hashlib
import hmac
import json
import time
import unittest
from unittest.mock import patch

from aiohttp import ClientSession, WSMsgType, web

from biomerte.authority_transport import Authorities
from biomerte.service_coordinator import Coordinator, grant_binding
from biomerte.service_transport import ServiceAuthorities, service_authority_key
from biomerte.checkpoint_transport import CheckpointWorkers
from test_service_coordinator import Clock, heartbeat
from test_service_activation import service_manifest, readiness, AUTHORITY, PROVIDER, RESOURCE


NATIVE = "1" * 64
CONSUMER = "2" * 64
SECRET = "test-gateway-shared-secret"


class ServiceTransportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.clock = Clock()
        self.coordinator = Coordinator(SECRET, max_lease_ttl_s=10, clock=self.clock,
                                       reserved_authorities=[NATIVE])
        self.spec = service_manifest()
        self.clock.advance(10)
        self.grant = heartbeat(self.coordinator, self.spec, "pi")["assignments"][0]
        self.binding = grant_binding(self.grant)
        heartbeat(self.coordinator, self.spec, "mac")
        self.services = ServiceAuthorities(self.coordinator, SECRET, timeout=.3, rpc_timeout=.3)
        self.helpers = CheckpointWorkers(self.coordinator, timeout=.3)
        self.authorities = Authorities({NATIVE: SECRET}, services=self.services)
        app = web.Application()
        self.coordinator.mount(app)
        self.services.mount(app)
        self.helpers.mount(app)
        self.authorities.mount(app)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        self.addAsyncCleanup(self.runner.cleanup)
        self.addAsyncCleanup(self.services.close)
        self.addAsyncCleanup(self.helpers.close)
        self.addAsyncCleanup(self.authorities.close)
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        self.base = "http://127.0.0.1:" + str(site._server.sockets[0].getsockname()[1])
        self.client = ClientSession()
        self.addAsyncCleanup(self.client.close)
        self.headers = {"Authorization": "Bearer " + self.coordinator.key}

    async def authority_socket(self, binding=None):
        binding = binding or self.binding
        socket = await self.client.ws_connect(self.base + "/service-authority/example/connect",
                                              headers=self.headers)
        self.addAsyncCleanup(socket.close)
        await socket.send_json({"type": "register", "binding": binding})
        message = await socket.receive_json(timeout=1)
        self.assertEqual("registered", message["type"])
        self.assertEqual(binding, message["binding"])
        return socket

    async def helper_socket(self, worker="mac", incarnation="boot1", **options):
        socket = await self.client.ws_connect(self.base + "/service-worker/" + worker + "/connect",
                                              headers=self.headers)
        self.addAsyncCleanup(socket.close)
        await socket.send_json(dict(type="register", worker_id=worker,
                                    worker_incarnation=incarnation, service_id="example", **options))
        self.assertEqual("registered", (await socket.receive_json(timeout=1))["type"])
        return socket

    def active(self, grant=None, worker="pi"):
        grant = grant or self.grant
        self.helpers.heads["example"] = dict(service_id="example", sequence=1, digest="a" * 64,
            binding=grant_binding(grant), boot_epoch=self.coordinator.boot_epoch)
        return heartbeat(self.coordinator, self.spec, worker, grant=grant,
                         healthy=True, **readiness(grant))["assignments"][0]

    def envelope(self, operation="cap.acquire", *, provider=False, **arguments):
        value = dict(site="test-site", realm="site", operation=operation, arguments=arguments,
                     id="stable-request", auth=dict(actor=PROVIDER if provider else CONSUMER,
                                                   signature="signed-original-envelope"))
        if not provider:
            value["controller"] = AUTHORITY
        return value

    async def post(self, path, body, private=False):
        return await self.client.post(self.base + path, json=body,
                                      headers=self.headers if private else {})

    async def reply(self, socket, request, result=None):
        await socket.send_json(dict(type=request["type"] + "_result", id=request["id"],
            binding=request["binding"], status=200, result=result or {"id": "lease"}))

    async def test_service_capacity_and_drain_push_are_scoped_to_one_authority(self):
        self.services.limit = 1
        first = await self.authority_socket()
        spec = service_manifest(id="sibling", pending_limit=2, authority={
            "id": "c" * 64, "resources": ["sibling.resource"], "providers": ["d" * 64]})
        grant = heartbeat(self.coordinator, spec, "pi")["assignments"][0]
        second = await self.client.ws_connect(self.base + "/service-authority/sibling/connect",
                                             headers=self.headers)
        self.addAsyncCleanup(second.close)
        await second.send_json({"type": "register", "binding": grant_binding(grant)})
        self.assertEqual(2, (await second.receive_json())["rpc_limit"])
        payload = {"type": "call", "envelope": self.envelope()}
        held = asyncio.create_task(self.services.rpc("example", payload, preparation=True))
        request = await first.receive_json()
        with self.assertRaises(web.HTTPTooManyRequests):
            await self.services.rpc("example", payload, preparation=True)
        sibling = asyncio.create_task(self.services.rpc("sibling", payload, preparation=True))
        sibling_request = await second.receive_json()
        await self.reply(second, sibling_request, {"ok": True})
        self.assertEqual(200, (await sibling)["status"])
        self.assertGreater(sibling_request["grant_generation"], request["grant_generation"])
        self.coordinator.release(self.binding)
        self.assertEqual({"type": "revoke", "binding": self.binding}, await first.receive_json(timeout=1))
        await self.reply(first, request)
        with self.assertRaises(web.HTTPServiceUnavailable):
            await held
        self.assertEqual({}, self.services.pending)

    async def test_scope_is_indexed_without_coordinator_status_or_prune(self):
        with patch.object(self.coordinator, "status", side_effect=AssertionError), \
             patch.object(self.coordinator, "_prune", side_effect=AssertionError):
            self.assertEqual("example", self.services.scope(resource=RESOURCE)[0])
            self.assertEqual("example", self.services.scope(authority=AUTHORITY)[0])
            replacement = service_manifest(authority={"id": AUTHORITY, "resources": ["changed"],
                                                       "providers": [PROVIDER]})
            self.coordinator.configure(replacement, self.spec["revision"])
            self.assertIsNone(self.services.scope(resource=RESOURCE))
            self.assertEqual("example", self.services.scope(resource="changed")[0])

    async def test_pinned_lan_membership_changes_are_pushed_to_subscribers(self):
        primary = await self.helper_socket("pi", membership_updates=True)
        endpoint = {"url": "https://192.168.1.33:8700", "cert_sha256": "b" * 64}
        replica = await self.helper_socket("mac", checkpoint_lan=endpoint)
        message = await primary.receive_json(timeout=1)
        self.assertEqual(("membership_changed", "example"), (message["type"], message["service_id"]))
        response = await self.post("/api/service-checkpoints/status",
            {"service_id": "example", "workers": [], "membership_only": True}, True)
        workers = {w["worker_id"]: w for w in (await response.json())["workers"]}
        self.assertEqual(endpoint, workers["mac"]["checkpoint_lan"])
        self.assertNotIn("checkpoint_lan", workers["pi"])
        await replica.close()
        self.assertEqual("membership_changed", (await primary.receive_json(timeout=1))["type"])

    async def test_default_rpc_budget_is_separate_from_registration(self):
        services = ServiceAuthorities(self.coordinator, SECRET)
        self.assertEqual(5, services.timeout)
        self.assertEqual(20, services.rpc_timeout)
        self.assertEqual({"registration_timeout_s": 5, "rpc_timeout_s": 20},
                         self.coordinator.status()["authority_transport"])

    async def test_authenticated_status_reports_actual_authority_deadlines(self):
        response = await self.client.get(self.base + "/api/service-coordinator/status")
        self.assertEqual(401, response.status)
        await response.read()
        self.services.timeout = .2
        self.services.rpc_timeout = .7
        response = await self.client.get(self.base + "/api/service-coordinator/status",
                                        headers=self.headers)
        self.assertEqual(200, response.status)
        value = await response.json()
        self.assertIn("independent_authority_rpc_timeout", value["supported_features"])
        self.assertEqual({"registration_timeout_s": .2, "rpc_timeout_s": .7},
                         value["authority_transport"])
        self.assertNotIn(self.binding["grant_token"], str(value))

    async def test_registered_authority_receives_the_budget_enforced_on_its_calls(self):
        self.services.limit = 1
        self.services.rpc_timeout = .7
        socket = await self.client.ws_connect(self.base + "/service-authority/example/connect",
                                              headers=self.headers)
        self.addAsyncCleanup(socket.close)
        await socket.send_json({"type": "register", "binding": self.binding})
        registration = await socket.receive_json(timeout=1)
        self.assertEqual("registered", registration["type"])
        self.assertEqual("biomerte-service-authority/1", registration["protocol"])
        self.assertEqual(self.binding, registration["binding"])
        self.assertEqual(AUTHORITY, registration["authority"])
        self.assertEqual(self.grant["lease_ttl_s"], registration["lease_ttl_s"])
        self.assertEqual(1, registration["rpc_limit"])
        self.assertEqual(.7, registration["rpc_timeout_s"])

        envelope = self.envelope("provider.poll", provider=True)
        request = asyncio.create_task(self.post("/api/service-authorities/call", envelope))
        message = await socket.receive_json(timeout=1)
        busy = await self.post("/api/service-authorities/call", envelope)
        self.assertEqual(429, busy.status)
        await busy.read()
        await self.reply(socket, message)
        completed = await request
        self.assertEqual(200, completed.status)
        await completed.read()

    async def test_rpc_budget_requires_a_positive_finite_number(self):
        for value in (0, -1, True, "20", float("inf"), float("nan")):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "authority RPC timeout"):
                    ServiceAuthorities(self.coordinator, SECRET, rpc_timeout=value)

    async def test_native_reply_can_outlast_registration_deadline(self):
        socket = await self.authority_socket()
        self.services.timeout = .03
        self.services.rpc_timeout = .5
        envelope = self.envelope("provider.poll", provider=True)
        task = asyncio.create_task(self.post("/api/service-authorities/call", envelope))
        request = await socket.receive_json(timeout=1)
        self.assertEqual(envelope, request["envelope"])
        await asyncio.sleep(.06)
        await socket.send_json(dict(type="call_result", id=request["id"],
            binding=request["binding"], status=400, error="Invalid native signature"))
        response = await task
        self.assertEqual(400, response.status)
        self.assertEqual({"error": "Invalid native signature"}, await response.json())
        self.assertEqual({}, self.services.pending)

    async def test_rpc_expiry_cleans_pending_and_ignores_late_reply(self):
        socket = await self.authority_socket()
        self.services.rpc_timeout = .03
        envelope = self.envelope("provider.poll", provider=True)
        task = asyncio.create_task(self.post("/api/service-authorities/call", envelope))
        request = await socket.receive_json(timeout=1)
        response = await task
        self.assertEqual(503, response.status)
        self.assertEqual("Authority RPC deadline exceeded", await response.text())
        self.assertEqual({}, self.services.pending)
        await self.reply(socket, request, {"late": True})
        self.services.rpc_timeout = .5
        next_task = asyncio.create_task(self.post("/api/service-authorities/call", envelope))
        next_request = await socket.receive_json(timeout=1)
        self.assertNotEqual(request["id"], next_request["id"])
        await self.reply(socket, next_request, {"fences": []})
        next_response = await next_task
        self.assertEqual(200, next_response.status)
        self.assertEqual({"result": {"fences": []}}, await next_response.json())
        self.assertEqual({}, self.services.pending)

    async def test_registration_keeps_its_short_deadline(self):
        self.services.timeout = .03
        self.services.rpc_timeout = .5
        socket = await self.client.ws_connect(self.base + "/service-authority/example/connect",
                                              headers=self.headers)
        self.addAsyncCleanup(socket.close)
        message = await socket.receive(timeout=.2)
        self.assertIn(message.type, (WSMsgType.CLOSE, WSMsgType.CLOSED))
        self.assertEqual({}, self.services.links)

    async def test_preparation_only_for_provider_recovery_and_original_envelope_unchanged(self):
        socket = await self.authority_socket()
        for envelope in (self.envelope(resource=RESOURCE),
                         self.envelope("provider.claim", provider=True)):
            response = await self.post("/api/service-authorities/call", envelope)
            self.assertEqual(503, response.status)
            await response.read()
        attachment = self.envelope("stream.attach", provider=True, role="provider", session="a" * 32)
        response = await self.post("/api/service-authorities/call", attachment)
        # Ordinary prepare still supplies a temporary error. A definitive
        # retry hint requires a verified checkpoint and physical fence wait.
        self.assertEqual(503, response.status)
        await response.read()
        original = self.coordinator.current_grant

        def waiting_for_fence(service_id, *, preparation=False):
            grant = original(service_id, preparation=preparation)
            return dict(grant, state="waiting_for_external_fence") if preparation and grant else grant

        with patch.object(self.coordinator, "current_grant", side_effect=waiting_for_fence):
            response = await self.post("/api/service-authorities/call", attachment)
            self.assertEqual(409, response.status)
            self.assertIn("Superseded", (await response.json())["error"])
            response = await self.post("/api/service-authorities/call",
                                       self.envelope("stream.attach", role="server", session="a" * 32))
            self.assertEqual(503, response.status)
            await response.read()
        envelope = self.envelope("provider.poll", provider=True, cursor="original")
        task = asyncio.create_task(self.post("/api/service-authorities/call", envelope))
        request = await socket.receive_json(timeout=1)
        self.assertEqual(envelope, request["envelope"])
        self.assertTrue(request["preparation"])
        self.assertEqual(self.binding, request["binding"])
        await self.reply(socket, request, {"fences": []})
        response = await task
        self.assertEqual(200, response.status)
        self.assertEqual({"result": {"fences": []}}, await response.json())
        response = await self.post("/api/service-authorities/resolve", {"provider": PROVIDER})
        self.assertFalse((await response.json())["effect_ready"])
        response = await self.post("/api/service-authorities/resolve", {"resource": RESOURCE})
        self.assertEqual(503, response.status)
        await response.read()
        self.active()
        task = asyncio.create_task(self.post("/api/service-authorities/call", envelope))
        request = await socket.receive_json(timeout=1)
        self.assertFalse(request["preparation"])
        await self.reply(socket, request)
        await (await task).read()

    async def test_resolver_distinguishes_unmanaged_and_unavailable_and_exact_scope(self):
        socket = await self.authority_socket()
        self.active()
        response = await self.post("/api/service-authorities/resolve", {"resource": RESOURCE})
        value = await response.json()
        self.assertEqual(200, response.status)
        self.assertEqual(AUTHORITY, value["authority"])
        self.assertEqual(self.binding, value["binding"])
        response = await self.post("/api/service-authorities/resolve", {"resource": "unmanaged"})
        self.assertEqual(404, response.status)
        await response.read()
        response = await self.post("/api/service-authorities/call", self.envelope(resource="unmanaged"))
        self.assertEqual(403, response.status)
        await response.read()
        await socket.close()
        response = await self.post("/api/service-authorities/resolve", {"resource": RESOURCE})
        self.assertEqual(503, response.status)
        await response.read()
        self.clock.advance(600)
        response = await self.post("/api/service-authorities/resolve", {"resource": RESOURCE})
        self.assertEqual(503, response.status)
        await response.read()

    async def test_late_old_owner_reply_is_discarded_and_resumed_socket_cannot_replace_owner(self):
        old = await self.authority_socket()
        self.active()
        task = asyncio.create_task(self.post("/api/service-authorities/call",
                                             self.envelope(resource=RESOURCE)))
        request = await old.receive_json(timeout=1)
        self.clock.advance(6)
        new_grant = heartbeat(self.coordinator, self.spec, "mac")["assignments"][0]
        self.active(new_grant, "mac")
        await self.reply(old, request, {"id": "stale-lease"})
        response = await task
        self.assertEqual(503, response.status)
        await response.read()
        new = await self.authority_socket(grant_binding(new_grant))
        resumed = await self.client.ws_connect(self.base + "/service-authority/example/connect",
                                               headers=self.headers)
        await resumed.send_json({"type": "register", "binding": self.binding})
        self.assertIn((await resumed.receive(timeout=1)).type, (WSMsgType.CLOSE, WSMsgType.CLOSED))
        await resumed.close()
        await old.close()
        self.assertEqual(grant_binding(new_grant), self.services.links["example"]["binding"])
        response = await self.post("/api/service-authorities/resolve", {"resource": RESOURCE})
        self.assertEqual(grant_binding(new_grant), (await response.json())["binding"])
        self.assertFalse(new.closed)

    async def test_reply_requires_exact_binding_and_coordinator_epoch(self):
        socket = await self.authority_socket()
        self.active()
        task = asyncio.create_task(self.post("/api/service-authorities/call",
                                             self.envelope(resource=RESOURCE)))
        request = await socket.receive_json(timeout=1)
        await socket.send_json(dict(type="call_result", id=request["id"], status=200,
            binding=dict(self.binding, manifest_revision="f" * 64), result={"id": "wrong"}))
        response = await task
        self.assertEqual(503, response.status)
        await response.read()
        # A changed coordinator epoch invalidates a previously registered socket.
        self.coordinator.boot_epoch = "restarted"
        response = await self.post("/api/service-authorities/call", self.envelope(resource=RESOURCE))
        self.assertEqual(503, response.status)
        await response.read()

    async def test_logical_authority_inspection_keeps_native_transport_independent(self):
        socket = await self.authority_socket()
        self.active()
        session = "3" * 32
        raw = json.dumps(dict(authority=AUTHORITY, session=session, timestamp=int(time.time()))).encode()
        signature = hmac.new(service_authority_key(SECRET, AUTHORITY).encode(), raw,
                             hashlib.sha256).hexdigest()
        task = asyncio.create_task(self.client.post(self.base + "/stream/inspect", data=raw,
                                                    headers={"Authorization": "Router " + signature}))
        request = await socket.receive_json(timeout=1)
        grant = dict(id=session, authority=AUTHORITY, state="open")
        await socket.send_json(dict(type="inspect_result", id=request["id"],
                                    binding=request["binding"], status=200, grant=grant))
        response = await task
        self.assertEqual(200, response.status)
        self.assertEqual(grant, await response.json())
        self.assertEqual({NATIVE: SECRET}, self.authorities.secrets)
        response = await self.client.post(self.base + "/stream/inspect", data=raw,
                                         headers={"Authorization": "Router wrong"})
        self.assertEqual(401, response.status)
        await response.read()

    async def test_preparation_validation_http_requires_exact_grant_and_private_auth(self):
        response = await self.post("/api/service-coordinator/validate-preparation", self.binding)
        self.assertEqual(401, response.status)
        await response.read()
        response = await self.post("/api/service-coordinator/validate-preparation", self.binding, True)
        self.assertTrue((await response.json())["valid"])
        response = await self.post("/api/service-coordinator/validate", self.binding, True)
        self.assertFalse((await response.json())["valid"])

    def checkpoint(self, sequence=1, digest="a" * 64):
        return dict(service_id="example", sequence=sequence, digest=digest,
                    package={"signed": "opaque", "service_id": "example"})

    def replicate(self, checkpoint=None, targets=None):
        return dict(binding=self.binding, checkpoint=checkpoint or self.checkpoint(),
                    local_durable=True, targets=targets if targets is not None else [])

    async def helper_reply(self, socket, request, *, checkpoint=None, durable=True):
        value = request["checkpoint"]
        identity = ({key: value[key] for key in ("service_id", "sequence", "digest")}
                    if value else None)
        await socket.send_json(dict(type="checkpoint_result", id=request["id"],
            worker_id=request["worker_id"], worker_incarnation=request["worker_incarnation"],
            boot_epoch=request["boot_epoch"], binding=request["binding"], status=200,
            service_id=request["service_id"],
            checkpoint=checkpoint if checkpoint is not None else identity,
            result={"durable": durable}))

    async def test_membership_does_not_wait_for_a_helper_disk_scan(self):
        await self.helper_socket()
        response = await self.post("/api/service-checkpoints/status",
            dict(service_id="example", workers=[], membership_only=True), True)
        result = await response.json()
        self.assertEqual(200, response.status)
        self.assertTrue(result["membership_only"])
        self.assertEqual([dict(worker_id="mac", worker_incarnation="boot1")], result["workers"])
        self.assertFalse(self.helpers.pending)

    async def test_committed_root_does_not_wait_for_replica_garbage_collection(self):
        helper = await self.helper_socket()
        body = self.replicate(targets=[dict(worker_id="mac", worker_incarnation="boot1")])
        body["checkpoint"]["package"]["payload"] = {"state": {"format": "biomerte-controller-state/1"}}
        task = asyncio.create_task(self.post("/api/service-checkpoints/replicate", body, True))
        request = await helper.receive_json(timeout=1)
        self.assertEqual("checkpoint.put", request["type"])
        self.assertFalse(task.done())
        await self.helper_reply(helper, request)
        collection = await helper.receive_json(timeout=1)
        self.assertEqual("checkpoint.published", collection["type"])
        response = await asyncio.wait_for(task, 1)
        self.assertEqual(200, response.status)
        self.assertTrue((await response.json())["acknowledgements"][0]["durable"])
        await self.helper_reply(helper, collection)

    async def test_scoped_replica_negotiates_collection_of_witnessed_records(self):
        helper = await self.helper_socket(scoped_checkpoint_gc=True)
        body = self.replicate(targets=[dict(worker_id="mac", worker_incarnation="boot1")])
        body["checkpoint"]["package"]["payload"] = {"state": {"records": []}}
        task = asyncio.create_task(self.post("/api/service-checkpoints/replicate", body, True))
        pending = await helper.receive_json(timeout=1)
        self.assertEqual("checkpoint.put", pending["type"])
        self.assertIsNone(self.helpers.head("example"))
        await self.helper_reply(helper, pending)
        notification = await helper.receive_json(timeout=1)
        response = await asyncio.wait_for(task, 1)
        self.assertEqual(200, response.status)
        self.assertEqual("checkpoint.published", notification["type"])
        self.assertEqual(self.helpers.head("example")["digest"], notification["checkpoint"]["digest"])
        await self.helper_reply(helper, notification)

    async def test_checkpoint_replicates_to_standby_before_active_authority_exists(self):
        helper = await self.helper_socket()
        body = self.replicate(targets=[dict(worker_id="mac", worker_incarnation="boot1")])
        body["checkpoint"]["package"]["payload"] = {"state": {"records": []}}
        task = asyncio.create_task(self.post("/api/service-checkpoints/replicate", body, True))
        request = await helper.receive_json(timeout=1)
        self.assertEqual("checkpoint.put", request["type"])
        self.assertEqual(body["checkpoint"], request["checkpoint"])
        self.assertEqual(self.binding, request["binding"])
        self.assertEqual({}, self.services.links)
        await self.helper_reply(helper, request)
        response = await task
        value = await response.json()
        self.assertEqual(200, response.status)
        self.assertTrue(value["acknowledgements"][0]["durable"])
        self.assertEqual(1, value["head"]["sequence"])
        self.assertNotIn("package", self.helpers.head("example"))
        self.assertEqual({}, self.helpers.pending)

    async def test_owner_only_reference_requires_witness_grant_and_empty_replica_set(self):
        from unittest.mock import AsyncMock, Mock
        ref = {"service_id": "example", "sequence": 2, "digest": "b" * 64}
        scope, parent = "c" * 64, "a" * 64
        body = dict(self.replicate(ref), witness_reference={
            "scope_digest": scope, "previous_digest": parent})
        path = "/api/service-checkpoints/replicate"

        async def send(value, status):
            response = await self.post(path, value, True)
            self.assertEqual(status, response.status, await response.text())
            return await response.json() if status == 200 else None

        await send(body, 409)
        witness = Mock()
        witness.head.return_value = None
        witness.commit_reference = AsyncMock()
        self.helpers.durable_witness = witness
        await send(body, 409)
        witness.head.return_value = dict(ref, sequence=1, digest=parent,
                                         boot_epoch=self.binding["boot_epoch"])
        await send(dict(body, binding=dict(self.binding, grant_token="old")), 409)
        await send(dict(body, local_durable=False), 400)
        await send(dict(body, targets=[dict(worker_id="mac", worker_incarnation="boot1")]), 400)
        await send(dict(body, witness_reference=dict(scope_digest=scope, previous_digest="bad")), 400)
        witness.commit_reference.assert_not_awaited()
        value = await send(body, 200)
        self.assertTrue(value["owner_only_witness_reference"])
        self.assertEqual(ref, value["checkpoint"])
        self.assertEqual([], value["acknowledgements"])
        witness.commit_reference.assert_awaited_once_with(dict(ref, scope_digest=scope), parent)

        # A helper joining during the CAS requires a renewed target selection
        # and full replication before the publisher receives a successful reply.
        async def joining(*args):
            await self.helper_socket()
        witness.commit_reference.side_effect = joining
        await send(body, 409)
        await send(body, 409)
        self.assertEqual(2, witness.commit_reference.await_count)

    async def test_archived_reference_requires_same_lagging_links_and_original_witness_base(self):
        from unittest.mock import AsyncMock, Mock
        base = dict(service_id="example", sequence=1, digest="a" * 64)
        candidate = dict(base, sequence=2, digest="b" * 64)
        scope = "c" * 64
        witness = Mock()
        anchor = dict(base)
        witness.head.side_effect = lambda service: dict(anchor, scope_digest=scope, binding=None,
                                                         boot_epoch=self.coordinator.boot_epoch)
        async def commit(ref, previous):
            anchor.update({k: ref[k] for k in base})
        witness.commit_reference = AsyncMock(side_effect=commit)
        self.helpers.durable_witness = witness
        self.active()
        await self.helper_socket(worker="pi", pull_catchup=True)
        await self.helper_socket(worker="mac", pull_catchup=True)
        standby = {"worker_id": "mac", "worker_incarnation": "boot1"}
        archive = dict(archived=candidate, workers=[standby])
        body = dict(self.replicate(candidate), witness_reference=dict(scope_digest=scope, previous_digest=base["digest"]),
                    catchup_reference=archive)
        async def send(request, status):
            reply = await self.post("/api/service-checkpoints/replicate", request, True)
            self.assertEqual(reply.status, status, await reply.text())
            return await reply.json() if status == 200 else None
        for invalid in (dict(archive, archived=base), dict(archive, workers=[]),
                        dict(archive, workers=[standby, standby]), dict(archive, workers=[self.binding])):
            await send(dict(body, catchup_reference=invalid), 400)
        await send(dict(body, catchup_reference=dict(archive, workers=[dict(standby, worker_incarnation="old")])), 409)
        await send(dict(body, witness_reference=dict(scope_digest=scope, previous_digest="f"*64)), 409)
        peer = self.helpers.links[("mac", "example")]
        peer["pull_catchup"] = False
        await send(body, 409)
        peer["pull_catchup"] = True
        peer["legacy"] = True
        await send(body, 409)
        peer["legacy"] = False
        peer["retained_head"] = base
        await send(body, 409)
        peer["retained_head"] = None
        witness.commit_reference.assert_not_awaited()
        first = await send(body, 200)
        self.assertTrue(first["archived_catchup_reference"])
        self.assertEqual(first["acknowledgements"], [])
        await send(body, 200)  # A lost reply can retry the exact original reference.
        await send(dict(body, witness_reference=dict(scope_digest=scope, previous_digest="f"*64)), 409)
        peer["retained_head"] = base
        await send(body, 409)
        witness.commit_reference.assert_awaited_with(dict(candidate, scope_digest=scope), base["digest"])

        # Even a late receipt for the pre-CAS base must force full publication
        # if it arrives while competing with the owner's D1 round trip.
        next_ref = dict(base, sequence=3, digest="d" * 64)
        async def catches_up(ref, previous):
            peer["retained_head"] = candidate
            await commit(ref, previous)
        witness.commit_reference.side_effect = catches_up
        follow = dict(self.replicate(next_ref), witness_reference=dict(scope_digest=scope, previous_digest=candidate["digest"]),
                      catchup_reference=dict(archived=next_ref, workers=[standby]))
        await send(follow, 409)
        self.assertNotEqual(self.helpers.heads["example"]["digest"], next_ref["digest"])

    async def test_archived_reference_refuses_reconnected_peer_even_with_same_worker_incarnation(self):
        from unittest.mock import AsyncMock, Mock
        base = dict(service_id="example", sequence=1, digest="a" * 64)
        target = dict(base, sequence=2, digest="b" * 64)
        scope = "c" * 64
        witness = Mock()
        anchor = dict(base)
        witness.head.side_effect = lambda service: dict(anchor, scope_digest=scope,
                                                         boot_epoch=self.coordinator.boot_epoch, binding=None)
        self.helpers.durable_witness = witness
        self.active()
        await self.helper_socket(worker="pi", pull_catchup=True)
        original = await self.helper_socket(worker="mac", pull_catchup=True)
        async def reconnect(ref, previous):
            await original.close()
            await self.helper_socket(worker="mac", pull_catchup=True)
            anchor.update(target)
        witness.commit_reference = AsyncMock(side_effect=reconnect)
        body = dict(self.replicate(target), witness_reference=dict(scope_digest=scope, previous_digest=base["digest"]),
                    catchup_reference=dict(archived=target, workers=[dict(worker_id="mac", worker_incarnation="boot1")]))
        reply = await self.post("/api/service-checkpoints/replicate", body, True)
        self.assertEqual(reply.status, 409, await reply.text())
        witness.commit_reference.assert_awaited_once()

    async def test_durable_publication_preserves_active_binding_past_startup(self):
        case = self

        class Witness:
            sequence, digest = 1, "a" * 64

            def head(self, service_id):
                return dict(service_id=service_id, sequence=self.sequence,
                            digest=self.digest, binding=None,
                            boot_epoch=case.coordinator.boot_epoch,
                            durable_witness=True)

            async def commit(self, packet):
                self.sequence, self.digest = 2, "b" * 64

        witness = Witness()
        self.helpers.durable_witness = witness
        self.active()
        started = self.coordinator.services["example"]["grant"]["started"]
        while self.clock() - started <= self.spec["startup_grace_s"]:
            self.clock.advance(1)
            heartbeat(self.coordinator, self.spec, "pi", grant=self.grant,
                      healthy=True, **readiness(self.grant))
        response = await self.post("/api/service-checkpoints/replicate",
                                   self.replicate(self.checkpoint(2, "b" * 64)), True)
        reply = await response.json() if response.status == 200 else await response.text()
        self.assertEqual(200, response.status, reply)
        self.assertEqual(self.binding, reply["head"]["binding"])
        self.assertEqual(2, reply["head"]["sequence"])
        self.assertTrue(self.coordinator.validate(self.binding)["valid"])

    async def test_late_durable_commit_does_not_attach_a_stale_binding(self):
        case = self

        class Witness:
            sequence, digest = 1, "a" * 64

            def head(self, service_id):
                return dict(service_id=service_id, sequence=self.sequence,
                            digest=self.digest, binding=None,
                            boot_epoch=case.coordinator.boot_epoch,
                            durable_witness=True)

            async def commit(self, packet):
                case.clock.advance(20)
                self.sequence, self.digest = 2, "b" * 64

        self.helpers.durable_witness = Witness()
        self.active()
        response = await self.post("/api/service-checkpoints/replicate",
                                   self.replicate(self.checkpoint(2, "b" * 64)), True)
        self.assertEqual(409, response.status)
        await response.read()
        self.assertEqual(2, self.helpers.head("example")["sequence"])
        self.assertIsNone(self.helpers.head("example")["binding"])

    async def test_checkpoint_high_water_is_monotonic_and_is_lost_on_restart(self):
        response = await self.post("/api/service-checkpoints/replicate",
                                   self.replicate(self.checkpoint(3)), True)
        self.assertEqual(200, response.status)
        await response.read()
        for checkpoint in (self.checkpoint(2), self.checkpoint(3, "b" * 64)):
            response = await self.post("/api/service-checkpoints/replicate",
                                       self.replicate(checkpoint), True)
            self.assertEqual(409, response.status)
            await response.read()
        response = await self.post("/api/service-checkpoints/status",
                                   {"service_id": "example", "workers": []}, True)
        value = await response.json()
        self.assertEqual(3, value["head"]["sequence"])
        self.assertEqual(self.binding["boot_epoch"], value["boot_epoch"])
        self.coordinator.boot_epoch = "new-boot"
        self.assertIsNone(self.helpers.head("example"))
        response = await self.post("/api/service-checkpoints/replicate", self.replicate(), True)
        self.assertEqual(409, response.status)
        await response.read()

    async def test_checkpoint_ack_must_be_durable_and_exact_digest(self):
        helper = await self.helper_socket()
        body = self.replicate(targets=[dict(worker_id="mac", worker_incarnation="boot1")])
        for wrong in ("digest", "durability"):
            task = asyncio.create_task(self.post("/api/service-checkpoints/replicate", body, True))
            request = await helper.receive_json(timeout=1)
            if wrong == "digest":
                await self.helper_reply(helper, request,
                    checkpoint=dict(service_id="example", sequence=1, digest="b" * 64))
            else:
                await self.helper_reply(helper, request, durable=False)
            response = await task
            self.assertEqual(503, response.status)
            await response.read()
            self.assertIsNone(self.helpers.head("example"))

    async def test_checkpoint_helper_survives_child_unhealthy_and_rejects_old_incarnation(self):
        heartbeat(self.coordinator, self.spec, "mac", healthy=False)
        helper = await self.helper_socket()
        worker = dict(worker_id="mac", worker_incarnation="boot1")
        task = asyncio.create_task(self.post("/api/service-checkpoints/status",
            {"service_id": "example", "workers": [worker]}, True))
        request = await helper.receive_json(timeout=1)
        self.assertIsNone(request["binding"])
        self.assertEqual("checkpoint.status", request["type"])
        await self.helper_reply(helper, request)
        response = await task
        self.assertEqual(200, (await response.json())["workers"][0]["status"])
        self.clock.advance(6)
        heartbeat(self.coordinator, self.spec, "mac", incarnation="boot2")
        new = await self.helper_socket("mac", "boot2")
        resumed = await self.client.ws_connect(self.base + "/service-worker/mac/connect",
                                               headers=self.headers)
        await resumed.send_json(dict(type="register", worker_id="mac", worker_incarnation="boot1"))
        self.assertIn((await resumed.receive(timeout=1)).type, (WSMsgType.CLOSE, WSMsgType.CLOSED))
        await resumed.close()
        await helper.close()
        self.assertEqual(("mac", "boot2"), self.helpers.links[("mac", "example")]["key"])
        self.assertFalse(new.closed)

    async def test_checkpoint_rejects_late_reply_after_owner_expiry(self):
        helper = await self.helper_socket()
        body = self.replicate(targets=[dict(worker_id="mac", worker_incarnation="boot1")])
        task = asyncio.create_task(self.post("/api/service-checkpoints/replicate", body, True))
        request = await helper.receive_json(timeout=1)
        self.clock.advance(6)
        heartbeat(self.coordinator, self.spec, "mac")
        await self.helper_reply(helper, request)
        response = await task
        self.assertEqual(503, response.status)
        await response.read()
        self.assertIsNone(self.helpers.head("example"))

    async def chunk_reply(self, socket, request, result):
        await socket.send_json(dict(type="checkpoint_result", id=request["id"],
            worker_id=request["worker_id"], worker_incarnation=request["worker_incarnation"],
            boot_epoch=request["boot_epoch"], binding=request["binding"], status=200,
            service_id=request["service_id"], checkpoint=None, result=result))

    def receipt_pull(self):
        prior = b"the previous verified receipt"
        source = hashlib.sha256(prior).hexdigest()
        message = prior + b"!"
        descriptor = dict(digest=hashlib.sha256(message).hexdigest(), bytes=len(message))
        base = dict(service_id="example", sequence=1, digest="b" * 64)
        target = dict(service_id="example", sequence=2, digest="c" * 64)
        rows = [["1" * 32, source, 0, 10], ["2" * 32, source, 10, len(prior) - 10]]
        basis = dict(summary=dict(base=base, buckets={"ab": rows}), proof="d" * 64)
        body = dict(service_id="example", binding=self.binding,
                    worker=dict(worker_id="pi", worker_incarnation="boot1"),
                    offered_checkpoint=target, receipt_basis=basis, blocks=[descriptor])
        recipe = dict(descriptor, basis=base, receipt_prefix="ab",
                      copy_v1=[[source, 0, len(prior)], base64.b64encode(b"!").decode()])
        return body, recipe, message

    async def test_owner_root_negotiation_and_mixed_receipt_read(self):
        helper = await self.helper_socket(worker="pi")
        body, recipe, message = self.receipt_pull()
        common = {k: body[k] for k in ("service_id", "worker", "binding")}
        root = dict(common, checkpoint=body["offered_checkpoint"], receipt_copy_v1=True)
        path = "/api/service-checkpoints/"
        for owner_read in (False, True):
            request_body = dict(root)
            if not owner_read:
                request_body.pop("binding")
            task = asyncio.create_task(self.post(path + "get", request_body, True))
            request = await helper.receive_json(timeout=1)
            self.assertEqual(owner_read, request.get("receipt_copy_v1") is True)
            await helper.send_json(dict(type="checkpoint_result", id=request["id"], **body["worker"],
                boot_epoch=request["boot_epoch"], binding=request.get("binding"), status=200,
                service_id="example", checkpoint=root["checkpoint"],
                result=dict(package={"signed": True}, receipt_copy_v1=owner_read)))
            self.assertEqual(owner_read, (await (await task).json())["result"]["receipt_copy_v1"])
        literal = b"ordinary checkpoint bytes"
        full = dict(digest=hashlib.sha256(literal).hexdigest(), bytes=len(literal),
                    data=base64.b64encode(literal).decode())
        body["blocks"].append({k: full[k] for k in ("digest", "bytes")})
        task = asyncio.create_task(self.post(path + "chunk-get-many", body, True))
        request = await helper.receive_json(timeout=1)
        for k in ("receipt_basis", "offered_checkpoint", "blocks", "binding"):
            self.assertEqual(body[k], request[k])
        invalid = [dict(recipe, basis=dict(recipe["basis"], sequence=True)),
                   dict(recipe, receipt_prefix="de"), dict(recipe, bytes=True),
                   dict(recipe, copy_v1=[["f" * 64, 0, len(message)]]),
                   dict(recipe, copy_v1=[[recipe["copy_v1"][0][0], 1, len(message)]]),
                   dict(recipe, copy_v1=["!"]), dict(recipe, copy_v1=["YQ=="] * 65)]
        for bad in invalid:
            await self.chunk_reply(helper, request, {"blocks": [bad, full]})
        await self.chunk_reply(helper, request, {"blocks": [full, recipe]})
        await self.chunk_reply(helper, request, {"blocks": [recipe, full]})
        response = await task
        self.assertEqual(200, response.status)
        self.assertEqual([recipe, full], (await response.json())["result"]["blocks"])
        self.assertFalse(self.helpers.pending)

    async def test_receipt_read_limits_and_owner_scope(self):
        body, recipe, _ = self.receipt_pull()
        url = "/api/service-checkpoints/chunk-get-many"
        self.assertEqual(401, (await self.post(url, body)).status)
        wrong_worker = dict(worker_id="mac", worker_incarnation="boot1")
        for change in (dict(worker=wrong_worker), dict(binding=dict(self.binding, grant_token="other"))):
            self.assertEqual(409, (await self.post(url, dict(body, **change), True)).status)
        summary = body["receipt_basis"]["summary"]
        for updates in ({"offered_checkpoint": None}, {"offered_checkpoint": dict(body["offered_checkpoint"], service_id="other")},
                        {"receipt_basis": dict(summary=summary, proof="bad")},
                        {"receipt_basis": dict(proof="d"*64, summary=dict(summary, base=body["offered_checkpoint"]))},
                        {"receipt_basis": dict(proof="d"*64, summary=dict(summary, buckets={"ab": [None] * 385}))},
                        {"receipt_basis": dict(proof="d"*64, summary=dict(summary, buckets={"ab": [["0"*32, "e"*64, True, 8]]}))},
                        {"receipt_basis": dict(proof="d"*64, summary=dict(summary, buckets={"ab": ["x" * 133000]}))}):
            self.assertEqual(400, (await self.post(url, dict(body, **updates), True)).status)
        self.assertFalse(self.helpers.pending)

    async def test_full_read_fallback_with_or_without_a_standby_basis(self):
        helper = await self.helper_socket(worker="pi")
        body, recipe, message = self.receipt_pull()
        full = dict(body["blocks"][0], data=base64.b64encode(message).decode())
        for mode in ("legacy", "offered", "negotiated"):
            request_body = dict(body)
            if mode != "negotiated":
                request_body.pop("receipt_basis")
            if mode == "legacy":
                request_body.pop("offered_checkpoint")
            task = asyncio.create_task(self.post("/api/service-checkpoints/chunk-get-many", request_body, True))
            request = await helper.receive_json(timeout=1)
            self.assertEqual(mode != "legacy", "offered_checkpoint" in request)
            self.assertEqual(mode == "negotiated", "receipt_basis" in request)
            if mode != "negotiated":
                await self.chunk_reply(helper, request, {"blocks": [recipe]})
            await self.chunk_reply(helper, request, {"blocks": [dict(full, data="d3Jvbmc=")]})
            await self.chunk_reply(helper, request, {"blocks": [full]})
            self.assertEqual([full], (await (await task).json())["result"]["blocks"])

    async def test_multiple_bounded_literals_in_one_copy(self):
        helper = await self.helper_socket(worker="pi")
        body, recipe, _ = self.receipt_pull()
        prior = b"verified history" * 2048
        before = hashlib.sha256(prior).hexdigest()
        body["receipt_basis"]["summary"]["buckets"] = {"ab": [["1" * 32, before, 0, len(prior)]]}
        literal = b"x" * 10240
        raw = literal + prior + literal
        descriptor = dict(digest=hashlib.sha256(raw).hexdigest(), bytes=len(raw))
        body["blocks"] = [descriptor]
        text = base64.b64encode(literal).decode()
        recipe.update(descriptor, copy_v1=[text, [before, 0, len(prior)], text])
        task = asyncio.create_task(self.post("/api/service-checkpoints/chunk-get-many", body, True))
        request = await helper.receive_json(timeout=1)
        await self.chunk_reply(helper, request, {"blocks": [recipe]})
        self.assertEqual([recipe], (await (await task).json())["result"]["blocks"])

    async def test_chunk_put_requires_exact_durable_ack_without_recording_a_head(self):
        helper = await self.helper_socket()
        raw = b"bounded fixture"
        key = hashlib.sha256(raw).hexdigest()
        body = dict(service_id="example", worker=dict(worker_id="mac", worker_incarnation="boot1"),
            binding=self.binding, chunk=dict(digest=key, data=base64.b64encode(raw).decode()))
        good = dict(digest=key, bytes=len(raw), durable=True)
        for result in (dict(good, digest="f" * 64), dict(good, bytes=len(raw)+1),
                       dict(good, durable=False), good):
            task = asyncio.create_task(self.post("/api/service-checkpoints/chunk-put", body, True))
            request = await helper.receive_json(timeout=1)
            self.assertEqual("checkpoint.chunk.put", request["type"])
            self.assertEqual(key, request["chunk"]["digest"])
            await self.chunk_reply(helper, request, result)
            response = await task
            self.assertEqual(200 if result == good else 503, response.status)
            await response.read()
            self.assertIsNone(self.helpers.head("example"))
            self.assertEqual({}, self.helpers.pending)

    async def test_chunk_reads_reject_corrupt_bytes_or_unrequested_missing_digests(self):
        helper = await self.helper_socket()
        raw = b"expected"
        key = hashlib.sha256(raw).hexdigest()
        common = dict(service_id="example", worker=dict(worker_id="mac", worker_incarnation="boot1"),
                      binding=self.binding)
        task = asyncio.create_task(self.post("/api/service-checkpoints/chunk-get",
            dict(common, chunk={"digest": key}), True))
        request = await helper.receive_json(timeout=1)
        await self.chunk_reply(helper, request, dict(digest=key, bytes=len(raw),
            data=base64.b64encode(b"tampered").decode()))
        response = await task
        self.assertEqual(503, response.status)
        await response.read()
        task = asyncio.create_task(self.post("/api/service-checkpoints/chunk-missing",
            dict(common, digests=[key]), True))
        request = await helper.receive_json(timeout=1)
        await self.chunk_reply(helper, request, {"missing": ["a" * 64]})
        response = await task
        self.assertEqual(503, response.status)
        await response.read()

    async def test_chunk_batch_requires_every_exact_durable_receipt_in_order(self):
        helper = await self.helper_socket()
        raw = [b"first signed block", b"second signed block"]
        blocks = [dict(digest=hashlib.sha256(b).hexdigest(), data=base64.b64encode(b).decode())
                  for b in raw]
        good = [dict(digest=block["digest"], bytes=len(b), durable=True)
                for block, b in zip(blocks, raw)]
        body = dict(service_id="example", worker=dict(worker_id="mac", worker_incarnation="boot1"),
                    binding=self.binding, blocks=blocks)
        task = asyncio.create_task(self.post("/api/service-checkpoints/chunk-put-many", body, True))
        request = await helper.receive_json(timeout=1)
        self.assertEqual("checkpoint.chunk.put_many", request["type"])
        self.assertEqual([dict(v, bytes=len(b)) for v, b in zip(blocks, raw)], request["blocks"])
        # A mismatched reply must leave the original request awaiting its real receipts.
        for wrong in [good[:1], good[::-1], [good[0], good[0]],
                      [good[0], dict(good[1], bytes=True)],
                      [dict(good[0], durable=False), good[1]]]:
            await self.chunk_reply(helper, request, {"receipts": wrong})
        await self.chunk_reply(helper, request, {"receipts": good})
        response = await task
        self.assertEqual(200, response.status)
        self.assertEqual(good, (await response.json())["result"]["receipts"])
        self.assertIsNone(self.helpers.head("example"))
        self.assertEqual({}, self.helpers.pending)

    async def test_chunk_batch_limits_and_stale_binding_fail_before_forwarding(self):
        def block(raw):
            return dict(digest=hashlib.sha256(raw).hexdigest(), data=base64.b64encode(raw).decode())
        small = block(b"small")
        base = dict(service_id="example", worker=dict(worker_id="mac", worker_incarnation="boot1"),
                    binding=self.binding)
        over_bytes = [block(bytes([n]) * (256 * 1024)) for n in range(4)] + [small]
        for blocks in ([], [small, small], [small] * 257, [dict(small, digest="0" * 64)], over_bytes):
            response = await self.post("/api/service-checkpoints/chunk-put-many", dict(base, blocks=blocks), True)
            self.assertEqual(400, response.status)
            await response.read()
        response = await self.post("/api/service-checkpoints/chunk-put-many",
            dict(base, blocks=[small], binding=dict(self.binding, grant_token="stale")), True)
        self.assertEqual(409, response.status)
        await response.read()
        self.assertEqual({}, self.helpers.pending)

    async def test_chunk_request_refuses_stale_grant_bad_digest_and_oversize(self):
        raw = b"x"
        body = dict(service_id="example", worker=dict(worker_id="mac", worker_incarnation="boot1"),
            binding=dict(self.binding, grant_token="stale"), chunk=dict(
                digest=hashlib.sha256(raw).hexdigest(), data=base64.b64encode(raw).decode()))
        response = await self.post("/api/service-checkpoints/chunk-put", body, True)
        self.assertEqual(409, response.status)
        await response.read()
        body["binding"] = self.binding
        body["chunk"]["digest"] = "a" * 64
        response = await self.post("/api/service-checkpoints/chunk-put", body, True)
        self.assertEqual(400, response.status)
        await response.read()
        raw = b"x" * (256 * 1024 + 1)
        body["chunk"] = dict(digest=hashlib.sha256(raw).hexdigest(),
                             data=base64.b64encode(raw).decode())
        response = await self.post("/api/service-checkpoints/chunk-put", body, True)
        self.assertEqual(400, response.status)
        await response.read()
        self.assertEqual({}, self.helpers.pending)

    async def test_root_gc_notification_follows_witness_publication(self):
        helper = await self.helper_socket()
        checkpoint = self.checkpoint()
        checkpoint["package"]["payload"] = {"state": {"format": "biomerte-controller-state/1"}}
        body = self.replicate(checkpoint, [dict(worker_id="mac", worker_incarnation="boot1")])
        task = asyncio.create_task(self.post("/api/service-checkpoints/replicate", body, True))
        request = await helper.receive_json(timeout=1)
        self.assertIsNone(self.helpers.head("example"))
        await self.helper_reply(helper, request)
        published = await helper.receive_json(timeout=1)
        self.assertEqual("checkpoint.published", published["type"])
        self.assertEqual(checkpoint["digest"], self.helpers.head("example")["digest"])
        await self.helper_reply(helper, published)
        response = await task
        self.assertEqual(200, response.status)
        await response.read()
        self.assertNotIn("package", self.helpers.head("example"))



if __name__ == "__main__":
    unittest.main()

"""In-flight checkpoint relay to independent per-service, per-worker helpers.

The gateway holds no checkpoint journal or authoritative freshness claim.
Helpers authenticate the package, retain high water locally, and fsync before
acknowledging. A coordinator boot change invalidates every in-flight receipt.
"""
import asyncio
import base64
import hashlib
import ipaddress
import json
import re
import uuid
from collections import deque
from urllib.parse import urlsplit

from aiohttp import web, WSMsgType

from .service_transport import authorize_coordinator, REPLY_STATUSES
from .durable_witness import WitnessError


PROTOCOL = "biomerte-service-checkpoint/1"
BLOCK_BYTES = 256 * 1024
BATCH_BYTES = 4 * BLOCK_BYTES
BATCH_BLOCKS = 256
MAX_CATCHUP_OFFERS = 64
CATCHUP_OFFER_SECONDS = 90


def chunk_digest(value):
    if not isinstance(value, str) or re.fullmatch("[0-9a-f]{64}", value) is None:
        raise ValueError("Exact controller block digest required")
    return value


def chunk_payload(value, data=False):
    if not isinstance(value, dict):
        raise ValueError("Controller block descriptor required")
    key = chunk_digest(value.get("digest"))
    result = {"digest": key}
    if data:
        encoded = value.get("data")
        if not isinstance(encoded, str) or len(encoded) > ((BLOCK_BYTES + 2) // 3) * 4:
            raise ValueError("Bounded controller block required")
        raw = base64.b64decode(encoded, validate=True)
        if not 0 < len(raw) <= BLOCK_BYTES or hashlib.sha256(raw).hexdigest() != key:
            raise ValueError("Controller block digest mismatch")
        result.update(data=encoded, bytes=len(raw))
    return result


def chunk_keys(value):
    if not isinstance(value, list) or len(value) > 256:
        raise ValueError("At most 256 controller block digests required")
    if len({chunk_digest(key) for key in value}) != len(value):
        raise ValueError("Duplicate controller block digest")
    return value


def chunk_batch(values):
    if not isinstance(values, list) or not 1 <= len(values) <= BATCH_BLOCKS:
        raise ValueError("Expected a bounded nonempty block batch")
    blocks, seen, total = [], set(), 0
    for value in values:
        block = chunk_payload(value, data=True)
        total += block["bytes"]
        if total > BATCH_BYTES or block["digest"] in seen:
            raise ValueError("Duplicate or oversized block batch")
        seen.add(block["digest"])
        blocks.append(block)
    return blocks


def block_descriptors(values):
    if not isinstance(values, list) or not 1 <= len(values) <= BATCH_BLOCKS:
        raise ValueError("Bounded nonempty block list required")
    sizes = {}
    for block in values:
        if not isinstance(block, dict):
            raise ValueError("Block descriptor required")
        key = chunk_digest(block.get("digest"))
        size = block.get("bytes")
        if key in sizes or type(size) is not int or not 0 < size <= BLOCK_BYTES:
            raise ValueError("Distinct exact block descriptors required")
        sizes[key] = size
    if sum(sizes.values()) > BATCH_BYTES:
        raise ValueError("Oversized block read")
    return sizes


def durable_receipt(result, key, size):
    return (isinstance(result, dict) and result.get("digest") == key
            and type(result.get("bytes")) is int and result["bytes"] == size
            and result.get("durable") is True)


def checkpoint_identity(value, service_id):
    if (not isinstance(value, dict) or value.get("service_id") != service_id or
            type(value.get("sequence")) is not int or value["sequence"] < 0 or
            not isinstance(value.get("digest"), str) or
            not re.fullmatch("[0-9a-f]{64}", value["digest"])):
        raise ValueError("Exact service, nonnegative sequence and checkpoint digest required")
    return {key: value[key] for key in ("service_id", "sequence", "digest")}


def receipt_read(body, binding):
    """Carry the owner's signed-target hint; the enrolled owner verifies the standby proof."""
    offered, basis = body.get("offered_checkpoint"), body.get("receipt_basis")
    if worker_identity(body.get("worker")) != (binding["worker_id"], binding["worker_incarnation"]):
        raise web.HTTPConflict(text="Checkpoint transfer requires the current owner grant")
    service = binding["service_id"]
    if checkpoint_identity(offered, service) != offered:
        raise ValueError("Exact offered checkpoint required")
    options = {"offered_checkpoint": offered}
    if basis is None:
        return options, None
    if not isinstance(basis, dict) or set(basis) != {"summary", "proof"}:
        raise ValueError("Expected receipt basis and proof")
    chunk_digest(basis["proof"])
    summary = basis["summary"]
    if (not isinstance(summary, dict) or set(summary) != {"base", "buckets"} or
            len(json.dumps(summary, separators=(",", ":")).encode()) > 129 * 1024):
        raise ValueError("Bounded receipt summary required")
    base, buckets = summary["base"], summary["buckets"]
    if (checkpoint_identity(base, service) != base or base["sequence"] >= offered["sequence"] or
            not isinstance(buckets, dict) or not 1 <= len(buckets) <= 8):
        raise ValueError("Earlier same-service base and bounded receipt buckets required")
    spans = {}
    for prefix, rows in buckets.items():
        if (not re.fullmatch("[0-9a-f]{2}", prefix) or not isinstance(rows, list)
                or not 1 <= len(rows) <= 384):
            raise ValueError("Invalid receipt bucket")
        by_digest = {}
        for row in rows:
            if (not isinstance(row, list) or len(row) != 4 or not isinstance(row[0], str)
                    or not re.fullmatch("[0-9a-f]{32}", row[0])
                    or type(row[2]) is not int or type(row[3]) is not int
                    or row[2] < 0 or not 0 < row[3] <= BLOCK_BYTES - row[2]):
                raise ValueError("Invalid receipt summary range")
            by_digest.setdefault(chunk_digest(row[1]), []).append((row[2], row[2] + row[3]))
        spans[prefix] = {}
        for key, intervals in by_digest.items():
            merged = []
            for start, end in sorted(intervals):
                if merged and start <= merged[-1][1]:
                    merged[-1][1] = max(merged[-1][1], end)
                else:
                    merged.append([start, end])
            spans[prefix][key] = merged
    options["receipt_basis"] = basis
    return options, (base, spans)


def read_result(blocks, expected, receipt_ranges):
    """Full blocks are hash checked here. The receiving helper verifies each expanded copy digest."""
    if not isinstance(blocks, list) or len(blocks) != len(expected):
        raise ValueError("Incomplete block batch")
    result = []
    for block, (key, size) in zip(blocks, expected):
        if (not isinstance(block, dict) or block.get("digest") != key or
                ("bytes" in block and (type(block["bytes"]) is not int or block["bytes"] != size))):
            raise ValueError("Wrong returned block descriptor")
        if "copy_v1" not in block:
            full = chunk_payload(block, data=True)
            if full["bytes"] != size:
                raise ValueError("Wrong returned block size")
            result.append(full)
            continue
        if (not receipt_ranges or set(block) != {"digest", "bytes", "basis", "receipt_prefix", "copy_v1"}
                or checkpoint_identity(block["basis"], receipt_ranges[0]["service_id"]) != receipt_ranges[0]
                or block["basis"] != receipt_ranges[0] or not isinstance(block["receipt_prefix"], str)
                or block["receipt_prefix"] not in receipt_ranges[1]):
            raise ValueError("Unnegotiated receipt copy")
        parts = block["copy_v1"]
        if not isinstance(parts, list) or not 1 <= len(parts) <= 64:
            raise ValueError("Invalid receipt copy")
        allowed = receipt_ranges[1][block["receipt_prefix"]]
        total = 0
        for part in parts:
            if isinstance(part, str):
                if not part or len(part) > ((16 * 1024 + 2) // 3) * 4:
                    raise ValueError("Invalid receipt literal")
                length = len(base64.b64decode(part, validate=True))
                if not 0 < length <= 16 * 1024:
                    raise ValueError("Invalid receipt literal")
            else:
                if (not isinstance(part, list) or len(part) != 3 or type(part[1]) is not int
                        or type(part[2]) is not int or part[2] <= 0
                        or not any(lo <= part[1] and part[1] + part[2] <= hi
                                   for lo, hi in allowed.get(chunk_digest(part[0]), ()))):
                    raise ValueError("Copy outside negotiated receipt ranges")
                length = part[2]
            total += length
        if total != size:
            raise ValueError("Wrong expanded receipt size")
        result.append(block)
    return result


def worker_identity(value):
    if (not isinstance(value, dict) or
            set(value) != {"worker_id", "worker_incarnation"} or
            any(not isinstance(v, str) or not v for v in value.values())):
        raise ValueError("Exact worker identity required")
    return value["worker_id"], value["worker_incarnation"]


def lan_endpoint(value):
    if value is None:
        return None
    if (not isinstance(value, dict) or set(value) != {"url", "cert_sha256"} or
            not isinstance(value["url"], str)):
        raise ValueError("Pinned HTTPS checkpoint LAN endpoint required")
    url = urlsplit(value["url"])
    if (url.scheme != "https" or not url.hostname or url.username is not None or
            url.password is not None or url.path not in ("", "/") or url.query or url.fragment or
            url.port == 0):
        raise ValueError("Private HTTPS checkpoint LAN origin required")
    address = ipaddress.ip_address(url.hostname)
    if not address.is_private or address.is_multicast or address.is_unspecified:
        raise ValueError("Private HTTPS checkpoint LAN origin required")
    return {"url": value["url"].rstrip("/"), "cert_sha256": chunk_digest(value["cert_sha256"])}


class CheckpointWorkers:
    def __init__(self, coordinator, *, limit=32, timeout=10, durable_witness=None):
        self.coordinator = coordinator
        self.durable_witness = durable_witness
        self.links = {}
        self.pending = {}
        self.closing = set()
        self.collections = {}
        self.limit = limit
        self.timeout = timeout
        self.heads = {}
        self.archived_references = {}
        self.head_epoch = coordinator.boot_epoch
        coordinator.checkpoint_head = self.head

    def head(self, service_id):
        if self.head_epoch != self.coordinator.boot_epoch:
            self.heads.clear()
            self.archived_references.clear()
            self.head_epoch = self.coordinator.boot_epoch
        value = self.heads.get(service_id)
        anchor = self.durable_witness.head(service_id) if self.durable_witness else None
        if anchor and (value is None or anchor["sequence"] > value["sequence"] or
                       anchor["digest"] != value["digest"]):
            return anchor
        return value

    def _check_head(self, identity):
        previous = self.head(identity["service_id"])
        if previous and (identity["sequence"] < previous["sequence"] or
                (identity["sequence"] == previous["sequence"] and
                 identity["digest"] != previous["digest"])):
            raise web.HTTPConflict(text="Checkpoint is older than or conflicts with current high water")

    def _current(self, key, link, service_id=None):
        scope = link["service_id"]
        return ((service_id is None or service_id == scope) and
                self.links.get((key[0], scope)) is link and not link["socket"].closed and
                link["boot_epoch"] == self.coordinator.boot_epoch and
                self.coordinator.worker_current(*key, service_id=scope))

    def _require_owner_only(self, binding):
        service_id = binding["service_id"]
        if (not self.durable_witness or not self.durable_witness.head(service_id)
                or any(worker != binding["worker_id"] and scope == service_id
                       and self._current(link["key"], link, service_id)
                       for (worker, scope), link in self.links.items())):
            raise web.HTTPConflict(text="Full checkpoint publication required")

    def _lagging_links(self, binding, base, workers, identity):
        service = binding["service_id"]
        links = {link["key"]: link for link in self.links.values()
                 if self._current(link["key"], link, service)}
        owner = (binding["worker_id"], binding["worker_incarnation"])
        if (set(links) != workers | {owner} or not links[owner].get("pull_catchup") or links[owner].get("legacy")
                or any(not self.needs_catchup(links[key], base)
                       or links[key].get("legacy") or links[key].get("retained_head") == identity
                       for key in workers)):
            raise web.HTTPConflict(text="Standby custody changed; full checkpoint publication required")
        return links

    def _archived_admission(self, binding, identity, reference, archive):
        if (not isinstance(archive, dict) or set(archive) != {"archived", "workers"}
                or archive["archived"] != identity
                or checkpoint_identity(archive["archived"], binding["service_id"]) != identity
                or not isinstance(archive["workers"], list) or not archive["workers"]):
            raise ValueError("Exact archived checkpoint and nonempty standby identities required")
        workers = {worker_identity(worker) for worker in archive["workers"]}
        if len(workers) != len(archive["workers"]) or any(key[0] == binding["worker_id"] for key in workers):
            raise ValueError("Distinct archived catch-up standby identities required")
        service = binding["service_id"]
        base = self.catchup_head(service)
        anchor = self.durable_witness.head(service) if base else None
        if (not base or not anchor or base["binding"] != binding
                or anchor.get("scope_digest") != reference["scope_digest"]):
            raise web.HTTPConflict(text="Witnessed same-grant catch-up base required")
        if base["checkpoint"] == identity:
            # A lost response may retry the latest commit. Check the original
            # base again: a standby that retained it during the CAS is ready.
            prior = self.archived_references.get(service)
            if (not prior or prior["identity"] != identity or prior["reference"] != reference
                    or prior["workers"] != workers or prior["base"]["binding"] != binding):
                raise web.HTTPConflict(text="Exact archived publication retry required")
            self._recheck_archived(prior)
            return prior
        if (base["checkpoint"]["digest"] != reference["previous_digest"]
                or base["checkpoint"]["sequence"] >= identity["sequence"]):
            raise web.HTTPConflict(text="Archived publication does not extend witnessed base")
        links = self._lagging_links(binding, base, workers, identity)
        return dict(identity=identity, reference=reference, workers=workers, base=base, links=links)

    def _recheck_archived(self, admission):
        base, identity = admission["base"], admission["identity"]
        links = self._lagging_links(base["binding"], base, admission["workers"], identity)
        if any(link is not admission["links"][key] for key, link in links.items()):
            raise web.HTTPConflict(text="Checkpoint helper connection changed during durable publication")

    async def _registration(self, socket, worker_id):
        """Bind a socket once. Legacy helpers prove their own nonempty scope."""
        value = await socket.receive_json()
        if not isinstance(value, dict) or value.get("type") != "register":
            raise ValueError("Worker registration required")
        key = worker_identity({k: value.get(k) for k in ("worker_id", "worker_incarnation")})
        if key[0] != worker_id or not self.coordinator.worker_current(*key):
            raise ValueError("Current supervisor incarnation required")
        epoch = self.coordinator.boot_epoch
        legacy = "service_id" not in value
        if legacy:
            # The deployed v1 helper reads requests before its registration ACK.
            # This probe is read only and stays on this exact authenticated
            # socket; no ordinary pending RPC can satisfy it or infer a scope.
            identity = uuid.uuid4().hex
            await socket.send_json(dict(type="checkpoint.status", id=identity,
                worker_id=key[0], worker_incarnation=key[1], boot_epoch=epoch,
                binding=None, checkpoint=None))
            reply = await socket.receive_json()
            if (not isinstance(reply, dict) or reply.get("type") != "checkpoint_result" or
                    reply.get("id") != identity or reply.get("worker_id") != key[0] or
                    reply.get("worker_incarnation") != key[1] or
                    reply.get("boot_epoch") != epoch or "binding" not in reply or
                    reply["binding"] is not None or type(reply.get("status")) is not int or
                    reply["status"] != 200 or not isinstance(reply.get("result"), dict) or
                    reply["result"].get("durable") is not True):
                raise ValueError("Exact durable legacy helper scope proof required")
            checkpoint = reply.get("checkpoint")
            service_id = checkpoint.get("service_id") if isinstance(checkpoint, dict) else None
            checkpoint_identity(checkpoint, service_id)
            if "service_id" in reply and reply["service_id"] != service_id:
                raise ValueError("Legacy helper scope proof disagrees")
        else:
            service_id = value["service_id"]
        if (not isinstance(service_id, str) or not service_id or
                service_id not in self.coordinator.services or
                epoch != self.coordinator.boot_epoch or
                not self.coordinator.worker_current(*key, service_id=service_id)):
            raise ValueError("Current configured service supervisor required")
        return dict(socket=socket, key=key, service_id=service_id,
                    boot_epoch=epoch, legacy=legacy, checkpoint_lan=lan_endpoint(value.get("checkpoint_lan")),
                    membership_updates=value.get("membership_updates") is True,
                    scoped_checkpoint_gc=not legacy and value.get("scoped_checkpoint_gc") is True,
                    pull_catchup=value.get("pull_catchup") is True, retained_head=None)

    def catchup_head(self, service_id):
        head = self.head(service_id)
        binding = (head or {}).get("binding")
        if not binding or not self.durable_witness or not self.coordinator.validate_preparation(binding)["valid"]:
            return None
        owner = self.links.get((binding["worker_id"], service_id))
        if (not owner or not owner.get("pull_catchup") or owner["key"][1] != binding["worker_incarnation"]
                or not self._current(owner["key"], owner, service_id)):
            return None
        anchor = self.durable_witness.head(service_id)
        if not anchor or checkpoint_identity(anchor, service_id) != checkpoint_identity(head, service_id):
            return None
        return dict(type="checkpoint.catch_up", service_id=service_id, boot_epoch=head["boot_epoch"],
                    binding=binding, checkpoint=checkpoint_identity(head, service_id),
                    checkpoint_lan=owner.get("checkpoint_lan"))

    def needs_catchup(self, link, head):
        return bool(head and link.get("pull_catchup") and link["key"][0] != head["binding"]["worker_id"]
                    and link.get("retained_head") != head["checkpoint"])

    def remember_offer(self, link, offer):
        if link.get("offered_binding") != offer["binding"]:
            link["offered_binding"] = dict(offer["binding"])
            link["recent_offers"] = deque(maxlen=MAX_CATCHUP_OFFERS)
            link.pop("push_base", None)
            link.pop("pulling", None)
        offers = link["recent_offers"]
        now = self.coordinator.clock()
        while offers and offers[0][1] <= now:
            offers.popleft()
        ref = offer["checkpoint"]
        if not offers or offers[-1][0] != ref:
            offers.append((ref, now + CATCHUP_OFFER_SECONDS))

    def recently_offered(self, link, head, ref):
        if not head or not isinstance(ref, dict) or link.get("offered_binding") != head["binding"]:
            return False
        now = self.coordinator.clock()
        return any(offered == ref and expires > now for offered, expires in link["recent_offers"])

    def caught_up(self, link, reply):
        service = link["service_id"]
        head = self.catchup_head(service)
        if (not self._current(link["key"], link, service) or not self.needs_catchup(link, head)
                or reply.get("binding") != head["binding"] or reply.get("service_id") != service):
            return
        ref = reply.get("checkpoint")
        if not isinstance(ref, dict) or set(ref) != {"service_id", "sequence", "digest"}:
            return
        try:
            ref = checkpoint_identity(ref, service)
        except ValueError:
            return
        exact = ref == head["checkpoint"]
        if exact:
            link["retained_head"] = head["checkpoint"]
        if self.recently_offered(link, head, ref) or (
                link.get("offered_binding") == head["binding"] and link.get("pulling") == ref):
            # The authenticated helper retained an actual recent offer under this
            # grant. Use its exact ref to attempt a new push, never as a current ACK.
            previous = link.get("push_base")
            if not previous or previous["sequence"] < ref["sequence"]:
                link["push_base"] = dict(ref)
            elif not exact:
                return
        elif not exact:
            # A socket write may yield under backpressure after the peer has
            # already replied. Admit the receipt only once the write succeeds.
            sending = link.get("sending_offer")
            if sending and sending["binding"] == head["binding"] and sending["checkpoint"] == ref:
                link["early_receipt"] = dict(binding=head["binding"], checkpoint=ref, service_id=service)
            return
        self.membership_changed(service, exclude=link)

    def offer_catchup(self, head):
        # Coalesce head changes while a socket write is stalled.
        if not head:
            return
        async def send(link):
            try:
                while link.get("offer"):
                    value = link.pop("offer")
                    link["sending_offer"] = value
                    await link["socket"].send_json(value)
                    self.remember_offer(link, value)
                    link.pop("sending_offer")
                    early = link.pop("early_receipt", None)
                    if early:
                        self.caught_up(link, early)
            except (ConnectionError, RuntimeError):
                pass
            finally:
                link.pop("sending_offer", None)
                link.pop("early_receipt", None)
                link.pop("offering", None)
        for link in self.links.values():
            if link["service_id"] == head["service_id"] and self.needs_catchup(link, head):
                link["offer"] = head
                if not link.get("offering"):
                    task = asyncio.create_task(send(link))
                    link["offering"] = task
                    self.closing.add(task)
                    task.add_done_callback(self.closing.discard)

    def membership_changed(self, service_id, exclude=None):
        async def notify(link):
            try:
                await link["socket"].send_json(dict(type="membership_changed", service_id=service_id,
                                                    boot_epoch=link["boot_epoch"]))
            except (ConnectionError, RuntimeError):
                pass

        for link in self.links.values():
            if (link is exclude or link["service_id"] != service_id or
                    not link.get("membership_updates") or link["socket"].closed):
                continue
            task = asyncio.create_task(notify(link))
            self.closing.add(task)
            task.add_done_callback(self.closing.discard)

    async def connect(self, request):
        authorize_coordinator(request, self.coordinator)
        worker_id = request.match_info["worker_id"]
        socket = web.WebSocketResponse(heartbeat=15, max_msg_size=0)
        await socket.prepare(request)
        link = None
        try:
            candidate = await asyncio.wait_for(
                self._registration(socket, worker_id), self.timeout)
            key, service_id = candidate["key"], candidate["service_id"]
            slot = (worker_id, service_id)
            # No await between the last liveness/epoch check and insertion.
            if (candidate["boot_epoch"] != self.coordinator.boot_epoch or
                    not self.coordinator.worker_current(*key, service_id=service_id)):
                raise ValueError("Helper registration changed")
            old = self.links.get(slot)
            if old and self._current(old["key"], old):
                raise ValueError("Current helper already connected for this service")
            link = candidate
            self.links[slot] = link
            if old:
                closing = asyncio.create_task(old["socket"].close(
                    code=1008, message=b"Worker incarnation superseded"))
                self.closing.add(closing)
                closing.add_done_callback(self.closing.discard)
            await socket.send_json(dict(type="registered", protocol=PROTOCOL,
                worker_id=key[0], worker_incarnation=key[1], service_id=service_id,
                boot_epoch=link["boot_epoch"]))
            self.membership_changed(service_id, exclude=link)
            self.offer_catchup(self.catchup_head(service_id))
            async for message in socket:
                if message.type != WSMsgType.TEXT:
                    continue
                try:
                    reply = json.loads(message.data)
                    if not isinstance(reply, dict):
                        continue
                    if reply.get("type") == "checkpoint.caught_up":
                        self.caught_up(link, reply)
                        continue
                    if reply.get("type") == "checkpoint.pulling":
                        # Pin only one issued offer on this authenticated socket.
                        # A slow pull may outlive our rolling offer history.
                        head = self.catchup_head(service_id)
                        ref = reply.get("checkpoint")
                        if (head and reply.get("service_id") == service_id and reply.get("binding") == head["binding"]
                                and self.recently_offered(link, head, ref)):
                            link["pulling"] = ref
                        continue
                    pending = self.pending.get(service_id, {}).get(reply.get("id"))
                    if (not pending or pending["link"] is not link or
                            pending["future"].done() or reply.get("type") != "checkpoint_result" or
                            reply.get("worker_id") != key[0] or
                            reply.get("worker_incarnation") != key[1] or
                            reply.get("boot_epoch") != pending["boot_epoch"] or
                            "binding" not in reply or reply["binding"] != pending["binding"] or
                            pending["service_id"] != service_id or
                            (not link["legacy"] and reply.get("service_id") != service_id) or
                            ("service_id" in reply and reply["service_id"] != service_id) or
                            type(reply.get("status")) is not int or
                            (reply["status"] not in REPLY_STATUSES and
                             not (reply["status"] == 507 and pending["operation"] in (
                                 "checkpoint.put", "checkpoint.chunk.put", "checkpoint.chunk.put_many")))):
                        continue
                    if reply["status"] == 200:
                        checkpoint = reply.get("checkpoint")
                        if checkpoint is not None:
                            checkpoint_identity(checkpoint, pending["service_id"])
                        if (pending["checkpoint"] is not None and
                                checkpoint != pending["checkpoint"]):
                            continue
                        if (pending["operation"] in ("checkpoint.put", "checkpoint.published") and
                                (not isinstance(reply.get("result"), dict) or
                                 reply["result"].get("durable") is not True)):
                            continue
                        result = reply.get("result")
                        if isinstance(result, dict) and "retained" in result:
                            if not isinstance(result["retained"], list):
                                continue
                            for retained in result["retained"]:
                                checkpoint_identity(retained, service_id)
                        if pending["operation"].startswith("checkpoint.chunk."):
                            if checkpoint is not None or not isinstance(result, dict):
                                continue
                            expected_chunk = pending.get("chunk")
                            if pending["operation"] == "checkpoint.chunk.put":
                                if not durable_receipt(result, expected_chunk["digest"], expected_chunk["bytes"]):
                                    continue
                            elif pending["operation"] == "checkpoint.chunk.put_many":
                                expected = pending["expected_blocks"]
                                receipts = result.get("receipts")
                                if (not isinstance(receipts, list) or len(receipts) != len(expected)
                                        or not all(durable_receipt(ack, key, size)
                                                   for ack, (key, size) in zip(receipts, expected))):
                                    continue
                            elif pending["operation"] == "checkpoint.chunk.get_many":
                                result["blocks"] = await asyncio.to_thread(read_result, result.get("blocks"),
                                    pending["expected_blocks"], pending["receipt_ranges"])
                            elif pending["operation"] == "checkpoint.chunk.get":
                                actual_chunk = chunk_payload(result, data=True)
                                if (type(result.get("bytes")) is not int or
                                        actual_chunk["digest"] != expected_chunk["digest"] or
                                        result.get("bytes") != actual_chunk["bytes"]):
                                    continue
                            else:
                                missing = chunk_keys(result.get("missing"))
                                if not set(missing).issubset(pending["digests"]):
                                    continue
                    pending["future"].set_result(reply)
                except (ValueError, TypeError):
                    continue
        except (ValueError, TypeError, asyncio.TimeoutError, ConnectionError):
            await socket.close(code=1008, message=b"Invalid checkpoint helper registration")
        finally:
            if link is not None:
                slot = (worker_id, link["service_id"])
                if self.links.get(slot) is link:
                    self.links.pop(slot, None)
                    self.membership_changed(link["service_id"])
                for pending in list(self.pending.get(link["service_id"], {}).values()):
                    if pending["link"] is link and not pending["future"].done():
                        pending["future"].set_exception(ConnectionError("Checkpoint helper disconnected"))
        return socket

    async def rpc(self, worker, operation, service_id, *, binding=None, checkpoint=None,
                  chunk=None, digests=None, blocks=None, read_options=None, receipt_ranges=None):
        key = worker_identity(worker)
        link = self.links.get((key[0], service_id))
        if not link or link["key"] != key or not self._current(key, link, service_id):
            raise web.HTTPServiceUnavailable(text="Current checkpoint helper unavailable")
        limit = self.coordinator.services[service_id]["manifest"].get("pending_limit", self.limit)
        if len(self.pending.get(service_id, {})) >= limit:
            raise web.HTTPTooManyRequests(headers={"Retry-After": "1"})
        epoch = self.coordinator.boot_epoch
        identity = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        expected = checkpoint_identity(checkpoint, service_id) if checkpoint is not None else None
        requests = self.pending.setdefault(service_id, {})
        requests[identity] = dict(link=link, future=future, boot_epoch=epoch,
            binding=binding, checkpoint=expected, operation=operation, service_id=service_id,
            chunk=chunk, digests=digests, receipt_ranges=receipt_ranges,
            expected_blocks=[(item["digest"], item["bytes"]) for item in blocks] if blocks else None)
        try:
            message = dict(type=operation, id=identity,
                worker_id=key[0], worker_incarnation=key[1], boot_epoch=epoch,
                service_id=service_id, binding=binding, checkpoint=checkpoint,
                chunk=chunk, digests=digests)
            if read_options:
                message.update(read_options)
            if blocks is None:
                await link["socket"].send_json(message)
            else:
                message["blocks"] = blocks
                encoded = await asyncio.to_thread(json.dumps, message)
                if (not self._current(key, link, service_id)
                        or not self.coordinator.validate_preparation(binding)["valid"]):
                    raise web.HTTPConflict(text="Checkpoint placement changed before transfer")
                await link["socket"].send_str(encoded)
            reply = await asyncio.wait_for(future, self.timeout)
            if (epoch != self.coordinator.boot_epoch or not self._current(key, link, service_id) or
                    (binding is not None and
                     not self.coordinator.validate_preparation(binding)["valid"])):
                raise web.HTTPServiceUnavailable(text="Checkpoint placement changed during request")
            return reply
        except (asyncio.TimeoutError, ConnectionError, RuntimeError):
            raise web.HTTPServiceUnavailable(text="Checkpoint helper unavailable")
        finally:
            requests.pop(identity, None)
            if not requests:
                self.pending.pop(service_id, None)

    async def request(self, request):
        authorize_coordinator(request, self.coordinator)
        try:
            operation = request.match_info["operation"]
            if operation in ("chunk-put-many", "chunk-get-many"):
                raw = await request.clone(client_max_size=2 * BATCH_BYTES).read()
                body = await asyncio.to_thread(json.loads, raw)
            else:
                body = await request.json()
            if not isinstance(body, dict):
                raise ValueError("JSON object required")
            if operation == "replicate":
                binding = body.get("binding")
                if not self.coordinator.validate_preparation(binding)["valid"]:
                    raise web.HTTPConflict(text="Current complete preparation grant required")
                service_id = binding["service_id"]
                checkpoint = body.get("checkpoint")
                identity = checkpoint_identity(checkpoint, service_id)
                compact = "witness_reference" in body
                archive = None
                if "catchup_reference" in body and not compact:
                    raise ValueError("Archived catch-up requires a compact witness reference")
                package = checkpoint.get("package")
                targets = body.get("targets")
                if not isinstance(targets, list):
                    raise ValueError("targets must list exact eligible standby identities")
                if body.get("local_durable") is not True:
                    raise ValueError("Current owner local fsync acknowledgement required")
                if compact:
                    reference = body["witness_reference"]
                    if (targets or set(checkpoint) != set(identity) or not isinstance(reference, dict)
                            or set(reference) != {"scope_digest", "previous_digest"}):
                        raise ValueError("Owner-only publication requires an exact witness reference and no replicas")
                    chunk_digest(reference["scope_digest"])
                    if reference["previous_digest"] != "":
                        chunk_digest(reference["previous_digest"])
                    if "catchup_reference" in body:
                        archive = self._archived_admission(binding, identity, reference, body["catchup_reference"])
                    else:
                        self._require_owner_only(binding)
                elif not isinstance(package, dict):
                    raise ValueError("Signed scoped checkpoint package required")
                self._check_head(identity)
                keys = [worker_identity(target) for target in targets]
                if (len(set(keys)) != len(keys) or
                        any(key[0] == binding["worker_id"] for key in keys)):
                    raise ValueError("Replica targets must be distinct standby workers")
                replies = await asyncio.gather(*(self.rpc(target, "checkpoint.put", service_id,
                    binding=binding, checkpoint=checkpoint) for target in targets))
                if not self.coordinator.validate_preparation(binding)["valid"]:
                    raise web.HTTPConflict(text="Checkpoint grant changed")
                self._check_head(identity)
                acknowledgements = []
                for target, reply in zip(targets, replies):
                    if reply["status"] != 200:
                        return web.json_response({"error": "Replica rejected checkpoint"},
                                                 status=reply["status"])
                    acknowledgements.append(dict(target, checkpoint=identity, durable=True))
                if self.durable_witness:
                    try:
                        if compact:
                            if archive:
                                self._recheck_archived(archive)
                            else:
                                self._require_owner_only(binding)
                            await self.durable_witness.commit_reference(
                                dict(identity, scope_digest=reference["scope_digest"]),
                                reference["previous_digest"])
                        else:
                            await self.durable_witness.commit(package)
                    except (WitnessError, asyncio.TimeoutError, OSError):
                        raise web.HTTPServiceUnavailable(text="Durable checkpoint witness unavailable")
                    if self.coordinator.preparation_binding(binding, self.coordinator.clock()) is None:
                        raise web.HTTPConflict(text="Checkpoint grant changed during durable publication")
                if archive:
                    anchor = self.durable_witness.head(service_id)
                    if (not anchor or checkpoint_identity(anchor, service_id) != identity
                            or anchor.get("scope_digest") != reference["scope_digest"]):
                        raise web.HTTPConflict(text="Archived checkpoint witness changed during publication")
                    self._recheck_archived(archive)
                # The witness may have advanced to a head with no in-memory binding.
                # Reconcile only after publishing its exact same-grant binding in
                # this event-loop turn, with no intervening await.
                self.head(service_id)
                previous = self.heads.get(service_id)
                self.heads[service_id] = dict(identity, binding=dict(binding),
                                              boot_epoch=self.coordinator.boot_epoch)
                if self.durable_witness and not self.coordinator.validate_preparation(binding)["valid"]:
                    if previous is None:
                        self.heads.pop(service_id, None)
                    else:
                        self.heads[service_id] = previous
                    raise web.HTTPConflict(text="Checkpoint grant changed during durable publication")
                if archive:
                    self.archived_references[service_id] = archive
                else:
                    if compact:
                        self._require_owner_only(binding)
                    self.archived_references.pop(service_id, None)
                for target in targets:
                    link = self.links.get((target["worker_id"], service_id))
                    if link and link["key"] == worker_identity(target):
                        link["retained_head"] = identity
                self.offer_catchup(self.catchup_head(service_id))
                state = (package or {}).get("payload", {}).get("state", {})
                for target in targets:
                    link = self.links.get((target["worker_id"], service_id))
                    if state.get("format") == "biomerte-controller-state/1" or (
                            isinstance(state.get("records"), list) and link and link.get("scoped_checkpoint_gc")):
                        # Old scoped replicas can have a large backlog. Only
                        # notify receivers that support bounded reclamation.
                        self.collect_after_publication(target, binding, identity)
                return web.json_response(dict(protocol=PROTOCOL, binding=binding,
                    checkpoint=identity, head=self.heads[service_id], acknowledgements=acknowledgements,
                    owner_only_witness_reference=self.durable_witness is not None,
                    archived_catchup_reference=self.durable_witness is not None),
                    headers={"Cache-Control": "no-store"})
            service_id = body.get("service_id")
            if not isinstance(service_id, str) or not service_id:
                raise ValueError("service_id is required")
            if service_id not in self.coordinator.services:
                raise web.HTTPNotFound()
            if operation in ("chunk-put", "chunk-get", "chunk-missing", "chunk-put-many", "chunk-get-many"):
                binding = body.get("binding")
                if (not isinstance(binding, dict) or binding.get("service_id") != service_id or
                        not self.coordinator.validate_preparation(binding)["valid"]):
                    raise web.HTTPConflict(text="Current complete preparation grant required")
                chunk, digests, blocks = None, None, None
                options, ranges = None, None
                if operation == "chunk-put-many":
                    blocks = await asyncio.to_thread(chunk_batch, body.get("blocks"))
                elif operation == "chunk-get-many":
                    sizes = block_descriptors(body.get("blocks"))
                    blocks = [dict(digest=key, bytes=size) for key, size in sizes.items()]
                    if body.get("offered_checkpoint") is not None or body.get("receipt_basis") is not None:
                        options, ranges = await asyncio.to_thread(receipt_read, body, binding)
                elif operation == "chunk-missing":
                    digests = chunk_keys(body.get("digests"))
                else:
                    chunk = chunk_payload(body.get("chunk"), data=operation == "chunk-put")
                wire_op = ("checkpoint.chunk." + operation.split("-")[1] + "_many" if blocks is not None
                           else "checkpoint." + operation.replace("-", "."))
                reply = await self.rpc(body.get("worker"), wire_op, service_id,
                    binding=binding, chunk=chunk, digests=digests, blocks=blocks,
                    read_options=options, receipt_ranges=ranges)
                return web.json_response(reply, status=reply["status"],
                                         headers={"Cache-Control": "no-store"})
            if operation == "get":
                identity = checkpoint_identity(body.get("checkpoint"), service_id)
                worker = body.get("worker")
                current = body.get("binding")
                if "binding" in body and (not isinstance(current, dict) or current.get("service_id") != service_id
                        or worker_identity(worker) != (current.get("worker_id"), current.get("worker_incarnation"))
                        or not self.coordinator.validate_preparation(current)["valid"]):
                    raise web.HTTPConflict(text="Checkpoint transfer requires the current owner grant")
                options = dict(checkpoint=identity, binding=current)
                if current and body.get("receipt_copy_v1") is True:
                    options["read_options"] = {"receipt_copy_v1": True}
                reply = await self.rpc(worker, "checkpoint.get", service_id, **options)
                return web.json_response(reply, status=reply["status"],
                                         headers={"Cache-Control": "no-store"})
            workers = body.get("workers")
            if not isinstance(workers, list):
                raise ValueError("workers must be a list of exact supervisor identities")
            if not workers:
                workers = [dict(worker_id=link["key"][0], worker_incarnation=link["key"][1])
                    for link in self.links.values()
                    if self._current(link["key"], link, service_id)]
            if len({worker_identity(worker) for worker in workers}) != len(workers):
                raise ValueError("Duplicate checkpoint helper")
            epoch = self.coordinator.boot_epoch
            catchup = self.catchup_head(service_id)
            def describe(worker):
                link = self.links.get((worker["worker_id"], service_id))
                value = dict(worker)
                if link and link["key"] == worker_identity(worker) and self._current(link["key"], link, service_id):
                    if link.get("checkpoint_lan"):
                        value["checkpoint_lan"] = link["checkpoint_lan"]
                    if self.needs_catchup(link, catchup):
                        value["catching_up"] = True
                        base = link.get("push_base")
                        if base and link.get("offered_binding") == catchup["binding"]:
                            value.update(eligible_for_push=True, push_base=base)
                return value
            if body.get("membership_only") is True:
                if body.get("workers") != []:
                    raise ValueError("Membership discovery enumerates current helper links")
                return web.json_response(dict(protocol=PROTOCOL, boot_epoch=epoch,
                    service_id=service_id, membership_only=True, workers=[describe(w) for w in workers]),
                    headers={"Cache-Control": "no-store"})
            replies = await asyncio.gather(*(self.rpc(worker, "checkpoint.status", service_id)
                for worker in workers), return_exceptions=True)
            if epoch != self.coordinator.boot_epoch:
                raise web.HTTPServiceUnavailable(text="Coordinator restarted")
            values = []
            for worker, reply in zip(workers, replies):
                worker = describe(worker)
                if isinstance(reply, BaseException):
                    values.append(dict(worker, status=503))
                else:
                    values.append(dict(worker, status=reply["status"],
                        checkpoint=reply.get("checkpoint"), result=reply.get("result")))
            return web.json_response(dict(protocol=PROTOCOL, boot_epoch=epoch,
                service_id=service_id, head=self.head(service_id), workers=values), headers={"Cache-Control": "no-store"})
        except (ValueError, TypeError, KeyError) as error:
            raise web.HTTPBadRequest(text=str(error))

    def collect_after_publication(self, target, binding, identity):
        """One notification in flight and one latest root per connected replica.

        Local pruning only follows a durable witness commit. Its latency should
        never extend that commit's RPC. A later root also retires older roots.
        """
        service = identity["service_id"]
        key = (target["worker_id"], service)
        link = self.links.get(key)
        if not link or not self._current(worker_identity(target), link, service):
            return
        prior = self.collections.get(key)
        if prior is not None:
            prior["latest"] = (link, target, binding, identity)
            return

        work = {"latest": (link, target, binding, identity)}
        self.collections[key] = work

        async def collect():
            try:
                while work["latest"] is not None:
                    current, worker, grant, root = work["latest"]
                    work["latest"] = None
                    head = self.head(service)
                    if (self.links.get(key) is not current or not head
                            or head["digest"] != root["digest"]
                            or not self.coordinator.validate_preparation(grant)["valid"]):
                        continue
                    try:
                        await self.rpc(worker, "checkpoint.published", service,
                                       binding=grant, checkpoint=root)
                    except (web.HTTPException, ConnectionError, RuntimeError):
                        pass  # A later published head retries cleanup.
            finally:
                self.collections.pop(key, None)

        work["task"] = asyncio.create_task(collect())

    async def close(self):
        tasks = [job["task"] for job in self.collections.values()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*(link["socket"].close(code=1001, message=b"Gateway stopped")
                               for link in list(self.links.values())), return_exceptions=True)
        await asyncio.gather(*list(self.closing), return_exceptions=True)

    def mount(self, app):
        app.router.add_get("/service-worker/{worker_id}/connect", self.connect)
        app.router.add_post("/api/service-checkpoints/{operation:replicate|get|status|chunk-get-many|chunk-put-many|chunk-put|chunk-get|chunk-missing}", self.request)

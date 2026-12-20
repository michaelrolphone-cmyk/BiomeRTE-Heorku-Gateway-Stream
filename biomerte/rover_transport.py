"""Bounded reverse ingress for a Mac-owned Rover service.

Each live lane uses its own outbound connection. The control link carries only
attachment notices and bounded HTTP requests; no video crosses that link.
"""
import asyncio
from collections import deque
import contextlib
import hashlib
import hmac
import json
import re
import uuid
from time import monotonic
from urllib.parse import urlsplit
from aiohttp import web, ClientSession, WSMsgType, ClientError


VISION_FRESHNESS_SECONDS = .5
LIVE_HEARTBEAT_SECONDS = 15


def derived(secret, purpose):
    return hmac.new(secret.encode(), purpose.encode(), hashlib.sha256).hexdigest()


def local_router(value):
    if value is None:
        return None
    parsed = urlsplit(value)
    if (parsed.scheme != 'ws' or parsed.hostname not in ('127.0.0.1', '::1', 'localhost')
        or parsed.username or parsed.password or parsed.path not in ('', '/')
        or parsed.query or parsed.fragment):
        raise ValueError('Native router must be a loopback WebSocket listener')
    return value.rstrip('/')


def _vision_observation(message):
    if message.type != WSMsgType.BINARY:
        return None
    wire = message.data
    if len(wire) < 5:
        return None
    end = 4 + int.from_bytes(wire[:4], "big")
    if not 4 < end <= len(wire):
        return None
    try:
        header = json.loads(wire[4:end])
    except (ValueError, UnicodeError, RecursionError):
        return None
    if not isinstance(header, dict):
        return None
    camera = header.get("camera_id")
    if camera not in ("front", "rear") or not isinstance(header.get("frame_id"), str) or not header["frame_id"]:
        return None
    kind = header.get("type")
    if kind == "frame" and end < len(wire):
        return (camera, kind), header.get("processed_monotonic")
    if (kind in ("sensor_tick", "telemetry") and end == len(wire)
            and header.get("sensor_tick") is True and header.get("image_available") is not True):
        return (camera, "sensor_tick"), header.get("processed_monotonic")
    return None


class _VisionObservations:
    """Schedule a consecutive group of observations in their original wire order."""

    def __init__(self):
        self.latest = {}
        self.before = {}
        self.served = {}
        self.serial = 0
        self.sent_through = 0

    def put(self, key, message, processed):
        self.serial += 1
        received = monotonic()
        stamp = processed if type(processed) in (int, float) and 0 <= processed <= received else received
        # The four possible feed keys bound both dictionaries. Keep the last
        # observation of each feed just before this feed's current record.
        self.before[key] = self.latest.copy()
        self.latest[key] = self.serial, message, stamp

    def take(self):
        # No other feed's last remaining observation may be skipped. Among
        # records that can legally precede that boundary, let a waiting feed
        # go before a feed which already had a later write opportunity.
        boundary = min(self.latest, key=lambda key: self.latest[key][0])
        chosen = boundary
        serial, value, _ = self.latest[boundary]
        fresh_since = monotonic() - VISION_FRESHNESS_SECONDS
        for key, (prior_serial, prior_value, stamp) in self.before[boundary].items():
            if (key in self.latest and prior_serial > self.sent_through and stamp >= fresh_since
                    and self.served.get(key, 0) < self.served.get(chosen, 0)):
                chosen, serial, value = key, prior_serial, prior_value
        self.sent_through = self.served[chosen] = serial
        if self.latest[chosen][0] == serial:
            del self.latest[chosen]
            del self.before[chosen]
        return value


def _offer_vision(pending, message, observation, *, same_clock=False, new_group=False):
    """Append without blocking, coalescing known observations between reliable records."""
    if (observation is None or new_group or not pending
            or not isinstance(pending[-1], _VisionObservations)):
        if len(pending) >= 8:
            return False
        if observation is None:
            pending.append(message)
            return True
        pending.append(_VisionObservations())
    key, processed = observation
    pending[-1].put(key, message, processed if same_clock else None)
    return True


class _VisionRelayBuffer:
    """Coalesce live observations between ordered records without splitting a message."""

    def __init__(self):
        self.pending = deque()
        self.changed = asyncio.Condition()
        self.error = None

    async def collect(self, local, *, same_clock=True):
        try:
            while True:
                message = await local.receive()
                observation = _vision_observation(message)
                async with self.changed:
                    while not _offer_vision(self.pending, message, observation, same_clock=same_clock):
                        await self.changed.wait()
                    self.changed.notify_all()
                if message.type in (WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.ERROR):
                    return
        except Exception as exc:
            async with self.changed:
                self.error = exc
                self.changed.notify_all()

    async def receive(self):
        async with self.changed:
            await self.changed.wait_for(lambda: self.pending or self.error is not None)
            if not self.pending:
                raise self.error
            group = self.pending[0]
            if isinstance(group, _VisionObservations):
                message = group.take()
                if not group.latest:
                    self.pending.popleft()
            else:
                message = self.pending.popleft()
            self.changed.notify_all()
            return message


async def copy_socket(source, target, receive=None):
    read = receive or source.receive
    while True:
        message = await read()
        if message.type == WSMsgType.BINARY:
            await target.send_bytes(message.data)
        elif message.type == WSMsgType.TEXT:
            await target.send_str(message.data)
        elif message.type == WSMsgType.CLOSE:
            code = message.data or 1000
            #1005/1006/1015 are local observations and cannot be sent on wire.
            if code in (1005, 1006, 1015):
                code = 1011
            await target.close(code=code, message=(message.extra or '').encode())
            return
        elif message.type == WSMsgType.CLOSED:
            code = source.close_code or 1000
            await target.close(code=1011 if code in (1005,1006,1015) else code)
            return
        elif message.type == WSMsgType.ERROR:
            raise source.exception() or ConnectionError('Socket failed')


class _MissingPublicReceipt(Exception):
    pass


async def splice(first, second, receive_first=None, receive_second=None):
    public_close = {}
    tasks = [asyncio.create_task(copy_socket(first, second, receive_first)),
             asyncio.create_task(copy_socket(second, first, receive_second))]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    except _MissingPublicReceipt:
        public_close = {'code': 1013, 'message': b'Vision receiver stalled; reconnect'}
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if public_close:
            await asyncio.gather(first.close(), second.close(**public_close))
        else:
            await first.close()
            await second.close()


class _PublicVision:
    """Bound observations admitted to each public TCP connection until receipt."""

    # Mark each writer-sized batch. Two batches can be in flight so a fast
    # peer can keep reading one while confirming the preceding batch.
    batch_bytes = 65536
    receipt_timeout = 2 * LIVE_HEARTBEAT_SECONDS

    def __init__(self, client):
        self.client = client
        # Compressed peers carry more application bytes within one network
        # round trip. Four ordinary 64 KiB records can advance between receipts.
        self.receipt_batch = self.batch_bytes * (2 if client.compress else 1)
        self.sent = self.marked = self.confirmed = 0
        self.marks = {}
        self.credit = asyncio.Event()

    async def read_client(self):
        while True:
            message = await self.client.receive()
            if message.type == WSMsgType.PING:
                await self.client.pong(message.data)
            elif message.type == WSMsgType.PONG:
                offset = self.marks.get(bytes(message.data))
                if offset is not None:
                    # A peer may answer only the most recent outstanding ping.
                    self.confirmed = offset
                    self.marks = {key: end for key, end in self.marks.items() if end > offset}
                    self.credit.set()
            else:
                return message

    async def relay(self, upstream, *, buffered=False):
        pending = upstream if buffered else _VisionRelayBuffer()
        # The upstream processed timestamps belong to the Mac's monotonic clock.
        collector = None if buffered else asyncio.create_task(pending.collect(upstream, same_clock=False))
        try:
            async def next_message():
                # copy_socket finished writing the previous message. Place the
                # marker after those bytes on that same ordered connection.
                if self.sent - self.marked >= self.receipt_batch:
                    token = uuid.uuid4().bytes
                    self.marks[token] = self.marked = self.sent
                    await self.client.ping(token)
                if self.sent - self.confirmed >= 2 * self.receipt_batch:
                    # A chatty peer that never confirms delivery cannot hold
                    # its provider lane indefinitely. Client PING/TEXT do not
                    # grant send credit or extend this deadline.
                    try:
                        async with asyncio.timeout(self.receipt_timeout):
                            while self.sent - self.confirmed >= 2 * self.receipt_batch:
                                self.credit.clear()
                                await self.credit.wait()
                    except TimeoutError:
                        raise _MissingPublicReceipt from None
                # Select only after capacity returns: a newer sample may have
                # arrived during the wait. A complete message is indivisible.
                message = await pending.receive()
                if message.type == WSMsgType.BINARY:
                    self.sent += len(message.data)
                elif message.type == WSMsgType.TEXT:
                    self.sent += len(message.data.encode('utf-8'))
                return message

            await splice(upstream, self.client, next_message, self.read_client)
        finally:
            if collector is not None:
                collector.cancel()
                await asyncio.gather(collector, return_exceptions=True)


class Ingress:
    body_limit = 0
    disconnected = 'Rover service disconnected'

    @staticmethod
    def response_headers(metadata):
        return {'Content-Type':'application/json', 'Cache-Control':'no-store'}

    def __init__(self, secret, limit=32):
        self.key = derived(secret, 'rover-link')
        self.site_token = derived(secret, 'rover-site')
        self.link = None
        self.capabilities = set()
        self.pending = {}
        self.lanes = {}
        self.active = set()
        self.limit = limit
        self.site_vision = None
        self.vision_viewers = set()
        self.vision_lanes = set()

    def full(self):
        # Count every authorized viewer even after its temporary origin closes.
        shared_without_lane = max(0, len(self.vision_viewers) - len(self.vision_lanes))
        return len(self.pending) + len(self.lanes) + shared_without_lane >= self.limit

    def authenticate(self, request, token, prefix):
        if not hmac.compare_digest(request.headers.get('Authorization', ''), prefix + token):
            raise web.HTTPUnauthorized()

    async def bridge(self, request):
        self.authenticate(request, self.key, 'Bridge ')
        if self.link is not None:
            raise web.HTTPConflict(text='Rover bridge already connected')
        socket = web.WebSocketResponse(heartbeat=15, max_msg_size=0)
        await socket.prepare(request)
        self.link = socket
        self.capabilities = set(request.headers.get('X-Bridge-Capabilities', '').split(','))
        try:
            async for message in socket:
                if message.type != WSMsgType.TEXT:
                    continue
                value = json.loads(message.data)
                future = self.pending.get(value.get('id'))
                if future and not future.done():
                    future.set_result(value)
        finally:
            self.link = None
            self.capabilities.clear()
            for future in list(self.pending.values()) + list(self.lanes.values()):
                if not future.done():
                    future.set_exception(ConnectionError('Rover bridge disconnected'))
            # Dropping the control TCP connection may cancel this HTTP handler
            # during cleanup. Its old-generation sockets must still be closed.
            retiring = [s.close(code=1011, message=b'Rover bridge lost') for s in list(self.active)]
            await asyncio.shield(asyncio.gather(*retiring, return_exceptions=True))
        return socket

    async def data(self, request):
        self.authenticate(request, self.key, 'Bridge ')
        future = self.lanes.get(request.match_info['id'])
        if future is None or future.done():
            raise web.HTTPNotFound()
        socket = web.WebSocketResponse(heartbeat=15, max_msg_size=0,
                                       writer_limit=65536)
        await socket.prepare(request)
        if future.done() or self.lanes.get(request.match_info['id']) is not future:
            await socket.close(code=1008, message=b'Rover opener already gone')
            return socket
        finished = asyncio.get_running_loop().create_future()
        future.set_result((socket, finished))
        try:
            await finished
        finally:
            await socket.close()
        return socket

    async def public(self, request):
        self.authenticate(request, self.site_token, 'Bearer ')
        path = request.path
        if path not in ('/api/state', '/api/controls', '/api/map/snapshot', '/api/local-map', '/api/video',
                        '/api/live/vision', '/api/live/map', '/api/live/control',
                        '/api/live/spider', '/api/live/spider-control'):
            raise web.HTTPNotFound()
        return await self.forward_http(request)

    async def forward_http(self, request):
        path = request.path
        if self.link is None or self.link.closed:
            raise web.HTTPServiceUnavailable(text=self.disconnected)
        if self.full():
            raise web.HTTPTooManyRequests()
        identity = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        if path.startswith('/api/live/'):
            if request.headers.get('Upgrade', '').lower() != 'websocket':
                raise web.HTTPBadRequest()
            return await self.live(request, {'type':'open','path':path}, 4096)
        if request.method not in ('GET', 'POST'):
            raise web.HTTPMethodNotAllowed(request.method, ('GET', 'POST'))
        # Authenticated requests are not subject to an application byte quota.
        body = await request.clone(client_max_size=self.body_limit).read()
        link = self.link
        if link is None or link.closed:
            raise web.HTTPServiceUnavailable()
        self.lanes[identity] = future
        finished = None
        upstream = None
        try:
            await link.send_json({'type':'request', 'id':identity, 'path':path,
                                      'method':request.method, 'body':body.decode()})
            upstream, finished = await asyncio.wait_for(future, 15)
            metadata = await upstream.receive_json(timeout=15)
            response = web.StreamResponse(status=metadata['status'],
                                          headers=self.response_headers(metadata))
            await response.prepare(request)
            async for message in upstream:
                if message.type == WSMsgType.BINARY:
                    await response.write(message.data)
                elif message.type == WSMsgType.TEXT and message.data == 'end':
                    await response.write_eof()
                    return response
                else:
                    raise ConnectionError('Incomplete Rover HTTP response')
            raise ConnectionError('Truncated Rover HTTP response')
        finally:
            self.lanes.pop(identity, None)
            if finished is not None and not finished.done():
                finished.set_result(None)
            if upstream is not None:
                await upstream.close()
            if self.link is link and not link.closed:
                await link.send_json({'type':'cancel', 'id':identity})

    async def native(self, request):
        authorization = request.headers.get('Authorization', '')
        if not re.fullmatch(r'Stream [A-Za-z0-9_-]{1,22000}\.[a-f0-9]{64}', authorization):
            raise web.HTTPUnauthorized()
        if 'native_router' not in self.capabilities:
            raise web.HTTPServiceUnavailable(text='Native session owner disconnected')
        return await self.live(request, {'type':'native_open','path':request.path,
                                        'authorization':authorization}, 0)

    @contextlib.asynccontextmanager
    async def open_live_lane(self, link, notice, *, shared=False):
        lane_id = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        self.lanes[lane_id] = future
        if shared:
            self.vision_lanes.add(lane_id)
        upstream = finished = None
        try:
            await link.send_json({**notice, 'id': lane_id})
            upstream, finished = await asyncio.wait_for(future, 10)
            self.active.add(upstream)
            yield upstream
        finally:
            self.lanes.pop(lane_id, None)
            self.vision_lanes.discard(lane_id)
            # Cancellation may win immediately after /rover/data resolved the
            # future but before the awaiting origin reader resumed.
            if upstream is None and future.done() and not future.cancelled():
                if future.exception() is None:
                    upstream, finished = future.result()
            if finished is not None and not finished.done():
                finished.set_result(None)
            if upstream is not None:
                self.active.discard(upstream)
                await upstream.close()
            if self.link is link and not link.closed:
                await link.send_json({'type': 'cancel', 'id': lane_id})

    async def live(self, request, notice, maximum):
        if request.headers.get('Upgrade', '').lower() != 'websocket':
            raise web.HTTPBadRequest()
        if self.link is None or self.link.closed:
            raise web.HTTPServiceUnavailable()
        if self.full():
            raise web.HTTPTooManyRequests()
        if (notice['type'] == 'open' and notice['path'] == '/api/live/vision'
                and 'shared_site_vision_v1' in self.capabilities):
            from .shared_site_vision import SharedSiteVision
            if self.site_vision is None or self.site_vision.bridge is not self.link or self.site_vision.ended:
                self.site_vision = SharedSiteVision(self, self.link)
            return await self.site_vision.serve(request, maximum)
        async with self.open_live_lane(self.link, notice) as upstream:
            vision = notice['type'] == 'open' and notice['path'] == '/api/live/vision'
            socket = web.WebSocketResponse(heartbeat=LIVE_HEARTBEAT_SECONDS, autoping=not vision,
                                           max_msg_size=maximum, writer_limit=65536)
            await socket.prepare(request)
            self.active.add(socket)
            try:
                if vision:
                    await _PublicVision(socket).relay(upstream)
                else:
                    await splice(upstream, socket)
            finally:
                self.active.discard(socket)
            return socket

    async def inspect(self, authority, session):
        if self.link is None or self.link.closed:
            raise ConnectionError('Authority bridge disconnected')
        if self.full():
            raise ConnectionError('Authority bridge busy')
        identity=uuid.uuid4().hex
        future=asyncio.get_running_loop().create_future()
        self.pending[identity]=future
        try:
            await self.link.send_json({'type':'inspect','id':identity,
                                      'authority':authority,'session':session})
            value=await asyncio.wait_for(future,5)
            if value.get('status')!=200:
                raise ConnectionError('Authority rejected stream inspection')
            return value['grant']
        finally:
            self.pending.pop(identity,None)

    def mount(self, app):
        app.router.add_get('/rover/bridge', self.bridge)
        app.router.add_get('/rover/data/{id}', self.data)
        app.router.add_route('*', '/api/{tail:.*}', self.public)


class Outbound:
    bridge_path = '/rover/bridge'
    operations = ('open', 'request', 'inspect', 'native_open')

    def __init__(self, public, local, secret, native_router=None, *, shared_site_vision=False):
        self.public = public.rstrip('/')
        self.local = local.rstrip('/')
        self.headers = {'Authorization':'Bridge ' + derived(secret, 'rover-link')}
        self.site_headers = {'Authorization':'Bearer ' + derived(secret, 'rover-site')}
        self.tasks = {}
        self.inspect_token = derived(secret,'router-inspect')
        self.native_router = local_router(native_router)
        capabilities = ['native_router', 'owner_inspect'] if self.native_router else []
        if shared_site_vision:
            capabilities.append('shared_site_vision_v1')
        if capabilities:
            self.headers['X-Bridge-Capabilities'] = ','.join(capabilities)

    async def open_native(self, session, value):
        if not self.native_router or not re.fullmatch(r'/[a-f0-9]{32}/[a-z_]+', value['path']):
            raise ValueError('Invalid native stream path')
        async with session.ws_connect(self.native_router + value['path'],
            headers={'Authorization':value['authorization']}, heartbeat=15,
            max_msg_size=0) as local:
            async with session.ws_connect(self.public + '/rover/data/' + value['id'],
                headers=self.headers, heartbeat=15, max_msg_size=0) as remote:
                await splice(local, remote)

    async def open(self, session, identity, path):
        async with session.ws_connect(self.local + path, headers=self.site_headers,
                                      heartbeat=15, max_msg_size=0) as local:
            pending = _VisionRelayBuffer() if path == "/api/live/vision" else None
            collector = asyncio.create_task(pending.collect(local)) if pending is not None else None
            try:
                # Negotiate compression for the large JSON headers and world
                # bootstrap on the WAN link. Peers may decline the extension.
                async with session.ws_connect(self.public + '/rover/data/' + identity,
                                              headers=self.headers, heartbeat=15,
                                              max_msg_size=0,
                                              compress=15 if path == '/api/live/vision' else 0) as remote:
                    await splice(local, remote, pending.receive if pending is not None else None)
            finally:
                if collector is not None:
                    collector.cancel()
                    await asyncio.gather(collector, return_exceptions=True)

    async def request(self, session, link, value):
        # Every HTTP response gets its own bounded, backpressured connection.
        # Snapshots never share the attachment/control link or one giant frame.
        async with session.ws_connect(self.public + '/rover/data/' + value['id'],
            headers=self.headers, heartbeat=15, max_msg_size=65536) as remote:
            try:
                async with session.request(value['method'], self.local + value['path'],
                    data=value['body'].encode(), headers={**self.site_headers,
                    'Content-Type':'application/json'}, allow_redirects=False) as response:
                    await remote.send_json({'status':response.status})
                    async for chunk in response.content.iter_chunked(65536):
                        await remote.send_bytes(chunk)
                    await remote.send_str('end')
            except Exception:
                # A failed partial response closes, rather than masquerading as
                # complete JSON or replaying the native request.
                await remote.close(code=1011, message=b'Local HTTP response failed')
                raise

    async def inspect(self, session, link, value):
        reply={'id':value['id'],'status':503}
        try:
            async with session.post(self.local+'/internal/stream/inspect',
                json={'authority':value['authority'],'session':value['session']},
                headers={**self.site_headers,'X-Router-Inspect':self.inspect_token}) as response:
                body=bytearray()
                async for chunk in response.content.iter_chunked(4096):
                    body.extend(chunk)
                    if len(body)>16384:raise ValueError('Invalid authority reply size')
                reply['status']=response.status
                if response.status==200:reply['grant']=json.loads(body)
        except Exception:
            pass
        await link.send_json(reply)

    async def run(self):
        async with ClientSession() as session:
            while True:
                try:
                    async with session.ws_connect(self.public + self.bridge_path,
                        headers=self.headers, heartbeat=15, max_msg_size=0) as link:
                        async for message in link:
                            if message.type != WSMsgType.TEXT:
                                continue
                            value = json.loads(message.data)
                            identity = value['id']
                            if value['type'] == 'cancel':
                                task = self.tasks.pop(identity, None)
                                if task:
                                    task.cancel()
                            elif value['type'] in self.operations:
                                if len(self.tasks) >= 32 or identity in self.tasks:
                                    continue
                                coroutine = (self.open_native(session, value)
                                    if value['type']=='native_open' else self.open(session, identity, value['path'])
                                    if value['type']=='open' else self.inspect(session,link,value)
                                    if value['type']=='inspect' else self.request(session, link, value))
                                task = asyncio.create_task(coroutine)
                                self.tasks[identity] = task
                                def done(task, identity=identity):
                                    self.tasks.pop(identity, None)
                                    if not task.cancelled():
                                        task.exception()
                                task.add_done_callback(done)
                except (ClientError, ConnectionError, OSError, asyncio.TimeoutError):
                    pass
                finally:
                    tasks = list(self.tasks.values())
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    self.tasks.clear()
                await asyncio.sleep(1)



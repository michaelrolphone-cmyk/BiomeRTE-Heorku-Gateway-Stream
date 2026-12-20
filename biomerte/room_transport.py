"""The Room uses the gateway's existing reverse HTTP transport with isolated keys."""
import json

from aiohttp import web
from .rover_transport import Ingress, Outbound, derived

HEADERS = ('Content-Type', 'Content-Security-Policy', 'X-Observer',
           'X-Observer-Pose', 'X-View')


class RoomIngress(Ingress):
    body_limit = 100000
    disconnected = 'Room service disconnected'

    def __init__(self, secret):
        super().__init__(secret)
        self.key = derived(secret, 'room-link')
        self.site_token = derived(secret, 'room-site')

    @staticmethod
    def response_headers(metadata):
        headers = metadata.get('headers', {})
        return {'Cache-Control': 'no-store',
                **{k: headers[k] for k in HEADERS if k in headers}}

    async def public(self, request):
        self.authenticate(request, self.site_token, 'Bearer ')
        if request.path != '/api/room' or request.method != 'POST' or request.query_string:
            raise web.HTTPNotFound()
        return await self.forward_http(request)

    def mount(self, app):
        app.router.add_get('/room/bridge', self.bridge)
        app.router.add_get('/room/data/{id}', self.data)
        app.router.add_post('/api/room', self.public)


class RoomOutbound(Outbound):
    bridge_path = '/room/bridge'
    operations = ('request',)

    def __init__(self, public, link_key, serve):
        self.public = public.rstrip('/')
        self.headers = {'Authorization': 'Bridge ' + link_key}
        self.tasks = {}
        self.serve = serve

    async def request(self, session, link, value):
        if value.get('method') != 'POST' or value.get('path') != '/api/room':
            return
        async with session.ws_connect(self.public + '/room/data/' + value['id'],
                                      headers=self.headers, heartbeat=15,
                                      max_msg_size=65536) as remote:
            try:
                packet = json.loads(value['body'])
                async with self.serve(packet, session) as response:
                    await remote.send_json({'status': response.status,
                                            'headers': {k: response.headers[k] for k in HEADERS
                                                        if k in response.headers}})
                    async for chunk in response.content.iter_chunked(65536):
                        await remote.send_bytes(chunk)
                    await remote.send_str('end')
            except Exception:
                await remote.close(code=1011, message=b'Room response failed')
                raise

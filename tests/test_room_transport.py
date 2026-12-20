import asyncio
import contextlib
import unittest

from aiohttp import web, ClientSession, WSServerHandshakeError
from aiohttp.test_utils import TestServer
from biomerte.rover_transport import Ingress, derived
from biomerte.room_transport import RoomIngress, RoomOutbound


class TestRoomGateway(unittest.IsolatedAsyncioTestCase):
    async def test_isolation_and_streaming(self):
        secret = 'test-credential'
        app = web.Application()
        room, rover = RoomIngress(secret), Ingress(secret)
        room.mount(app)
        rover.mount(app)
        token = lambda what: {'Authorization': 'Bearer ' + derived(secret, what+'-site')}
        webapp = web.Application()
        blob = bytes(range(256))*6500

        async def example(request):
            return web.Response(body=blob, headers={'X-Observer':'7','X-Observer-Pose':'{}',
                                                    'Set-Cookie':'private=hidden'})
        webapp.router.add_get('/local', example)

        async with TestServer(app) as public, TestServer(webapp) as local, ClientSession() as client:
            url = public.make_url('/api/room')
            for headers, expected in (({},401),(token('rover'),401),(token('room'),503)):
                async with client.post(url, headers=headers) as result:
                    self.assertEqual(result.status,expected)
            async with client.get(public.make_url('/api/state'),headers=token('room')) as result:
                self.assertEqual(result.status,401)
            with self.assertRaises(WSServerHandshakeError):
                await client.ws_connect(public.make_url('/room/bridge'),
                                        headers={'Authorization':'Bridge '+derived(secret,'rover-link')})

            @contextlib.asynccontextmanager
            async def dispatch(packet,session):
                self.assertEqual(packet,{'sample':True})
                async with session.get(local.make_url('/local')) as response:
                    yield response

            owner = RoomOutbound(str(public.make_url('/')),derived(secret,'room-link'),dispatch)
            task = asyncio.create_task(owner.run())
            try:
                for _ in range(100):
                    if room.link is not None:
                        break
                    await asyncio.sleep(.01)
                self.assertIsNotNone(room.link)
                self.assertIsNone(rover.link)
                async with client.post(url,headers=token('room'),data=b'x'*101000) as result:
                    self.assertEqual(result.status,413)
                async with client.post(url,headers=token('room'),json={'sample':True}) as result:
                    self.assertEqual(result.status,200)
                    self.assertEqual(result.headers.get('X-Observer'),'7')
                    self.assertEqual(result.headers.get('X-Observer-Pose'),'{}')
                    self.assertNotIn('Set-Cookie',result.headers)
                    self.assertEqual(await result.read(),blob)
            finally:
                task.cancel()
                await asyncio.gather(task,return_exceptions=True)

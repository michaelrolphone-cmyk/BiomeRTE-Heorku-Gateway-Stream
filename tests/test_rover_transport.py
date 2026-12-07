import asyncio,contextlib,unittest
from aiohttp import web,ClientSession,WSMsgType
from biomerte.rover_transport import Ingress,Outbound,derived,local_router


class LocalRouterTests(unittest.TestCase):
 def test_plaintext_attachment_override_is_loopback_only(self):
  self.assertEqual('ws://127.0.0.1:8751',local_router('ws://127.0.0.1:8751/'))
  for value in ('ws://public.example','http://localhost','ws://localhost/path','ws://user@localhost','ws://localhost?x=1'):
   with self.assertRaises(ValueError):local_router(value)


class ReverseTransportTests(unittest.IsolatedAsyncioTestCase):
 async def asyncSetUp(self):
  self.secret='test-secret-'*8
  self.ingress=Ingress(self.secret)
  ingress_app=web.Application(client_max_size=4096);self.ingress.mount(ingress_app)
  self.public=await self.start(ingress_app)
  local=web.Application(client_max_size=0)
  async def state(request):
   self.assertEqual('Bearer '+derived(self.secret,'rover-site'),request.headers['Authorization'])
   return web.json_response({'ready':True,'owner':'server'})
  async def stop(request):return web.json_response({'stopped':await request.json()})
  async def lane(request):
   ws=web.WebSocketResponse();await ws.prepare(request)
   await ws.send_bytes(getattr(self,'telemetry_packet',b'fresh-frame'))
   async for message in ws:
    if message.type==WSMsgType.TEXT:await ws.send_str(message.data)
   return ws
  async def snapshot(request):return web.json_response({'entities':['x'*1000]*10000,'complete':True,'request_bytes':len(await request.read())})
  self.revoked=False
  async def inspect(request):
   self.assertEqual(derived(self.secret,'router-inspect'),request.headers['X-Router-Inspect'])
   value=await request.json()
   if self.revoked or value['authority']!='owner':raise web.HTTPConflict()
   return web.json_response({'id':value['session'],'authority':'owner','state':'open'})
  local.router.add_post('/internal/stream/inspect',inspect)
  local.router.add_post('/api/map/snapshot',snapshot)
  async def local_map(request):
   self.assertEqual('Bearer '+derived(self.secret,'rover-site'),request.headers['Authorization'])
   return web.json_response({'pinned':await request.json(),'points':[[1,2,3]]})
  local.router.add_post('/api/local-map',local_map)
  async def video(request):return web.json_response({'received':len(await request.read())})
  local.router.add_post('/api/video',video)
  local.router.add_get('/api/state',state);local.router.add_post('/api/controls',stop)
  local.router.add_get('/api/live/{lane}',lane)
  self.local=await self.start(local)
  self.outbound=Outbound(self.public,self.local,self.secret)
  self.task=asyncio.create_task(self.outbound.run())
  self.client=ClientSession(headers={'Authorization':'Bearer '+derived(self.secret,'rover-site')})
  for _ in range(100):
   if self.ingress.link is not None:break
   await asyncio.sleep(.01)
  self.assertIsNotNone(self.ingress.link)
 async def start(self,app):
  return await self.start_server(app)
 async def test_recording_chunks_and_control_remain_independent(self):
  async with self.client.post(self.public+'/api/video',data='x'*350000) as r:
   self.assertEqual(r.status,200);self.assertEqual((await r.json())['received'],350000)
  async with self.client.post(self.public+'/api/controls',json={'stop':True}) as r:
   self.assertEqual(r.status,200);self.assertEqual((await r.json())['stopped'],{'stop':True})
 async def test_signed_map_requests_have_no_application_byte_quota(self):
  payload={'world':True,'cursor':'signed-reference-'*80000}
  async with self.client.post(self.public+'/api/map/snapshot',json=payload) as r:
   self.assertEqual(r.status,200)
   self.assertGreater((await r.json())['request_bytes'],1048576)
  async with self.client.get(self.public+'/api/state') as r:self.assertEqual(r.status,200)
 async def start_server(self,app):
  runner=web.AppRunner(app);await runner.setup();self.addAsyncCleanup(runner.cleanup)
  site=web.TCPSite(runner,'127.0.0.1',0);await site.start()
  return 'http://127.0.0.1:'+str(site._server.sockets[0].getsockname()[1])
 async def asyncTearDown(self):
  self.task.cancel()
  with contextlib.suppress(asyncio.CancelledError):await self.task
  await self.client.close()
 async def test_http_state_stop_and_authorization(self):
  async with self.client.get(self.public+'/api/state') as r:
   self.assertEqual(200,r.status);self.assertEqual('server',(await r.json())['owner'])
  async with self.client.post(self.public+'/api/controls',json={'stop':True}) as r:
   self.assertEqual({'stopped':{'stop':True}},await r.json())
  async with self.client.get(self.public+'/api/state',headers={'Authorization':'Bearer wrong'}) as r:self.assertEqual(401,r.status)
 async def test_large_snapshot_uses_chunks_and_keeps_control_link_alive(self):
  async with self.client.post(self.public+'/api/map/snapshot',json={}) as r:
   self.assertEqual(200,r.status)
   result=await r.json()
   self.assertTrue(result['complete']);self.assertEqual(10000,len(result['entities']))
  async with self.client.get(self.public+'/api/state') as r:self.assertEqual(200,r.status)
  self.assertIsNotNone(self.ingress.link)
 async def test_local_map_page_is_forwarded_under_site_authority(self):
  page={'robot_id':'rover','world_id':'shared-room','map_id':'local-scan',
        'revision':2189,'cursor':'2189/1000','limit':1000}
  async with self.client.post(self.public+'/api/local-map',json=page) as response:
   self.assertEqual(200,response.status)
   self.assertEqual({'pinned':page,'points':[[1,2,3]]},await response.json())
  async with self.client.post(self.public+'/api/local-map',json=page,headers={'Authorization':'invalid'}) as response:
   self.assertEqual(401,response.status)
 async def test_authoritative_inspection_uses_private_peer_and_fails_closed(self):
  value=await self.ingress.inspect('owner','session')
  self.assertEqual('open',value['state'])
  with self.assertRaises(ConnectionError):await self.ingress.inspect('other-authority','session')
  self.revoked=True
  with self.assertRaises(ConnectionError):await self.ingress.inspect('owner','session')
  self.assertEqual({},self.ingress.pending)
 async def test_independent_live_lanes_and_client_detach_preserve_bridge(self):
  async with self.client.ws_connect(self.public+'/api/live/vision') as vision:
   async with self.client.ws_connect(self.public+'/api/live/control') as control:
    self.assertEqual(b'fresh-frame',(await vision.receive(timeout=2)).data)
    self.assertEqual(b'fresh-frame',(await control.receive(timeout=2)).data)
    await control.send_str('neutral');self.assertEqual('neutral',(await control.receive(timeout=2)).data)
   self.assertIsNotNone(self.ingress.link)
  self.assertIsNotNone(self.ingress.link)
  for _ in range(100):
   if not self.ingress.lanes and not self.outbound.tasks:break
   await asyncio.sleep(.01)
  self.assertEqual({},self.ingress.lanes);self.assertEqual({},self.outbound.tasks)
 async def test_spider_feed_is_forwarded_separately(self):
  async with self.client.ws_connect(self.public+'/api/live/spider') as spider:
   async with self.client.ws_connect(self.public+'/api/live/spider-control') as control:
    await control.receive(timeout=2)
    await control.send_str('calibration-read')
    self.assertEqual('calibration-read',(await control.receive(timeout=2)).data)
    self.assertEqual(b'fresh-frame',(await spider.receive(timeout=2)).data)
    await spider.close()
    await control.send_str('stop')
    self.assertEqual('stop',(await control.receive(timeout=2)).data)
  async with self.client.get(self.public+'/api/state') as response:
   self.assertEqual(response.status,200)
 async def test_complete_five_megabyte_header_survives_public_reverse_transport(self):
  from biomerte.stream_router import frame,decode
  metadata={'frame_id':'test:large','ahrs':{'sample_clock_us':123},'tof':{'forward':[1,2],'reverse':[2,1]},'diagnostics':'x'*5000000}
  self.telemetry_packet=frame(metadata,b'jpeg')
  async with self.client.ws_connect(self.public+'/api/live/vision',max_msg_size=0) as vision:
   value=await vision.receive(timeout=5)
   self.assertEqual(value.type,WSMsgType.BINARY)
   actual,payload=decode(value.data)
   self.assertEqual(actual,metadata);self.assertEqual(payload,b'jpeg')
  async with self.client.get(self.public+'/api/state') as response:self.assertEqual(response.status,200)
 async def test_bridge_loss_closes_live_lane_without_replaying_requests(self):
  async with self.client.ws_connect(self.public+'/api/live/control') as control:
   await control.receive(timeout=2)
   await self.ingress.link.close()
   message=await control.receive(timeout=2)
   self.assertIn(message.type,(WSMsgType.CLOSE,WSMsgType.CLOSED,WSMsgType.CLOSING))
  self.assertEqual({},self.ingress.pending)

if __name__=='__main__':unittest.main()

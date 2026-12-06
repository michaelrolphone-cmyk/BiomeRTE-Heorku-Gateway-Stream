import asyncio
import copy
from unittest.mock import AsyncMock

from aiohttp import web
import unittest

from biomerte.service_coordinator import Conflict, Coordinator, grant_binding
from biomerte.service_transport import ServiceAuthorities
from test_service_activation import AUTHORITY, PROVIDER, RESOURCE, readiness, service_manifest
from test_service_coordinator import Clock, heartbeat, manifest


class ReleasePlacementRetirementTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.spec = service_manifest()
        self.sid = self.spec['id']
        self.pin = dict(sequence=71, digest='5' * 64, scope_digest='9' * 64)
        self.ref = dict(self.pin, service_id=self.sid)
        self.coordinator = self.new_coordinator()
        self.coordinator.retire_manifest(self.spec, self.pin)

    def new_coordinator(self):
        return Coordinator('test-secret', clock=self.clock, max_lease_ttl_s=10)

    def witness(self, head):
        self.coordinator.witness_deadline = lambda: self.clock() + 60
        self.coordinator.retirement_witness_head = lambda service_id: head

    def state(self):
        return self.coordinator.status()['services'][self.sid]['state']

    def test_validates_pinned_full_manifest_scope_checkpoint_and_startup(self):
        for changed in (dict(self.spec, command=['different-command']), manifest(),
                        service_manifest(authority=dict(self.spec['authority'], resources=[RESOURCE, 'other']))):
            with self.subTest(spec=changed), self.assertRaises(ValueError):
                self.new_coordinator().retire_manifest(changed, self.pin)
        for pin in ({}, dict(self.pin, sequence=True), dict(self.pin, sequence=-1),
                    dict(self.pin, digest='invalid'), dict(self.pin, scope_digest='invalid'),
                    dict(self.pin, extra=True)):
            with self.subTest(pin=pin), self.assertRaises(ValueError):
                self.new_coordinator().retire_manifest(self.spec, pin)
        with self.assertRaises(Conflict):
            self.coordinator.retire_manifest(self.spec, dict(self.pin, sequence=72))
        self.coordinator.timer_running = True
        with self.assertRaises(Conflict):
            self.coordinator.retire_manifest(self.spec, self.pin)
        in_use = self.new_coordinator()
        self.clock.advance(10)
        self.assertTrue(heartbeat(in_use, self.spec)['assignments'])
        with self.assertRaises(Conflict):
            in_use.retire_manifest(self.spec, self.pin)

    def test_requires_exact_current_durable_witness_and_remains_closed_on_conflicts(self):
        self.clock.advance(10)
        self.coordinator.checkpoint_head = lambda sid: self.ref
        self.assertEqual(self.state(), 'retirement_waiting_for_witness')
        self.assertEqual(heartbeat(self.coordinator, self.spec)['assignments'], [])
        for head in (None, dict(self.ref, digest='8' * 64), dict(self.ref, scope_digest='4' * 64),
                     dict(self.ref, sequence=72), dict(self.ref, service_id='other-service')):
            with self.subTest(head=head):
                self.witness(head)
                self.assertEqual(self.state(), 'retirement_checkpoint_conflict')
                self.assertEqual(heartbeat(self.coordinator, self.spec)['assignments'], [])
        self.witness(self.ref)
        self.assertEqual(self.state(), 'retired')
        self.assertEqual(self.coordinator.status()['services'][self.sid]['retirement_checkpoint'], self.pin)
        self.assertIsNone(self.coordinator.current_grant(self.sid, preparation=True))
        self.coordinator.witness_deadline = self.clock
        self.assertEqual(self.state(), 'retirement_waiting_for_witness')
        self.assertEqual(heartbeat(self.coordinator, self.spec)['assignments'], [])

    def test_confirmed_retirement_reports_gone_at_resolve_and_dispatch(self):
        self.witness(self.ref)
        transport = ServiceAuthorities(self.coordinator, 'test-secret')
        for selector in (dict(resource=RESOURCE), dict(authority=AUTHORITY), dict(provider=PROVIDER)):
            request = AsyncMock(headers={})
            request.json.return_value = selector
            with self.subTest(selector=selector), self.assertRaises(web.HTTPGone):
                asyncio.run(transport.resolve(request))
        with self.assertRaises(web.HTTPGone):
            asyncio.run(transport.rpc(self.sid, {'type':'call'}))
        self.witness(dict(self.ref, sequence=72))
        with self.assertRaises(web.HTTPServiceUnavailable):
            asyncio.run(transport.rpc(self.sid, {'type':'call'}))

    def test_standbys_and_configure_cannot_restore_or_reassign_a_retired_identity(self):
        self.witness(self.ref)
        self.clock.advance(10)
        scopes = ServiceAuthorities(self.coordinator, 'test-secret')
        for selector in (dict(resource=RESOURCE), dict(provider=PROVIDER), dict(authority=AUTHORITY)):
            self.assertEqual(scopes.scope(**selector), (self.sid, self.spec['authority']))
        for worker in ('pi', 'mac'):
            response = heartbeat(self.coordinator, self.spec, worker)
            self.assertEqual(response['assignments'], [])
            self.assertEqual(response['statuses'][self.sid]['state'], 'retired')
            self.assertIsNone(response['statuses'][self.sid]['owner'])
        changed = service_manifest(command=['new-image'])
        self.assertTrue(heartbeat(self.coordinator, changed)['errors'])
        with self.assertRaises(Conflict):
            self.coordinator.configure(changed, expected_revision=self.spec['revision'])
        self.coordinator.configure(self.spec, expected_revision=self.spec['revision'])
        self.assertEqual(self.state(), 'retired')
        # Reserve each identifier even if a different service only reuses one.
        other_scope = dict(id='1' * 64, resources=['new.resource'], providers=['2' * 64])
        for key in ('id', 'resources', 'providers'):
            scope = dict(other_scope)
            scope[key] = self.spec['authority'][key]
            alias = service_manifest(id='try-new-service-id', authority=scope)
            with self.subTest(key=key):
                with self.assertRaisesRegex(ValueError, 'already registered'):
                    self.coordinator.configure(alias)
                self.assertTrue(heartbeat(self.coordinator, alias)['errors'])
        self.clock.advance(3600)
        self.assertEqual(self.coordinator.catalog()['configured_revisions'][self.sid], self.spec['revision'])
        # An independent service keeps normal placement when the relay workers restart.
        unrelated = manifest(id='other')
        other = heartbeat(self.coordinator, unrelated)['assignments'][0]
        self.assertTrue(self.coordinator.validate(other)['valid'])
        self.assertIsNone(self.coordinator.retirement_state('other'))
        self.assertIsNone(self.coordinator.retirement_state('unknown'))
        scoped_worker = manifest(id='workspace', state_policy='lease_scoped',
            health={'command': ['ready']}, capability_lease={'contract':'workspace.status:1',
                'resource':'workspace', 'controller':'2' * 64, 'provider':'3' * 64})
        waiting = heartbeat(self.coordinator, scoped_worker)['statuses']['workspace']
        self.assertEqual(waiting['state'], 'waiting_for_capability_lease')
        self.assertEqual(waiting['capability_demand']['state'], 'unobserved')
        self.assertEqual(heartbeat(self.coordinator, self.spec, incarnation='new-boot')['assignments'], [])

    def test_release_rollback_preserves_normal_fencing_and_rejects_old_generations(self):
        original = self.new_coordinator()
        self.clock.advance(10)
        old_grant = heartbeat(original, self.spec)['assignments'][0]
        old_binding = grant_binding(old_grant)
        self.witness(self.ref)
        self.assertEqual(heartbeat(self.coordinator, self.spec, grant=old_grant)['assignments'], [])
        self.assertFalse(self.coordinator.validate_preparation(old_binding)['valid'])
        # A new owner release that omits the pin restores the regular placement lifecycle.
        restored = self.new_coordinator()
        self.assertEqual(heartbeat(restored, self.spec, grant=old_grant)['assignments'], [])
        self.clock.advance(10)
        new_grant = heartbeat(restored, self.spec)['assignments'][0]
        binding = grant_binding(new_grant)
        self.assertNotEqual(binding['boot_epoch'], old_binding['boot_epoch'])
        self.assertTrue(restored.validate_preparation(binding)['valid'])
        self.assertFalse(restored.validate(binding)['valid'])
        restored.checkpoint_head = lambda sid: dict(self.ref, binding=binding, boot_epoch=restored.boot_epoch)
        proof = readiness(new_grant, self.ref['digest'])
        no_fence = copy.copy(proof)
        no_fence.pop('fence_ack')
        heartbeat(restored, self.spec, grant=new_grant, **no_fence)
        self.assertFalse(restored.validate(binding)['valid'])
        heartbeat(restored, self.spec, grant=new_grant, healthy=True, **proof)
        self.assertTrue(restored.validate(binding)['valid'])

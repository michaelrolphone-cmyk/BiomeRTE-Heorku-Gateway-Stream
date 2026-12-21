"""Heroku TLS-terminated leased-stream router; controller IDs remain authorities."""
import asyncio
import json
import os
import pathlib
import sys
from biomerte.public_server import serve
from biomerte.service_coordinator import coordinator_key
from biomerte.witness_deployment import deployment_witness_config, FILE_NAME

REPOSITORY_ROOT = pathlib.Path(__file__).parent.parent

def build_config(environ=None, *, deployment_dir=None):
    env = os.environ if environ is None else environ
    secret = env.get('STREAM_ROUTER_SECRET', '')
    if len(secret) < 32:
        raise ValueError('STREAM_ROUTER_SECRET must be at least 32 characters')
    directory = REPOSITORY_ROOT if deployment_dir is None else pathlib.Path(deployment_dir)
    deployment = json.loads((directory/'controllers.json').read_text())
    source_version = (env.get('HEROKU_BUILD_COMMIT') or env.get('HEROKU_SLUG_COMMIT')
                      or env.get('SOURCE_VERSION'))
    commit_file = directory / 'build-commit'
    if not source_version and commit_file.is_file():
        source_version = commit_file.read_text().strip() or None
    configured = env.get('CONTROLLER_NODE_ID', '')
    nodes = env.get('CONTROLLER_NODE_IDS', '').split(',') if env.get('CONTROLLER_NODE_IDS') else deployment['authorities']
    if len(configured)==64 and all(c in '0123456789abcdef' for c in configured):
        nodes = [configured]
    if not nodes or any(len(n)!=64 or any(c not in '0123456789abcdef' for c in n) for n in nodes):
        raise ValueError('Expected controller authority fingerprints')
    witness = deployment_witness_config(env, coordinator_key(secret),
        directory / FILE_NAME, parent_secret=secret)
    manifests = deployment.get('service_manifests', [])
    # A separate installation may override the entire native controller set.
    # Do not reserve the release site's controller there. Partial overlap must
    # still pass the coordinator's exact alias validation or fail closed.
    if set(nodes).isdisjoint(deployment['authorities']):
        manifests = [m for m in manifests
                     if (m.get('authority') or {}).get('kind') != 'controller'
                     or set(m['authority'].get('controller_aliases', [])) != set(deployment['authorities'])]
    return dict(witness, **{'listen':'0.0.0.0', 'port':int(env.get('PORT','8751')),
        'heroku_gateway':{'commit':source_version,
                          'image_digest':env.get('HEROKU_IMAGE_DIGEST') or env.get('BIOME_IMAGE_DIGEST')},
        'secrets':{node:secret for node in nodes},
        'service_manifests':manifests,
        'service_retirements':deployment.get('service_retirements', []),
        'rover_authority':deployment.get('rover_authority'),
        'router_owner':env.get('STREAM_ROUTER_OWNER') or deployment.get('router_owner','hosted'),
        'inspect_url':env.get('STREAM_INSPECT_URL') or deployment['inspect_url']})

def main():
    try:
        config=build_config()
    except ValueError as error:
        sys.exit(str(error))
    asyncio.run(serve(config))

if __name__=='__main__':
    main()


"""Install the already-paired Rover server beside its native controller."""
import argparse,json,os,pathlib,plistlib,subprocess

def select_owner(source, vision, home):
    """Use the multi-robot owner from the matching native vision checkout."""
    manifest = home.with_name('biome-spider-vision') / 'provider-manifest.json'
    if not manifest.is_file():
        return source/'mac/rover_service.py', [], {}
    identity = json.loads(manifest.read_text())
    resource = identity.get('resource')
    if identity.get('robot_id') != 'spider' or not isinstance(resource, str) or not resource:
        raise SystemExit('Spider provider manifest needs its robot_id and resource')
    platform = vision/'deploy/portable-services'
    owner = platform/'source/rover_service.py'
    if not owner.is_file() or not (platform/'portable_common.py').is_file():
        raise SystemExit('Select the BiomeRTE vision checkout containing the multi-robot owner')
    return owner, [owner.parent, platform], {
        'ROVER_SPIDER_VISION_RESOURCE': resource,
        'ROVER_CONTROLLERS_FILE': str(source/'controllers.json'),
    }

def main():
 p=argparse.ArgumentParser()
 p.add_argument('--runtime',required=True,type=pathlib.Path)
 p.add_argument('--vision',required=True,type=pathlib.Path)
 p.add_argument('--python',required=True,type=pathlib.Path)
 p.add_argument('--local-router-url')
 a=p.parse_args();source=pathlib.Path(__file__).resolve().parent.parent
 if a.local_router_url:
  env={**os.environ,'PYTHONPATH':str(a.runtime)}
  subprocess.run([str(a.python),'-c','from biomerte.rover import Rover; assert hasattr(Rover(None,{}), "require_provider_ready"), "Runtime lacks provider peer readiness"'],env=env,check=True)
 for x in (a.runtime/'biomerte/rover.py',a.vision/'providers/robot-vision/biome_provider.py',a.python):
  if not x.exists():raise SystemExit('Required runtime input unavailable: '+str(x))
 home=pathlib.Path.home()/'.local/share/biome-rover-server';home.mkdir(mode=0o700,parents=True,exist_ok=True)
 if not (home/'node.key').exists():raise SystemExit('Enroll the paired Rover-server identity first')
 label='org.biomerte.rover-server';target=pathlib.Path.home()/'Library/LaunchAgents'/(label+'.plist')
 owner,extra_paths,robot_env=select_owner(source,a.vision.resolve(),home)
 paths=extra_paths+[a.runtime,source/'mac',source/'biomerte',a.vision/'providers/robot-vision']
 value=dict(Label=label,ProgramArguments=[str(a.python),str(owner)],
  WorkingDirectory=str(owner.parent),EnvironmentVariables={'HOME':str(pathlib.Path.home()),
  'PYTHONPATH':os.pathsep.join(map(str,paths)),**robot_env},RunAtLoad=True,KeepAlive=True,
  StandardOutPath=str(home/'service.log'),StandardErrorPath=str(home/'service-error.log'),Umask=63)
 if a.local_router_url:
  import sys
  sys.path.insert(0,str(source/'biomerte'))
  from rover_transport import local_router
  value['EnvironmentVariables']['BIOMERTE_LOCAL_STREAM_ROUTER']=local_router(a.local_router_url)
 if robot_env:
  subprocess.run([str(a.python),'-c','from rover_service import SpiderRover; from site_bridge import SiteBridge'],
    env={**os.environ,**value['EnvironmentVariables']},cwd=owner.parent,check=True)
 target.write_bytes(plistlib.dumps(value));os.chmod(target,0o600)
 domain='gui/'+str(os.getuid())
 subprocess.run(['launchctl','bootout',domain,str(target)],capture_output=True)
 subprocess.run(['launchctl','bootstrap',domain,str(target)],check=True)
 print('Installed',label,'with runtime',a.runtime)

if __name__=='__main__':main()

import { generateKeyPairSync, sign, randomUUID } from 'node:crypto';
import { mkdtempSync, writeFileSync, readFileSync, unlinkSync, rmdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { spawn, execFileSync } from 'node:child_process';
import { createServer } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';
import { strict as assert } from 'node:assert';

const keys = generateKeyPairSync('rsa', { modulusLength: 2048 });
const directory = mkdtempSync(join(tmpdir(), 'taskflow-'));
const pem = join(directory, 'test.pem');
writeFileSync(pem, keys.publicKey.export({ type: 'spki', format: 'pem' }));
const issuer = 'https://issuer.example.invalid';
const audience = 'taskflow';
function token(scope, extra = {}) {
  const encode = value => Buffer.from(JSON.stringify(value)).toString('base64url');
  const claims = { iss: issuer, aud: audience, scope, sub: 'test', exp: Math.floor(Date.now()/1000)+300, ...extra };
  const data = encode({ alg: 'RS256' }) + '.' + encode(claims);
  return data + '.' + sign('sha256', Buffer.from(data), keys.privateKey).toString('base64url');
}
const socket = createServer().listen(0, '127.0.0.1');
await new Promise(resolve => socket.once('listening',resolve));
const port = socket.address().port;
socket.close();
const base = 'http://127.0.0.1:'+port;
const docker = (...args) => execFileSync('docker', args, {encoding:'utf8',windowsHide:true}).trim();
const image = readFileSync('pom.xml','utf8').match(/<redis.image>([^<]+)/)[1];
const id = docker('run','--rm','--name','taskflow-auth-'+randomUUID(),'-d','-p','127.0.0.1::6379',image);
let child;
try {
  const env = { ...process.env, SERVER_PORT:String(port), SERVER_ADDRESS:'127.0.0.1',
    TASKFLOW_REDIS_URI:'redis://'+docker('port',id,'6379/tcp'), TASKFLOW_AUTH_MODE:'jwt', TASKFLOW_MAX_OUTSTANDING:'1',
    TASKFLOW_JWT_PUBLIC_KEY:pem,TASKFLOW_JWT_ISSUER:issuer,TASKFLOW_JWT_AUDIENCE:audience };
  child=spawn('java',['-Xmx192m','-cp','taskflow-server/target/classes'+delimiter+'taskflow-server/target/lib/*',
    'io.github.thuantran161.taskflow.server.TaskFlowServer'], {env,stdio:'inherit',windowsHide:true});
  for(let n=0;n<300;n++){
    if(await fetch(base+'/actuator/health').then(r=>r.ok,()=>false))break;
    if(child.exitCode!==null)throw Error('Server stopped');
    await sleep(150);
  }
  for(const suffix of ['','/liveness','/readiness']){
    const probe=await fetch(base+'/actuator/health'+suffix);
    assert.equal(probe.status,200);
    assert.equal((await probe.json()).status,'UP');
  }
  const post = bearer => fetch(base+'/api/v1/jobs',{method:'POST',headers:{'Content-Type':'application/json',
    ...(bearer?{Authorization:'Bearer '+bearer}:{})},body:JSON.stringify({taskType:'test',payload:1})});
  const get = (path,scope) => fetch(base+path,{headers:{Authorization:'Bearer '+token(scope)}});
  assert.equal((await post()).status,401);
  for(const invalid of [{aud:'wrong'},{iss:'wrong'},{exp:0},{exp:undefined}]){
    assert.equal((await post(token('jobs.write',invalid))).status,401);
  }
  assert.equal((await post(token('jobs.read'))).status,403);
  const accepted=await post(token('jobs.write'));
  assert.equal(accepted.status,202);
  const path='/api/v1/jobs/'+(await accepted.json()).jobId;
  assert.equal((await get(path,'jobs.read')).status,200);
  assert.equal((await get(path,'jobs.write')).status,403);
  assert.equal((await get('/actuator/prometheus','jobs.read')).status,403);
  assert.equal((await get('/actuator/prometheus','ops.read')).status,200);
  const full=await post(token('jobs.write'));
  assert.equal(full.status,429);
  assert.equal(full.headers.get('retry-after'),'1');
  assert.equal((await fetch(base+'/ops/index.html')).status,200);
  assert.equal((await get('/api/v1/ops/events','jobs.read')).status,403);
  assert.equal((await get(path+'/events','ops.read')).status,403);
  assert.equal((await get('/api/v1/jobs/missing/events','jobs.read')).status,404);
  assert.equal((await get('/ws/ops','jobs.read')).status,403);
  for(const [url,scope,expected] of [['/api/v1/ops/events','ops.read','"ready":1'],[path+'/events','jobs.read','"QUEUED"']]){
    const events=await fetch(base+url,{signal:AbortSignal.timeout(8000),headers:{Authorization:'Bearer '+token(scope)}});
    assert.equal(events.status,200);
    const reader=events.body.pipeThrough(new TextDecoderStream()).getReader();
    let text='';
    while(!text.includes('\n\n')){
      const {value,done}=await reader.read();
      if(done)break;
      text+=value;
    }
    await reader.cancel();
    assert.ok(text.includes(expected));
  }
  execFileSync('java',['scripts/CheckSocket.java','ws://127.0.0.1:'+port+'/ws/ops'],
    {env:{...process.env,CHECK_TOKEN:token('ops.read')},stdio:'inherit',timeout:40000,windowsHide:true});
  console.log('PASS JWT, admission, dashboard, SSE and STOMP checks');
} finally {
  child?.kill();
  docker('rm','-f',id);
  unlinkSync(pem);
  rmdirSync(directory);
}

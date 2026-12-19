import {execFileSync,spawn} from 'node:child_process';
import {setTimeout as wait} from 'node:timers/promises';
import {readFileSync} from 'node:fs';
import {strict as assert} from 'node:assert';
import {createServer} from 'node:net';
import {delimiter} from 'node:path';

const docker=(...args)=>execFileSync("docker",args,{encoding:"utf8"}).trim();
const image=readFileSync("pom.xml","utf8").match(/<redis.image>([^<]+)/)[1];
const sock=createServer().listen(0,'127.0.0.1');
await new Promise(resolve=>sock.once('listening',resolve));
const port=sock.address().port;
sock.close();
const base='http://127.0.0.1:'+port;
const container=docker("run","-d","--rm","-p","127.0.0.1::6379",image);
const children=[];
function launch(module,cls){
 const target='taskflow-'+module+'/target/';
 const child=spawn('java',['-XX:ActiveProcessorCount=2','-cp',target+'classes'+delimiter+target+'lib/*','io.github.thuantran161.taskflow.'+module+'.'+cls],{
  windowsHide:true,env:{...process.env,TASKFLOW_AUTH_MODE:'demo',TASKFLOW_REDIS_URI:'redis://'+docker('port',container,'6379/tcp'),SERVER_PORT:String(port)},stdio:'inherit'});
 children.push(child);
 return child;
}
async function poll(fn){
 const limit=Date.now()+35000;
 while(Date.now()<limit){
  const result=await fn();
  if(result)return result;
  await wait(100);
 }
 throw Error('Timed out waiting for '+fn);
}
try{
 launch('server','TaskFlowServer');
 await poll(()=>fetch(base+'/actuator/health').then(r=>r.ok,()=>false));
 const r=await fetch(base+'/api/v1/jobs',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({taskType:'report.generate',payload:{name:'sample',rows:8}})});
 assert.equal(r.status,202);
 const {jobId}=await r.json();
 const status=()=>fetch(base+'/api/v1/jobs/'+jobId).then(r=>r.json());
 assert.equal((await status()).status,'QUEUED');
 launch('examples','ReportWorker');
 await poll(async()=> (await status()).status==='SUCCEEDED');
 assert.equal((await status()).attempt,1);
 console.log('PASS HTTP to independent worker',jobId);
}finally{
 for(const child of children)child.kill();
 docker('rm','-f',container);
}

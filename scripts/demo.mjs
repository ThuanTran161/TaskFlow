// An isolated demo. Only resources created by this invocation are torn down.
import {randomUUID} from 'node:crypto';
import {execFileSync} from 'node:child_process';
import {setTimeout as wait} from 'node:timers/promises';
import assert from 'node:assert/strict';
const project='taskflow-demo-'+randomUUID();
const docker=(...args)=>execFileSync('docker',args,{encoding:'utf8',windowsHide:true,env:{...process.env,TASKFLOW_REDIS_PORT:'0',TASKFLOW_ADAPTIVE:'true',TASKFLOW_CONCURRENCY:'4',TASKFLOW_MIN_CONCURRENCY:'1'}}).trim();
const compose=(...args)=>docker('compose','-p',project,'-f','docker-compose.yml','-f','compose.demo.yml',...args);
async function until(check,timeout=60000){
 const deadline=Date.now()+timeout;
 while(Date.now()<deadline){
  const value=await check();
  if(value)return value;
  await wait(150);
 }
 throw Error('Timed out waiting for '+check);
}
async function batch(n,fn){
 const result=[];
 for(let i=0;i<n;i+=20)result.push(...await Promise.all(Array.from({length:Math.min(20,n-i)},(_,j)=>fn(i+j))));
 return result;
}
try{
 compose('up','-d','--scale','worker=3','--wait','--wait-timeout','120');
 const endpoint=role=>'http://'+compose('port','--index','1',role,'8080');
 const base=endpoint('api');
 for(const role of ['api','scheduler','worker']){
   const uri=endpoint(role)+'/actuator/';
   await until(()=>fetch(uri+'health').then(r=>r.ok,()=>false));
   const metrics=await (await fetch(uri+'prometheus')).text();
   assert.match(metrics,/taskflow_queue_depth/);
   if(role==='worker'){
     assert.match(metrics,/^taskflow_worker_capacity_min 1(?:\.0)?$/m);
     assert.match(metrics,/^taskflow_worker_capacity_max 4(?:\.0)?$/m);
   }
 }
 const api=async(path,body,expected=body?202:200)=>{
   const response=await fetch(base+'/api/v1/'+path,body?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}:{});
   assert.equal(response.status,expected,path);
   return response.json();
 };
 const submit=(name,workMs=0,failures=0,opts={})=>api('jobs',{taskType:'report.generate',payload:{name,rows:500,workMs,failures},...opts}).then(r=>r.jobId);
 const records=await until(async()=> {
   const live=await api('workers');
   return live.length===3 && live;
 });
 for(const w of records){
   assert.equal(w.maxCapacity,'4');
   assert.equal(w.minCapacity,'1');
   assert.ok(Number(w.capacity)>=1 && Number(w.capacity)<=4);
 }
 const workers=compose('ps','-q','worker').split(/\s+/);
 assert.equal(workers.length,3);
 const ids=await batch(12,i=>submit('slow-'+i,4500));
 await until(async()=> (await api('queues/default/stats')).pending===12,10000);
 const countReports=()=>Number(docker('exec',workers[1],'sh','-c','find /reports -name "*.csv" | wc -l'));
 await until(()=>countReports()===12,10000);
 const before=Date.now();
 docker('kill',workers[0]);
 ids.push(...await batch(988,i=>submit('report-'+i,5)));
 assert.equal(new Set(ids).size,1000);
 await until(async()=>{
   const stats=await api('queues/default/stats');
   return !stats.ready&&!stats.pending&&!stats.retry;
 },120000);
 const recoveredMs=Date.now()-before;
 const jobs=await batch(ids.length,i=>api('jobs/'+ids[i]));
 const duplicates=jobs.reduce((n,j)=>n+j.attempt-1,0);
 assert.ok(duplicates>0);
 assert.ok(jobs.every((j,i)=>j.jobId===ids[i]&&j.status==='SUCCEEDED'));
 const count=countReports();
 assert.equal(count,1000);
 console.log(JSON.stringify({jobs:jobs.length,extraAttempts:duplicates,files:count,drainAfterKillMs:recoveredMs}));
 const repeated=await Promise.all(Array.from({length:100},()=>submit('same',0,0,{idempotencyKey:'same'})));
 assert.equal(new Set(repeated).size,1);
 const failed=await submit('retry',0,4,{maxAttempts:4});
 const final=await until(async()=>{const r=await api('jobs/'+failed);return r.status==='DEAD_LETTER'&&r;});
 assert.equal(final.attempt,4);
 assert.ok(Date.parse(final.completedAt)-Date.parse(final.createdAt)>=7000);
 assert.equal((await api('queues/default/stats')).dead,1);
 assert.equal((await api('jobs/'+repeated[0])).status,'SUCCEEDED');
 const scheduled=await api('jobs/scheduled',{taskType:'report.generate',payload:{name:'scheduled',rows:4},delayMs:500});
 const done=await until(async()=>{const j=await api('jobs/'+scheduled.jobId);return j.status==='SUCCEEDED'&&j;});
 assert.ok(Date.parse(done.startedAt)>=Date.parse(done.scheduledAt));
 console.log('PASS delayed report ran after the deadline.');
 console.log('PASS 100 keyed HTTP submissions, one job. Retry 1/2/4 s then DLQ after four attempts.');
} catch(error){
 console.error(compose('logs','--tail','4','api','worker','scheduler'));
 throw error;
} finally{
 compose('down','--volumes','--timeout','15');
}

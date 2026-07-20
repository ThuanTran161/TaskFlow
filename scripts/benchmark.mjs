import {execFileSync} from 'node:child_process';
import {readFileSync} from 'node:fs';
import {delimiter} from 'node:path';
const docker=(...args)=>execFileSync('docker',args,{encoding:'utf8'}).trim();
const image=readFileSync('pom.xml','utf8').match(/<redis.image>([^<]+)/)[1];
const id=docker('run','-d','--rm','-p','127.0.0.1::6379',image,'redis-server','--appendonly','yes','--maxmemory','128mb','--maxmemory-policy','noeviction');
try{
 const target='taskflow-examples/target/';
 const address=docker('port',id,'6379/tcp');
 execFileSync('java',['-Xmx192m','-XX:ActiveProcessorCount=2','-Djobs='+(process.env.TASKFLOW_BENCH_JOBS??160),'-cp',target+'classes'+delimiter+target+'lib/*','io.github.thuantran161.taskflow.examples.Benchmark',process.argv[2]??'results.csv'],{stdio:'inherit',env:{...process.env,TASKFLOW_LOG_LEVEL:'WARN',TASKFLOW_REDIS_URI:'redis://'+address}});
}finally{docker('rm','-f',id);}

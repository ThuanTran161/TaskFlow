import {spawn} from 'node:child_process';
import {delimiter} from 'node:path';
const [command,...args]=process.argv.slice(2);
const [module,cls]=({api:['server','TaskFlowServer'],worker:['examples','ReportWorker'],scheduler:['scheduler','Scheduler']})[command]??['examples','Admin'];
const dir='taskflow-'+module+'/target/';
const child=spawn('java',['-cp',dir+'classes'+delimiter+dir+'lib/*','io.github.thuantran161.taskflow.'+module+'.'+cls,...(cls==='Admin'?[command,...args]:[])],{stdio:'inherit',windowsHide:true});
for(const sig of ['SIGINT','SIGTERM'])process.on(sig,()=>child.kill(sig));
child.on('exit',code=>process.exitCode=code??1);

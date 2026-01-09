package io.github.thuantran161.taskflow.worker;

import io.github.thuantran161.taskflow.core.*;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;

public final class Worker {
 private final String owner=Jobs.id();
 private final RedisStore store;
 private final TaskRegistry tasks;
 private final String queue;
 public Worker(RedisStore store,TaskRegistry tasks,String queue){
   this.store=store;this.tasks=tasks;this.queue=Jobs.name(queue);
   store.ensureGroup(queue);
 }
 public void execute(Lease lease){
   try{tasks.invoke(lease,RedisStore.JSON::readValue);}
   catch(Exception failure){store.finish(lease,"FAILED","handler_failure",0);return;}
   store.finish(lease,"SUCCEEDED","",0);
 }
 public void run(){
   while(!Thread.currentThread().isInterrupted()){
     Delivery d=store.read(queue,owner);
     if(d==null)continue;
     Lease l=store.start(d,30000,30000);
     if(l!=null)execute(l);
   }
 }
}

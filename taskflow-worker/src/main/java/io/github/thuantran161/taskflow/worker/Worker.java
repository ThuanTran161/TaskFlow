package io.github.thuantran161.taskflow.worker;

import io.github.thuantran161.taskflow.core.*;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import io.lettuce.core.RedisException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Worker implements AutoCloseable {
 private static final Logger LOG=LoggerFactory.getLogger(Worker.class);
 public record Options(int capacity,boolean virtual,long timeout,long grace,long lease){
   public Options{
     if(capacity<1||capacity>1024||timeout<50||timeout>86400000||grace<0||grace>300000||lease<100||lease>3600000)
       throw new IllegalArgumentException("Invalid worker limits");
   }
   public static Options configured(){
     var env=System.getenv();
     return new Options(Integer.parseInt(env.getOrDefault("TASKFLOW_CONCURRENCY","4")),
       Boolean.parseBoolean(env.getOrDefault("TASKFLOW_VIRTUAL","false")),
       Long.parseLong(env.getOrDefault("TASKFLOW_TIMEOUT_MS","60000")),
       Long.parseLong(env.getOrDefault("TASKFLOW_GRACE_MS","10000")),
       Long.parseLong(env.getOrDefault("TASKFLOW_LEASE_MS","10000")));
   }
 }
 private final RetryPolicy retry=RetryPolicy.configured();
 private final String owner=Jobs.id();
 private final RedisStore store;
 private final TaskRegistry tasks;
 private final String queue;
 private final Options options;
 private final Semaphore slots;
 private final ExecutorService executor;
 private final ScheduledThreadPoolExecutor timer=new ScheduledThreadPoolExecutor(2,Thread.ofPlatform().daemon().factory());
 private final AtomicBoolean stopping=new AtomicBoolean();
 private volatile boolean forced;
 public Worker(RedisStore store,TaskRegistry tasks,String queue){this(store,tasks,queue,Options.configured());}
 public Worker(RedisStore store,TaskRegistry tasks,String queue,Options options){
   this.store=store;this.tasks=tasks;this.queue=Jobs.name(queue);this.options=options;
   slots=new Semaphore(options.capacity);
   executor=options.virtual?Executors.newVirtualThreadPerTaskExecutor():Executors.newFixedThreadPool(options.capacity,Thread.ofPlatform().daemon().factory());
   timer.setRemoveOnCancelPolicy(true);
   store.ensureGroup(queue);
 }
 public void execute(Lease lease){
   String outcome="SUCCEEDED",error="";
   long delay=0;
   try{tasks.invoke(lease,RedisStore.JSON::readValue);}
   catch(InterruptedException stop){Thread.currentThread().interrupt();return;}
   catch(PermanentFailure bad){outcome="PERMANENT";error="invalid_task";}
   catch(Exception failure){outcome="RETRY";error="handler_failure";delay=retry.delay(lease.context().attempt(),Math.random());}
   if(!forced&&!Thread.currentThread().isInterrupted())store.finish(lease,outcome,error,delay);
 }
 private void dispatch(Delivery delivery){
   try{
     if(forced)return;
     var l=store.start(delivery,options.timeout,options.timeout);
     if(l==null)return;
     var thread=Thread.currentThread();
     var deadline=timer.schedule(thread::interrupt,options.timeout,TimeUnit.MILLISECONDS);
     try{execute(l);}finally{deadline.cancel(false);}
   }catch(RuntimeException failure){LOG.warn("Pending delivery {} after {}",delivery.entry(),failure.getClass().getSimpleName());}
   finally{slots.release();}
 }
 public void run(){
   long backoff=100;
   while(!stopping.get()){
     boolean reserved=false;
     try{
       reserved=slots.tryAcquire(100,TimeUnit.MILLISECONDS);
       if(!reserved||stopping.get())continue;
       Delivery d=store.read(queue,owner);
       backoff=100;
       if(d==null||stopping.get())continue;
       executor.execute(()->dispatch(d));
       reserved=false;
     }catch(InterruptedException e){Thread.currentThread().interrupt();break;}
     catch(RejectedExecutionException e){if(!stopping.get())throw e;}
     catch(RedisException e){
       LOG.warn("Worker read interrupted: {}",e.getClass().getSimpleName());
       try{Thread.sleep(backoff);backoff=Math.min(5000,backoff*2);store.ensureGroup(queue);}
       catch(InterruptedException stop){Thread.currentThread().interrupt();break;}
       catch(RedisException unavailable){LOG.warn("Redis unavailable");}
     }finally{if(reserved)slots.release();}
   }
 }
 @Override public synchronized void close(){
   if(!stopping.compareAndSet(false,true))return;
   executor.shutdown();
   try{executor.awaitTermination(options.grace,TimeUnit.MILLISECONDS);}
   catch(InterruptedException e){Thread.currentThread().interrupt();}
   finally{forced=true;executor.shutdownNow();timer.shutdownNow();}
 }
}

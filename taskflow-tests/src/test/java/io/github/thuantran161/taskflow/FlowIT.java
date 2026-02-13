package io.github.thuantran161.taskflow;

import io.github.thuantran161.taskflow.core.*;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import io.github.thuantran161.taskflow.worker.Worker;
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;
import java.util.concurrent.atomic.AtomicInteger;

class FlowIT {
 static final GenericContainer<?> redis=new GenericContainer<>(DockerImageName.parse(System.getProperty("taskflow.redis.image"))).withExposedPorts(6379);
 static RedisStore store;
 @BeforeAll static void setup(){
   redis.start();
   store=new RedisStore("redis://"+redis.getHost()+":"+redis.getMappedPort(6379),"it");
 }
 @AfterAll static void stop(){if(store!=null)store.close();redis.stop();}
 @Test void dedupeAndReconciliation()throws Exception{
   var r=new Request("send","text","emails",3,"key",0L);
   var ids=java.util.concurrent.ConcurrentHashMap.<String>newKeySet();
   try(var pool=java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()){
     var futures=java.util.stream.IntStream.range(0,100).mapToObj(i->pool.submit(()->ids.add(store.submit(r).jobId()))).toList();
     for(var f:futures)f.get();
   }
   assertEquals(1,ids.size());
   assertThrows(Conflict.class,()->store.submit(new Request("send","different","emails",3,"key",0L)));
   store.ensureGroup("emails");
   var d=store.read("emails","A");
   assertNull(store.read("emails","B"));
   var l=store.start(d,5000,5000);
   assertNull(store.start(d,5000,5000));
   var stale=new Lease(d,l.type(),l.payload(),new Context(d.jobId(),d.queue(),1,"other",0));
   assertFalse(store.finish(stale,"FAILED","",0));
   assertTrue(store.finish(l,"SUCCEEDED","",0));
   assertTrue(store.finish(l,"SUCCEEDED","",0));
   assertEquals("0",redis.execInContainer("redis-cli","XPENDING","it:stream:emails","taskflow").getStdout().strip());
 }
 @Test void immediate(){
   var registry=new TaskRegistry();
   var count=new AtomicInteger();
   var id=store.submit(new Request("example","input")).jobId();
   assertEquals(State.QUEUED,store.status(id).status());
   registry.register("example",String.class,(data,ctx)->{
     assertEquals("input",data);
     assertEquals(State.RUNNING,store.status(id).status());
     count.incrementAndGet();
   });
   var worker=new Worker(store,registry,"default");
   var delivery=store.read("default","worker1");
   worker.execute(store.start(delivery,5000,5000));
   assertEquals(1,count.get());
   assertEquals(State.SUCCEEDED,store.status(id).status());
   assertNull(store.read("default","worker2"));
   assertThrows(IllegalArgumentException.class,()->registry.register("example",String.class,(d,c)->count.incrementAndGet()));
   assertThrows(IllegalArgumentException.class,()->new Request("bad type",1));
 }
}

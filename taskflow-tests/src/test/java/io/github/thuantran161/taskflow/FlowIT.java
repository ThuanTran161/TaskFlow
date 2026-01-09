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

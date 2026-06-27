package io.github.thuantran161.taskflow.server;

import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import java.util.*;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;
import org.springframework.context.annotation.Bean;
import org.springframework.http.*;
import org.springframework.http.converter.HttpMessageNotReadableException;

@SpringBootApplication
public class TaskFlowServer {
 public static void main(String[] args){SpringApplication.run(TaskFlowServer.class,args);}
 @Bean RedisStore store(io.micrometer.core.instrument.MeterRegistry metrics){
   RedisStore redis=RedisStore.open();
   redis.telemetry.bind(metrics,redis,System.getenv().getOrDefault("TASKFLOW_QUEUE","default"));
   return redis;
 }
 @Bean org.springframework.boot.actuate.health.HealthIndicator redisHealth(RedisStore store){
   return ()->(store.healthy()?org.springframework.boot.actuate.health.Health.up():org.springframework.boot.actuate.health.Health.down()).build();
 }
}

@RestController
@RequestMapping("/api/v1")
class JobsController {
 private final RedisStore store;
 JobsController(RedisStore store){this.store=store;}
 @PostMapping("/jobs")
 @ResponseStatus(HttpStatus.ACCEPTED)
 Submission submit(@RequestBody Request request){return store.submit(request);}
 @PostMapping("/jobs/scheduled")
 @ResponseStatus(HttpStatus.ACCEPTED)
 Submission schedule(@RequestBody Request request){if(request.delayMs()==0)throw new IllegalArgumentException();return store.submit(request);}
 @GetMapping("/workers")
 List<Map<String,String>> workers(){return store.workers();}
 @GetMapping("/queues/{queue}/stats")
 com.fasterxml.jackson.databind.JsonNode stats(@PathVariable("queue") String queue){return store.stats(queue);}
 @GetMapping("/jobs/{id}")
 Status status(@PathVariable("id") String id){return store.status(id);}
 @ExceptionHandler({IllegalArgumentException.class,HttpMessageNotReadableException.class})
 @ResponseStatus(HttpStatus.BAD_REQUEST)
 Map<String,String> invalid(){return Map.of("error","invalid_request");}
 @ExceptionHandler(Conflict.class)
 @ResponseStatus(HttpStatus.CONFLICT)
 Map<String,String> conflict(){return Map.of("error","idempotency_conflict");}
 @ExceptionHandler(NoSuchElementException.class)
 @ResponseStatus(HttpStatus.NOT_FOUND)
 Map<String,String> missing(){return Map.of("error","job_not_found");}
 @ExceptionHandler(io.lettuce.core.RedisException.class)
 @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
 Map<String,String> unavailable(){return Map.of("error","store_unavailable");}
}

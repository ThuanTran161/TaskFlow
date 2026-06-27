package io.github.thuantran161.taskflow.examples;

import io.github.thuantran161.taskflow.core.TaskRegistry;
import io.github.thuantran161.taskflow.redis.RedisStore;
import io.github.thuantran161.taskflow.worker.Worker;

public final class ReportWorker {
 private ReportWorker(){}
 public record Report(String name,int rows){}
 public static void main(String[] args){
   var registry=new TaskRegistry().register("report.generate",Report.class,(report,ctx)->{
      if(report.rows()<0)throw new io.github.thuantran161.taskflow.core.Jobs.PermanentFailure("Invalid rows");
      System.out.println("Report completed: "+ctx.jobId());
   });
   try(var redis=RedisStore.open()){
     redis.telemetry.serve(redis,System.getenv().getOrDefault("TASKFLOW_QUEUE","default"));
     try(var worker=new Worker(redis,registry,System.getenv().getOrDefault("TASKFLOW_QUEUE","default"))){
       Runtime.getRuntime().addShutdownHook(new Thread(worker::close));
       worker.run();
     }
   }
 }
}

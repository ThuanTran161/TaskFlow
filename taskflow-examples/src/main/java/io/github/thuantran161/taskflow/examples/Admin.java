package io.github.thuantran161.taskflow.examples;

import io.github.thuantran161.taskflow.redis.RedisStore;

public final class Admin{
 private Admin(){}
 public static void main(String[] args){
   if(args.length!=2)throw new IllegalArgumentException("Usage: status|history JOB_ID or dead|stats QUEUE");
   try(var store=RedisStore.open()){
     System.out.println(switch(args[0]){
       case "status"->store.status(args[1]).toString();
       case "history"->RedisStore.encode(store.history(args[1]));
       case "dead"->RedisStore.encode(store.dead(args[1]));
       case "stats"->store.stats(args[1]).toString();
       default->throw new IllegalArgumentException("Unknown command");
     });
   }
 }
}

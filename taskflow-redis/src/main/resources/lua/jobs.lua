-- All key names are supplied by RedisStore.run, in one namespace slot.
local region,op,q,id=unpack(ARGV)
local job,normal,delayed,dead,retries,mapping,workers,workerKey,history,paused,authority,high,low,rotation,rate,limit=unpack(KEYS,1,16)
local call=redis.call
local group='taskflow'
local function get(field) return call('HGET',job,field) end
local t=call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local active=call('GET',authority) or 'none'
if op=='activate' or op=='fence' then
 if active~=ARGV[5] or region=='' then return redis.error_reply('ERR stale region generation') end
 local generation=tonumber(string.match(active,':(%d+)$') or '0')+1
 if op=='fence' and string.match(active,'^([^:]+):')~=region then return redis.error_reply('ERR not the writer') end
 local token=(op=='fence' and '!fenced' or region)..':'..generation
 call('SET',authority,token)
 return token
end
local serving=(active=='none' and region=='') or string.match(active,'^([^:]+):')==region
if not serving and op~='stats' then
 if op=='health' then return nil end
 if op=='group' then return 'STANDBY' end
 if op=='finish' or op=='renew' or op=='start' then return nil end
 return redis.error_reply('ERR inactive region')
end
if op=='health' then return 'OK' end
if op=='time' then return tostring(now) end
if op=='pause' then return call('SET',paused,'1') end
if op=='resume' then call('DEL',paused) return 'OK' end
if op=='limit' then return call('SET',limit,ARGV[5]) end

local function check(key,kind)
 local actual=call('TYPE',key).ok
 if actual~='none' and actual~=kind then error('Invalid storage type') end
end
local lanes={NORMAL=normal,HIGH=high,LOW=low}
for _,name in pairs(lanes) do check(name,'stream') end
check(job,'hash')
check(delayed,'zset')
check(dead,'stream')
check(retries,'set')
if op=='group' then
 for _,name in pairs(lanes) do
   local reply=redis.pcall('XGROUP','CREATE',name,group,'0-0','MKSTREAM')
   if reply.err and not string.find(reply.err,'BUSYGROUP',1,true) then return reply end
 end
 return 'OK'
end
local function enqueue()
 local priority=get('priority') or 'NORMAL'
 local entry=call('XADD',lanes[priority],'*','id',id)
 call('HSET',job,'status','QUEUED','streamEntryId',entry,'queuedAt',now)
end
if op=='stats' then
 local pending,total=0,0
 for _,name in pairs(lanes) do
   total=total+call('XLEN',name)
   if call('EXISTS',name)==1 and #call('XINFO','GROUPS',name)>0 then
     pending=pending+call('XPENDING',name,group)[1]
   end
 end
 local retry=call('SCARD',retries)
 return cjson.encode({ready=total-pending,pending=pending,retry=retry,
   scheduled=call('ZCARD',delayed)-retry,dead=call('XLEN',dead),rate=tonumber(call('GET',limit) or '0')})
end
-- Rolling one-second admission, shared across all workers and priority lanes.
local quota=tonumber(call('GET',limit) or '0')
local function full()
 if quota==0 then return false end
 call('ZREMRANGEBYSCORE',rate,'-inf',now-1000)
 return call('ZCARD',rate)>=quota
end
local function admit(name,entry)
 if quota>0 then
   call('ZADD',rate,now,name..':'..entry..':'..call('ZCARD',rate)..':'..t[2])
   call('PEXPIRE',rate,2000)
 end
end
local function messageId(item)
 for i=1,#item[2],2 do
   if item[2][i]=='id' then return item[2][i+1] end
 end
 return ''
end
if op=='poll' then
 if call('EXISTS',paused)==1 or full() then return nil end
 local plan={'HIGH','NORMAL','HIGH','HIGH','NORMAL','HIGH','HIGH','LOW','NORMAL','HIGH'}
 local turn=tonumber(call('GET',rotation) or '0')
 local tried={}
 for i=0,9 do
   local index=(turn+i)%10+1
   local lane=plan[index]
   if not tried[lane] then
     tried[lane]=true
     local result=call('XREADGROUP','GROUP',group,ARGV[5],'COUNT',1,'STREAMS',lanes[lane],'>')
     if result and #result>0 then
       local item=result[1][2][1]
       call('SET',rotation,index%10)
       admit(lane,item[1])
       return cjson.encode({item[1],messageId(item),lane})
     end
   end
 end
 return nil
end
if op=='promote' then
 local cutoff=now-tonumber(ARGV[5])
 local old=call('XRANGE',dead,'-',cutoff..'-0','COUNT',100)
 for _,record in ipairs(old) do call('XDEL',dead,record[1]) end
 local moved=0
 -- Candidates may be stale. Recheck membership and Redis time under script isolation.
 for i=17,#KEYS do
   job=KEYS[i]
   local candidate=string.sub(job,string.len(KEYS[1])+1)
   local score=call('ZSCORE',delayed,candidate)
   if score and tonumber(score)<=now then
     id=candidate
     local s=get('status')
     if (s=='SCHEDULED' or s=='RETRY_WAIT') and get('queue')==q and tonumber(get('scheduledAt'))<=now then
       enqueue()
       moved=moved+1
     else
       call('XADD',dead,'*','jobId',id,'reason','invalid_schedule','failedAt',now)
     end
     call('ZREM',delayed,id)
     call('SREM',retries,id)
   end
 end
 return tostring(moved)
end
local function schedule(state,delay)
 if state=='RETRY_WAIT' then call('SADD',retries,id) end
 call('HSET',job,'status',state,'scheduledAt',now+delay)
 call('ZADD',delayed,now+delay,id)
end
if op=='submit' then
 if ARGV[15]~='' then
   local last=call('GET',KEYS[17]) or '-1'
   if last~=ARGV[16] or tonumber(ARGV[17])>now or tonumber(last)>=tonumber(ARGV[17]) then return nil end
 end
 if ARGV[9]=='' then mapping='' end
 if mapping~='' then
   check(mapping,'hash')
   local prior=call('HGET',mapping,'job')
   if prior then
     if call('HGET',mapping,'fingerprint')~=ARGV[10] then return 'CONFLICT' end
     return prior
   end
 end
 if call('EXISTS',job)==1 then return id end
 -- Deduplicated retries above do not consume another slot. XLEN includes pending work.
 local capacity=tonumber(ARGV[18]) or 0
 if capacity>0 then
   local count=call('ZCARD',delayed)
   for _,lane in pairs(lanes) do count=count+call('XLEN',lane) end
   if count>=capacity then return 'FULL' end
 end
 -- Keep headroom for in-flight outcomes on the dedicated queue instance.
 local memory=call('INFO','memory')
 local used=tonumber(string.match(memory,'used_memory:(%d+)'))
 local cap=tonumber(string.match(memory,'maxmemory:(%d+)'))
 if cap and used and cap>0 and used+#ARGV[6]>=cap*0.90 then
   return redis.error_reply('BUSY TaskFlow admission limit')
 end
 call('HSET',job,'jobId',id,'queue',q,'taskType',ARGV[5],'payload',ARGV[6],'maxAttempts',ARGV[7],
   'effectKey',ARGV[14],'priority',ARGV[13],'createdAt',now,'traceId',ARGV[8],'attempt',0,'executionVersion',0)
 if ARGV[19] and ARGV[19]~='' then call('HSET',job,'traceparent',ARGV[19]) end
 if ARGV[12]~='' then call('HSET',job,'originalJobId',ARGV[12]) end
 if mapping~='' then
   call('HSET',mapping,'job',id,'fingerprint',ARGV[10])
   call('HSET',job,'dedupe',mapping)
 end
 if tonumber(ARGV[11])>0 then schedule('SCHEDULED',tonumber(ARGV[11])) else enqueue() end
 if ARGV[15]~='' then
   call('SET',KEYS[17],ARGV[17])
   call('HSET',job,'schedule',ARGV[15],'occurrence',ARGV[17])
 end
 return id
end
if op=='claim' then
 if call('EXISTS',paused)==1 or full() then return nil end
 local lane=ARGV[8]
 local result=call('XAUTOCLAIM',lanes[lane],group,ARGV[5],ARGV[6],ARGV[7],'COUNT',1)
 local item=result[2][1]
 if not item then return cjson.encode({result[1]}) end
 admit(lane,item[1])
 return cjson.encode({result[1],item[1],messageId(item)})
end
if op=='heartbeat' then
 call('HSET',workerKey,'workerId',ARGV[5],'queue',q,'heartbeat',now,'active',ARGV[6],'region',active)
 if ARGV[7] then
   call('HSET',workerKey,'minCapacity',ARGV[7],'capacity',ARGV[8],'maxCapacity',ARGV[9],'lastAdjustment',ARGV[10])
 else
   call('HDEL',workerKey,'minCapacity','capacity','maxCapacity','lastAdjustment')
 end
 call('EXPIRE',workerKey,60)
 call('ZADD',workers,now,ARGV[5])
 call('ZREMRANGEBYSCORE',workers,'-inf',now-60000)
 return 'OK'
end
local stream=lanes[ARGV[15]]
local entry,owner=ARGV[5],ARGV[6]
local function ack()
 if call('XACK',stream,group,entry)==1 then call('XDEL',stream,entry) end
end
if get('streamEntryId')~=entry or get('queue')~=q or (get('priority') or 'NORMAL')~=ARGV[15] then
 if op=='start' then
   local pending=call('XPENDING',stream,group,entry,entry,1)
   if #pending>0 and pending[1][2]==owner then
     call('XADD',dead,'*','entryId',entry,'reason','invalid_envelope','failedAt',now)
     ack()
   end
 end
 return nil
end
check(history,'list')
local function record(status,reason)
 call('LPUSH',history,cjson.encode({attempt=tonumber(get('attempt')),version=tonumber(get('executionVersion')),
   workerId=get('workerId'),startedAt=tonumber(get('startedAt')),endedAt=now,
   durationMs=now-tonumber(get('startedAt')),outcome=status,reason=reason}))
 call('LTRIM',history,0,19)
end
if op=='start' and call('EXISTS',paused)==1 then return nil end
local state=get('status')
local exhausted=false
if op=='start' then
 local pending=call('XPENDING',stream,group,entry,entry,1)
 if #pending==0 or pending[1][2]~=owner then return nil end
 if state=='RUNNING' then
   if tonumber(get('leaseExpiresAt'))>now then
     call('XCLAIM',stream,group,get('workerId'),0,entry,'JUSTID')
     return nil
   end
   exhausted=tonumber(get('attempt'))>=tonumber(get('maxAttempts'))
   if not exhausted then
     record('LEASE_EXPIRED','lease_expired')
     call('HINCRBY',job,'recoveryCount',1)
   end
 elseif state~='QUEUED' then return nil end
 if not exhausted then
 local version=call('HINCRBY',job,'executionVersion',1)
 local attempt=call('HINCRBY',job,'attempt',1)
 local timeout=cjson.decode(ARGV[16])[get('taskType')] or tonumber(ARGV[8])
 local deadline=now+timeout
 call('HSET',job,'status','RUNNING','generation',active,'startedAt',now,'workerId',owner,'deadline',deadline,
   'leaseExpiresAt',math.min(deadline,now+tonumber(ARGV[7])))
   return cjson.encode({get('taskType'),get('payload'),attempt,get('traceId'),version,now-tonumber(get('queuedAt')),tonumber(get('recoveryCount') or '0'),get('effectKey') or id,timeout,get('traceparent') or ''})
 end
end
if not exhausted and get('generation')~=active then return nil end
if op=='finish' and get('finalEntry')==entry and get('executionVersion')==ARGV[7] and get('finalOwner')==owner and get('finalOutcome')==ARGV[8] then return 'OK' end
if not exhausted and (state~='RUNNING' or get('workerId')~=owner or get('executionVersion')~=ARGV[7]
 or tonumber(get('leaseExpiresAt'))<=now) then return nil end
if op=='renew' then
 local claimed=call('XCLAIM',stream,group,owner,0,entry,'JUSTID')
 if #claimed==0 then return nil end
 call('HSET',job,'leaseExpiresAt',math.min(tonumber(get('deadline')),now+tonumber(ARGV[8])))
 return 'OK'
end
if op=='finish' or exhausted then
 local outcome=exhausted and 'EXPIRED' or ARGV[8]
 local reason=exhausted and 'lease_expired' or ARGV[9]
 if outcome=='RETRY' and tonumber(get('attempt'))<tonumber(get('maxAttempts')) then
   schedule('RETRY_WAIT',tonumber(ARGV[10]))
   call('HSET',job,'lastError',reason)
 else
   -- Neither finish nor an exhausted claim has changed job data at this point.
   -- Resolve the optional key only on a terminal write and always declare it in KEYS.
   local required=get('dedupe')
   if required and required~=mapping then return 'MAP:'..required end
   local final=outcome=='SUCCEEDED' and 'SUCCEEDED' or 'FAILED'
   if final=='FAILED' and ARGV[11]~='false' then
     final='DEAD_LETTER'
     call('XADD',dead,'*','jobId',id,'queue',q,'taskType',get('taskType'),'traceId',get('traceId'),
          'reason',reason,'attempt',get('attempt'),'failedAt',now,'payloadRef',job)
   end
   call('HSET',job,'status',final,'completedAt',now,'lastError',reason)
   local ttl=final=='SUCCEEDED' and tonumber(ARGV[12]) or tonumber(ARGV[13])
   if required==mapping then
     call('PEXPIRE',mapping,tonumber(ARGV[14]))
     ttl=math.max(ttl,tonumber(ARGV[14]))
   end
   call('PEXPIRE',job,ttl)
 end
  record(get('status'),reason)
 local remaining=call('PTTL',job)
 if remaining>0 then call('PEXPIRE',history,remaining) end
 call('HSET',job,'finalEntry',entry,'finalOwner',owner,'finalOutcome',outcome)
 call('HDEL',job,'workerId','leaseExpiresAt')
 ack()
 if exhausted then return nil end
 return get('status')
end

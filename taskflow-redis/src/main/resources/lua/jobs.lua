-- All keys share a namespace on a standalone Redis instance.
local p,op,q,id=unpack(ARGV)
local job=p..'jobs:'..id
local stream=p..'stream:'..q
local group='taskflow'
local call=redis.call
local function get(field) return call('HGET',job,field) end
local t=call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local function check(key,kind)
 local actual=call('TYPE',key).ok
 if actual~='none' and actual~=kind then error('Invalid storage type') end
end
check(job,'hash')
check(stream,'stream')
local function enqueue()
 local entry=call('XADD',stream,'*','id',id)
 call('HSET',job,'status','QUEUED','streamEntryId',entry,'queuedAt',now)
end
local delayed=p..'delayed:'..q
local dead=p..'dead:'..q
check(delayed,'zset')
check(dead,'stream')
local retries=p..'retry:'..q
check(retries,'set')
if op=='stats' then
 local pending=0
 if call('EXISTS',stream)==1 and #call('XINFO','GROUPS',stream)>0 then
   pending=call('XPENDING',stream,group)[1]
 end
 local retry=call('SCARD',retries)
 return cjson.encode({ready=call('XLEN',stream)-pending,pending=pending,retry=retry,
   scheduled=call('ZCARD',delayed)-retry,dead=call('XLEN',dead)})
end
if op=='promote' then
 local cutoff=now-tonumber(ARGV[5])
 local old=call('XRANGE',dead,'-',cutoff..'-0','COUNT',100)
 for _,record in ipairs(old) do call('XDEL',dead,record[1]) end
 local due=call('ZRANGEBYSCORE',delayed,'-inf',now,'LIMIT',0,64)
 local moved=0
 for _,candidate in ipairs(due) do
   id=candidate
   job=p..'jobs:'..id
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
 return tostring(moved)
end
local function schedule(state,delay)
 if state=='RETRY_WAIT' then call('SADD',retries,id) end
 call('HSET',job,'status',state,'scheduledAt',now+delay)
 call('ZADD',delayed,now+delay,id)
end
if op=='submit' then
 local mapping=ARGV[9]
 if mapping~='' then
   check(mapping,'hash')
   local prior=call('HGET',mapping,'job')
   if prior then
     if call('HGET',mapping,'fingerprint')~=ARGV[10] then return 'CONFLICT' end
     return prior
   end
 end
 if call('EXISTS',job)==1 then return id end
 -- Keep headroom for in-flight outcomes on the dedicated queue instance.
 local memory=call('INFO','memory')
 local used=tonumber(string.match(memory,'used_memory:(%d+)'))
 local cap=tonumber(string.match(memory,'maxmemory:(%d+)'))
 if cap and used and cap>0 and used+#ARGV[6]>=cap*0.90 then
   return redis.error_reply('BUSY TaskFlow admission limit')
 end
 call('HSET',job,'jobId',id,'queue',q,'taskType',ARGV[5],'payload',ARGV[6],'maxAttempts',ARGV[7],
   'createdAt',now,'traceId',ARGV[8],'attempt',0,'executionVersion',0)
 if ARGV[12]~='' then call('HSET',job,'originalJobId',ARGV[12]) end
 if mapping~='' then
   call('HSET',mapping,'job',id,'fingerprint',ARGV[10])
   call('HSET',job,'dedupe',mapping)
 end
 if tonumber(ARGV[11])>0 then schedule('SCHEDULED',tonumber(ARGV[11])) else enqueue() end
 return id
end
if op=='claim' then
 local result=call('XAUTOCLAIM',stream,group,ARGV[5],ARGV[6],ARGV[7],'COUNT',1)
 local item=result[2][1]
 if not item then return cjson.encode({result[1]}) end
 local claimed=''
 for i=1,#item[2],2 do if item[2][i]=='id' then claimed=item[2][i+1] end end
 return cjson.encode({result[1],item[1],claimed})
end
if op=='heartbeat' then
 local key=p..'workers:'..ARGV[5]
 call('HSET',key,'workerId',ARGV[5],'queue',q,'heartbeat',now,'active',ARGV[6])
 call('EXPIRE',key,60)
 call('ZADD',p..'workers',now,ARGV[5])
 call('ZREMRANGEBYSCORE',p..'workers','-inf',now-60000)
 return 'OK'
end
local entry,owner=ARGV[5],ARGV[6]
local function ack()
 if call('XACK',stream,group,entry)==1 then call('XDEL',stream,entry) end
end
if get('streamEntryId')~=entry or get('queue')~=q then
 if op=='start' then
   local pending=call('XPENDING',stream,group,entry,entry,1)
   if #pending>0 and pending[1][2]==owner then
     call('XADD',dead,'*','entryId',entry,'reason','invalid_envelope','failedAt',now)
     ack()
   end
 end
 return nil
end
local history=p..'history:'..id
check(history,'list')
local function record(status,reason)
 call('LPUSH',history,cjson.encode({attempt=tonumber(get('attempt')),version=tonumber(get('executionVersion')),
   workerId=get('workerId'),startedAt=tonumber(get('startedAt')),endedAt=now,
   durationMs=now-tonumber(get('startedAt')),outcome=status,reason=reason}))
 call('LTRIM',history,0,19)
end
if op=='start' and call('EXISTS',p..'paused:'..q)==1 then return nil end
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
 local deadline=now+tonumber(ARGV[8])
 call('HSET',job,'status','RUNNING','startedAt',now,'workerId',owner,'deadline',deadline,
   'leaseExpiresAt',math.min(deadline,now+tonumber(ARGV[7])))
 return cjson.encode({get('taskType'),get('payload'),attempt,get('traceId'),version,now-tonumber(get('queuedAt')),tonumber(get('recoveryCount') or '0')})
 end
end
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
   local final=outcome=='SUCCEEDED' and 'SUCCEEDED' or 'FAILED'
   if final=='FAILED' and ARGV[11]~='false' then
     final='DEAD_LETTER'
     call('XADD',dead,'*','jobId',id,'queue',q,'taskType',get('taskType'),'traceId',get('traceId'),
          'reason',reason,'attempt',get('attempt'),'failedAt',now,'payloadRef',job)
   end
   call('HSET',job,'status',final,'completedAt',now,'lastError',reason)
   local ttl=final=='SUCCEEDED' and tonumber(ARGV[12]) or tonumber(ARGV[13])
   local mapping=get('dedupe')
   if mapping then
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

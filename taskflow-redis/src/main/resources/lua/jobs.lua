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
 call('HSET',job,'jobId',id,'queue',q,'taskType',ARGV[5],'payload',ARGV[6],'maxAttempts',ARGV[7],
   'createdAt',now,'traceId',ARGV[8],'attempt',0,'executionVersion',0)
 if mapping~='' then
   call('HSET',mapping,'job',id,'fingerprint',ARGV[10])
   call('HSET',job,'dedupe',mapping)
 end
 enqueue()
 return id
end
local entry,owner=ARGV[5],ARGV[6]
if get('streamEntryId')~=entry or get('queue')~=q then return nil end
local state=get('status')
if op=='start' then
 local pending=call('XPENDING',stream,group,entry,entry,1)
 if #pending==0 or pending[1][2]~=owner or state~='QUEUED' then return nil end
 local version=call('HINCRBY',job,'executionVersion',1)
 local attempt=call('HINCRBY',job,'attempt',1)
 local deadline=now+tonumber(ARGV[8])
 call('HSET',job,'status','RUNNING','startedAt',now,'workerId',owner,'deadline',deadline,
   'leaseExpiresAt',math.min(deadline,now+tonumber(ARGV[7])))
 return cjson.encode({get('taskType'),get('payload'),attempt,get('traceId'),version})
end
if op=='finish' and get('finalEntry')==entry and get('executionVersion')==ARGV[7] and get('finalOwner')==owner and get('finalOutcome')==ARGV[8] then return 'OK' end
if state~='RUNNING' or get('workerId')~=owner or get('executionVersion')~=ARGV[7]
 or tonumber(get('leaseExpiresAt'))<=now then return nil end
if op=='finish' then
 local outcome=ARGV[8]
 call('HSET',job,'status',outcome,'completedAt',now,'lastError',ARGV[9])
 call('HSET',job,'finalEntry',entry,'finalOwner',owner,'finalOutcome',outcome)
 call('HDEL',job,'workerId','leaseExpiresAt')
 if call('XACK',stream,group,entry)==1 then call('XDEL',stream,entry) end
 return 'OK'
end

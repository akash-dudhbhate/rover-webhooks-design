"""Integration-style adapters: fake Kafka + fake Redis (stdlib only).

These model the *contracts* the design depends on, not the real
systems: partitioned append-only log with quorum-ack simulation,
consumer-group offsets/rebalance, crash recovery; Redis-style atomic
SET NX PX and Lua-like token-bucket eval with expiry. Passing tests
here proves our code uses those contracts correctly; it does not
prove Kafka/Redis themselves (that needs real infra, stated honestly
in EVALUATION.md).
"""
from __future__ import annotations
import hashlib, threading, time
from dataclasses import dataclass, field

class BrokerUnavailable(Exception): pass
class RedisUnavailable(Exception): pass

@dataclass
class Record:
    partition: int; offset: int; key: str; value: bytes; ts: float

class FakeKafka:
    """Partitioned log. acks='all' requires >= min_isr live replicas."""
    def __init__(self, partitions=8, replicas=3, min_isr=2):
        if partitions<=0 or replicas<=0 or not 1<=min_isr<=replicas:
            raise ValueError("bad topology")
        self.partitions=partitions; self.replicas=replicas; self.min_isr=min_isr
        self.live=replicas; self._log=[[] for _ in range(partitions)]
        self._offsets={}  # (group,partition)->next offset
        self._lock=threading.Lock()
    def partition_for(self,key:str)->int:
        return int.from_bytes(hashlib.sha256(key.encode()).digest()[:8],"big")%self.partitions
    def kill_broker(self): self.live=max(0,self.live-1)
    def restore_broker(self): self.live=min(self.replicas,self.live+1)
    def produce(self,key:str,value:bytes,acks="all",now=None)->Record:
        if acks=="all" and self.live<self.min_isr:
            raise BrokerUnavailable(f"ISR {self.live} < min {self.min_isr}: no ack, sender must retry")
        if self.live==0: raise BrokerUnavailable("no live brokers")
        p=self.partition_for(key)
        with self._lock:
            rec=Record(p,len(self._log[p]),key,value,time.time() if now is None else now)
            self._log[p].append(rec); return rec
    def poll(self,group:str,partition:int,max_n=100):
        with self._lock:
            start=self._offsets.get((group,partition),0)
            return list(self._log[partition][start:start+max_n])
    def commit(self,group:str,partition:int,next_offset:int):
        with self._lock:
            cur=self._offsets.get((group,partition),0)
            if next_offset<cur: raise ValueError("offset cannot move backwards")
            self._offsets[(group,partition)]=next_offset
    def lag(self,group:str)->int:
        with self._lock:
            return sum(len(self._log[p])-self._offsets.get((group,p),0) for p in range(self.partitions))
    def total(self): return sum(len(x) for x in self._log)
    @staticmethod
    def assign(partitions:int, members:list[str])->dict[str,list[int]]:
        """Range assignor: deterministic, every partition exactly once."""
        if not members: raise ValueError("no members")
        out={m:[] for m in members}
        for p in range(partitions): out[members[p%len(members)]].append(p)
        return out

class FakeRedis:
    """Atomic ops under one lock = single-threaded Redis/Lua semantics."""
    def __init__(self): self._d={}; self._lock=threading.Lock(); self.down=False
    def _check(self):
        if self.down: raise RedisUnavailable("redis down")
    def set_nx_px(self,key:str,value:str,px_ms:int,now=None)->bool:
        now=time.time() if now is None else now
        with self._lock:
            self._check(); cur=self._d.get(key)
            if cur and cur[1]>now: return False
            self._d[key]=(value,now+px_ms/1000); return True
    def get(self,key:str,now=None):
        now=time.time() if now is None else now
        with self._lock:
            self._check(); cur=self._d.get(key)
            return cur[0] if cur and cur[1]>now else None
    def eval_token_bucket(self,key:str,rate:float,burst:float,now=None)->tuple[bool,float]:
        """Lua-script equivalent: refill+consume atomically, no race."""
        now=time.time() if now is None else now
        with self._lock:
            self._check()
            tokens,updated=self._d.get(key,(burst,now))
            if now>updated: tokens=min(burst,tokens+(now-updated)*rate); updated=now
            if tokens>=1-1e-9:
                self._d[key]=(tokens-1,updated); return True,0.0
            self._d[key]=(tokens,updated)
            return False,(1-tokens)/rate if rate>0 else float("inf")
    def sweep(self,now=None)->int:
        now=time.time() if now is None else now
        with self._lock:
            dead=[k for k,v in self._d.items() if isinstance(v,tuple) and len(v)==2 and isinstance(v[1],float) and v[1]<=now and isinstance(v[0],str)]
            for k in dead: del self._d[k]
            return len(dead)

@dataclass
class IdempotentConsumer:
    """Upsert sink: replaying the log never double-applies an event."""
    applied: dict[str,bytes]=field(default_factory=dict); duplicates:int=0
    def apply(self,event_id:str,payload:bytes)->bool:
        if event_id in self.applied: self.duplicates+=1; return False
        self.applied[event_id]=payload; return True

def schema_compatible(old:dict,new:dict)->tuple[bool,str]:
    """Backward-compat rule: no removed/renamed fields, no type change;
    new fields must be optional (have default)."""
    for f,t in old.items():
        if f not in new: return False,f"removed field {f}"
        if new[f].get("type")!=t.get("type"): return False,f"type changed {f}"
    for f,spec in new.items():
        if f not in old and spec.get("required") and "default" not in spec:
            return False,f"new required field {f} without default"
    return True,"compatible"

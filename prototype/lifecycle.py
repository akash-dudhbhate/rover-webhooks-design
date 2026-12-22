"""Memory lifecycle: rotating Bloom generations + bounded dedupe eviction.

Problem: a Bloom filter saturates past capacity (FP rate explodes)
and an exact store grows forever. Solution used in production
(e.g. rotating/scalable Bloom filters): keep G generations, each
sized for a time slice of the dedupe window; rotate on schedule,
drop the oldest. Exact entries expire by TTL and are swept in
bounded batches so memory is O(window), never O(history).
"""
from __future__ import annotations
import threading, time
from ingestion import BloomFilter, DedupeStore

class RotatingBloom:
    def __init__(self,generations:int=8,capacity_per_gen:int=100_000,fp_rate:float=0.01):
        if generations<2: raise ValueError("need >=2 generations to rotate")
        self.generations=generations; self.capacity=capacity_per_gen; self.fp=fp_rate
        self._gens=[BloomFilter(capacity_per_gen,fp_rate)]
        self._lock=threading.Lock(); self.rotations=0
    def add(self,key:str):
        with self._lock:
            if self._gens[0].count>=self.capacity: self._rotate()
            self._gens[0].add(key)
    def _rotate(self):
        self._gens.insert(0,BloomFilter(self.capacity,self.fp))
        del self._gens[self.generations:]; self.rotations+=1
    def __contains__(self,key:str)->bool:
        with self._lock: return any(key in g for g in self._gens)
    @property
    def memory_bytes(self): return sum(len(g.bits) for g in self._gens)
    @property
    def max_memory_bytes(self):
        return self.generations*len(BloomFilter(self.capacity,self.fp).bits)

class BoundedDedupe(DedupeStore):
    """DedupeStore + batched TTL sweep: memory bounded by window."""
    def sweep(self,now=None,batch:int=10_000)->int:
        now=time.time() if now is None else now; removed=0
        with self._lock:
            for k in list(self.exact.keys()):
                if removed>=batch: break
                if self.exact[k]<=now: del self.exact[k]; removed+=1
        return removed

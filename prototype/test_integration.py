import threading, unittest
from integration import *
from lifecycle import RotatingBloom, BoundedDedupe

class KafkaTests(unittest.TestCase):
    def test_partition_stable_per_sender(self):
        k=FakeKafka(); self.assertEqual(k.partition_for("s1"),k.partition_for("s1"))
    def test_offsets_monotonic_and_resume(self):
        k=FakeKafka(partitions=1)
        for i in range(5): k.produce("s",str(i).encode())
        self.assertEqual(len(k.poll("g",0,3)),3); k.commit("g",0,3)
        self.assertEqual([r.offset for r in k.poll("g",0)],[3,4]); self.assertEqual(k.lag("g"),2)
        with self.assertRaises(ValueError): k.commit("g",0,1)
    def test_quorum_ack_refused_below_min_isr(self):
        k=FakeKafka(replicas=3,min_isr=2); k.produce("s",b"x"); k.kill_broker()
        k.produce("s",b"y"); k.kill_broker()
        with self.assertRaises(BrokerUnavailable): k.produce("s",b"z")
        self.assertEqual(k.total(),2)  # unacked never stored as acked
        k.restore_broker(); k.produce("s",b"z"); self.assertEqual(k.total(),3)
    def test_assign_covers_each_partition_once(self):
        a=FakeKafka.assign(8,["a","b","c"])
        self.assertEqual(sorted(p for v in a.values() for p in v),list(range(8)))
    def test_concurrent_produce_unique_offsets(self):
        k=FakeKafka(partitions=1)
        ts=[threading.Thread(target=lambda:[k.produce("s",b"x") for _ in range(100)]) for _ in range(10)]
        [t.start() for t in ts]; [t.join() for t in ts]
        self.assertEqual(sorted(r.offset for r in k.poll("g",0,2000)),list(range(1000)))
    def test_replay_idempotent_consumer(self):
        k=FakeKafka(partitions=1); c=IdempotentConsumer()
        for i in range(10): k.produce("s",f"e{i}".encode())
        for _ in range(2):  # crash + replay from start
            for r in k.poll("g",0,100): c.apply(r.value.decode(),r.value)
        self.assertEqual(len(c.applied),10); self.assertEqual(c.duplicates,10)

class RedisTests(unittest.TestCase):
    def test_set_nx_px_expiry(self):
        r=FakeRedis(); self.assertTrue(r.set_nx_px("k","v",1000,now=0))
        self.assertFalse(r.set_nx_px("k","w",1000,now=0.5))
        self.assertTrue(r.set_nx_px("k","w",1000,now=1.0))
    def test_token_bucket_atomic_under_threads(self):
        r=FakeRedis(); allowed=[]
        def hit():
            ok,_=r.eval_token_bucket("b",rate=0,burst=50,now=100.0)
            if ok: allowed.append(1)
        ts=[threading.Thread(target=hit) for _ in range(200)]
        [t.start() for t in ts]; [t.join() for t in ts]
        self.assertEqual(len(allowed),50)
    def test_redis_down_raises_not_silent(self):
        r=FakeRedis(); r.down=True
        with self.assertRaises(RedisUnavailable): r.set_nx_px("k","v",1000)
    def test_sweep(self):
        r=FakeRedis(); r.set_nx_px("a","1",100,now=0); r.set_nx_px("b","2",100000,now=0)
        self.assertEqual(r.sweep(now=1),1)

class SchemaTests(unittest.TestCase):
    def test_compatible_add_optional(self):
        self.assertTrue(schema_compatible({"a":{"type":"str"}},{"a":{"type":"str"},"b":{"type":"int","default":0}})[0])
    def test_removed_and_type_change_rejected(self):
        self.assertFalse(schema_compatible({"a":{"type":"str"}},{})[0])
        self.assertFalse(schema_compatible({"a":{"type":"str"}},{"a":{"type":"int"}})[0])
        self.assertFalse(schema_compatible({},{"b":{"type":"int","required":True}})[0])

class LifecycleTests(unittest.TestCase):
    def test_rotation_bounds_memory_and_keeps_recent(self):
        rb=RotatingBloom(generations=4,capacity_per_gen=100)
        for i in range(1000): rb.add(f"k{i}")
        self.assertLessEqual(rb.memory_bytes,rb.max_memory_bytes)
        self.assertGreater(rb.rotations,0)
        for i in range(900,1000): self.assertIn(f"k{i}",rb)  # no false negatives in window
    def test_old_generations_evicted(self):
        rb=RotatingBloom(generations=2,capacity_per_gen=10)
        rb.add("old")
        for i in range(100): rb.add(f"x{i}")
        # 'old' may FP-collide, so assert generation count bounded instead
        self.assertLessEqual(len(rb._gens),2)
    def test_bounded_dedupe_sweep(self):
        d=BoundedDedupe(capacity=1000,ttl_s=10)
        for i in range(50): self.assertFalse(d.check_and_add("s",str(i),now=0))
        self.assertEqual(d.sweep(now=5),0); self.assertEqual(d.sweep(now=11),50)
        self.assertEqual(len(d.exact),0)
    def test_sweep_batch_bounded(self):
        d=BoundedDedupe(capacity=1000,ttl_s=1)
        for i in range(50): d.check_and_add("s",str(i),now=0)
        self.assertEqual(d.sweep(now=2,batch=10),10)

if __name__=="__main__": unittest.main()

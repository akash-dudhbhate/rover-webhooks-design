"""One-command demo: python3 demo.py

Shows in ~30 seconds of reading: accepted, duplicate retry stored
once, forged signature rejected, downstream crash -> backlog not
loss, poison event -> DLQ. Stdlib only, no sleeps.
"""
import time

from ingestion import IngestionService, sign

SECRET = b"demo-secret"
svc = IngestionService(secrets={"acme": SECRET})
now = int(time.time())


def send(key: str, body: bytes, secret: bytes = SECRET) -> tuple[int, dict]:
    return svc.accept("acme", key, body, sign(secret, now, body), now, now=now)


print("1. first delivery   ", send("evt-1", b'{"alert":"login"}'))
print("2. sender retry     ", send("evt-1", b'{"alert":"login"}'),
      "-> stored once, log size:", len(svc.log))
print("3. forged signature ", send("evt-2", b'{"alert":"x"}', b"wrong"))
print("4. second event     ", send("evt-2", b'{"alert":"logout"}'))
print("5. poison event     ", send("evt-3", b'{"alert":"boom"}'))

# Downstream crashes on evt-3 only: others process, poison goes to DLQ,
# nothing already acked is lost.
def handler(event):
    if event.idempotency_key == "evt-3":
        raise RuntimeError("consumer bug")

print("6. process          ", svc.process(handler),
      "| dlq:", [e.idempotency_key for e in svc.dlq])
assert len(svc.log) == 3 and len(svc.dlq) == 1
print("OK: ack-after-log, dedupe, HMAC, DLQ all behaved as designed.")

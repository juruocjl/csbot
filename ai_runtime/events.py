"""Bounded UI projection of native DSH events, never an agent loop or memory store."""
import asyncio
import json
import time
import weakref
from .store import state_store

SIGNALS=weakref.WeakValueDictionary()
MAX_BYTES=8*1024**2

# Event storage budget.  The total is read through the covering
# ``run_events_bytes`` index: the plain ``sum(bytes)`` scanned 1.27 M rows /
# 180 MB per AI turn (24.4 s cold, measured on the live state database) and
# blocked NoneBot's single asyncio loop, freezing the bot *and* the uvicorn that
# serves the screenshots.  Pruning is also throttled so the check never runs
# more than once per interval.
PRUNE_MAX_BYTES=256*1024**2
PRUNE_TARGET_BYTES=192*1024**2
PRUNE_INTERVAL_SECONDS=300
PRUNE_BATCH=50
_last_prune=0.0

def signal(run_id):
    event=SIGNALS.get(run_id)
    if event is None:event=asyncio.Event();SIGNALS[run_id]=event
    return event

def publish(run_id,payload):
    store=state_store()
    encoded=json.dumps(payload,ensure_ascii=False)
    # Per-run bounded diagnostics; terminal state and final answer always survive.
    if payload.get('type') not in {'status','final','image','supplement','usage'}:
        used=store.rows('SELECT coalesce(sum(bytes),0) n FROM run_events WHERE run_id=?',(run_id,))[0]['n']
        if used+len(encoded.encode())>MAX_BYTES:
            if not store.rows("SELECT 1 FROM run_events WHERE run_id=? AND payload LIKE '%\"trace_limit\"%' LIMIT 1",(run_id,)):
                publish(run_id,{'type':'status','status':'trace_limit','message':'过程记录已达到本轮 8 MiB 上限，最终回答仍会保存。'})
            return
    store.execute('INSERT INTO run_events(run_id,payload,created_at,bytes) VALUES(?,?,?,?)',(run_id,encoded,time.time(),len(encoded.encode())))
    if event:=SIGNALS.get(run_id):event.set()

def read(run_id,after=0):
    return [{'id':r['seq'],'event':json.loads(r['payload'])} for r in state_store().rows(
        'SELECT seq,payload FROM run_events WHERE run_id=? AND seq>? ORDER BY seq LIMIT 100',(run_id,after))]

def total_bytes(store=None):
    """Stored event bytes, read in ~0.1 s via the covering ``bytes`` index."""
    return (store or state_store()).rows('SELECT coalesce(sum(bytes),0) n FROM run_events')[0]['n']

def prune(force=False):
    """Keep event storage bounded without doing a full-table scan per turn.

    Runs inline (it is O(index) after the covering index and throttled to one
    check per ``PRUNE_INTERVAL_SECONDS``); the deletion step is batched so a
    large backlog cannot turn into a single multi-second loop stall.
    """
    global _last_prune
    now=time.time()
    if not force and now-_last_prune<PRUNE_INTERVAL_SECONDS:return
    _last_prune=now
    store=state_store()
    total=total_bytes(store)
    while total>PRUNE_MAX_BYTES:
        rows=store.rows("SELECT e.run_id,sum(e.bytes) n FROM run_events e JOIN runs r ON r.id=e.run_id "
                        "WHERE r.status IN ('completed','interrupted') GROUP BY e.run_id "
                        "ORDER BY min(e.seq) LIMIT ?",(PRUNE_BATCH,))
        if not rows:return
        for row in rows:
            if total<=PRUNE_TARGET_BYTES:return
            store.execute('DELETE FROM run_events WHERE run_id=?',(row['run_id'],));total-=row['n'] or 0

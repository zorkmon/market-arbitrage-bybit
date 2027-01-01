"""One bounded FIFO JSON writer per process; immutable submissions and explicit faults."""
import copy
import functools
import logging
import queue
import threading
import json
from pathlib import Path

class AsyncAuditWriter:
    def __init__(self,capacity=4096):
        self.queue=queue.Queue(capacity);self.lock=threading.RLock()
        self.submitted=self.written=self.overflows=self.failures=0
        self.error=None;self.closed=False
        self.thread=threading.Thread(target=self._run,name='audit-writer',daemon=True);self.thread.start()

    def submit(self,callback,*args,**kwargs):
        frozen=copy.deepcopy((args,kwargs))
        with self.lock:
            if self.closed or self.error:raise RuntimeError('AUDIT_WRITER_UNAVAILABLE') from self.error
            try:self.queue.put_nowait((callback,*frozen))
            except queue.Full:
                self.overflows+=1
                logging.getLogger(__name__).error('AUDIT_QUEUE_OVERFLOW capacity=%s',self.queue.maxsize)
                raise RuntimeError('AUDIT_QUEUE_OVERFLOW')
            self.submitted+=1

    def _run(self):
        while True:
            item=self.queue.get()
            try:
                if item is None:return
                callback,args,kwargs=item;callback(*args,**kwargs);self.written+=1
            except Exception as exc:
                self.failures+=1;self.error=exc
                logging.getLogger(__name__).exception('AUDIT_WRITE_FAILED')
            finally:self.queue.task_done()

    def snapshot(self):
        return dict(queued=self.queue.qsize(),capacity=self.queue.maxsize,submitted=self.submitted,
                    written=self.written,overflows=self.overflows,write_failures=self.failures,
                    state='ERROR' if self.error or self.overflows else 'OK')

    def close(self):
        with self.lock:self.closed=True
        self.queue.join();self.queue.put(None);self.thread.join()
        if self.error:raise RuntimeError('AUDIT_WRITE_FAILED') from self.error

_writer=None
def start(capacity=4096):
    global _writer
    if _writer is None:_writer=AsyncAuditWriter(capacity)
    return _writer

def snapshot():return _writer.snapshot() if _writer else dict(state='SYNCHRONOUS_TEST_MODE')

def close():
    global _writer
    writer,_writer=_writer,None
    if writer:writer.close()

def asynchronous(callback):
    @functools.wraps(callback)
    def write(*args,**kwargs):
        writer=_writer
        if writer is None or threading.current_thread() is writer.thread:return callback(*args,**kwargs)
        return writer.submit(callback,*args,**kwargs)
    return write

@asynchronous
def append_jsonl(path,payload):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('a',encoding='utf-8') as handle:
        handle.write(json.dumps(payload,separators=(',',':'),default=str)+'\n')

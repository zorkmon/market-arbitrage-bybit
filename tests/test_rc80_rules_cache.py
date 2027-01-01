"""Independent native cold-cache concurrency and recovery tests."""

import concurrent.futures,json,multiprocessing,os,sys,tempfile,threading,time,unittest

from pathlib import Path

R=Path(__file__).resolve().parents[1]

sys.path[:0]=[str(R/'src/bybit_execution_agent_v0_2'),str(R/'src/bybit_ws_sanity_v0_2')]

from rules_cache import RulesCache

from test_paper_execution import rules_fixture



def cold_process_worker(path,start,release,counter,output,booted=None):

    def fetch():

        with counter.get_lock():counter.value+=1

        if not release.wait(5):raise ValueError('test release timeout')

        return list(rules_fixture().values())

    cache=RulesCache(path,fetch)

    if booted is not None:booted.set()

    if not start.wait(30):

        output.put(('ERROR','start barrier timeout'));return

    try:output.put(('READY',len(cache.ensure()[0])))

    except Exception as exc:output.put(('ERROR',type(exc).__name__))



class RC80NativeRulesCacheTests(unittest.TestCase):

    def test_concurrent_cold_start_one_fetch_all_initializers_ready(self):

        with tempfile.TemporaryDirectory() as tmp:

            entered,release=threading.Event(),threading.Event();calls=[]

            def fetch():

                calls.append(1);entered.set();self.assertTrue(release.wait(2));return list(rules_fixture().values())

            caches=[RulesCache(Path(tmp)/'rules.json',fetch) for _ in range(3)]

            with concurrent.futures.ThreadPoolExecutor(3) as pool:

                futures=[pool.submit(c.ensure) for c in caches]

                self.assertTrue(entered.wait(1));time.sleep(.1);release.set()

                snapshots=[f.result(3) for f in futures]

            self.assertEqual(calls,[1]);self.assertTrue(all(s[0] for s in snapshots))

    def test_filesystem_lock_coordinates_separate_processes(self):

        ctx=multiprocessing.get_context('spawn')

        with tempfile.TemporaryDirectory() as tmp:

            start,release=ctx.Event(),ctx.Event();counter=ctx.Value('i',0);out=ctx.Queue()

            booted=[ctx.Event() for _ in range(2)]

            workers=[ctx.Process(target=cold_process_worker,args=(str(Path(tmp)/'rules.json'),start,release,counter,out,booted[i])) for i in range(2)]

            try:

                for w in workers:w.start()

                # Windows spawn/import time is not cache-lock latency. Release

                # the contenders together only after both caches initialized.

                self.assertTrue(all(event.wait(15) for event in booted))

                start.set();deadline=time.monotonic()+5

                while counter.value==0 and time.monotonic()<deadline:time.sleep(.01)

                self.assertEqual(counter.value,1);time.sleep(.15);release.set()

                results=[out.get(timeout=5) for _ in workers]

                for w in workers:w.join(5)

                self.assertTrue(all(w.exitcode==0 for w in workers));self.assertTrue(all(x[0]=='READY' for x in results));self.assertEqual(counter.value,1)

            finally:

                release.set()

                for w in workers:

                    if w.is_alive():w.terminate();w.join(3)

                out.close()

    def test_stale_lock_removal_retries_fetch_in_same_cold_start(self):

        with tempfile.TemporaryDirectory() as tmp:

            path=Path(tmp)/'rules.json';calls=[];cache=RulesCache(path,lambda:calls.append(1) or list(rules_fixture().values()))

            lock=path.with_suffix('.refresh.lock');lock.mkdir();os.utime(lock,(time.time()-121,time.time()-121))

            self.assertTrue(cache.ensure()[0]);self.assertEqual(calls,[1]);self.assertFalse(lock.exists())

    def test_abandoned_owner_without_publication_allows_waiter_to_fetch(self):

        with tempfile.TemporaryDirectory() as tmp:

            path=Path(tmp)/'rules.json';lock=path.with_suffix('.refresh.lock');lock.mkdir();calls=[]

            cache=RulesCache(path,lambda:calls.append(1) or list(rules_fixture().values()))

            with concurrent.futures.ThreadPoolExecutor(1) as pool:

                result=pool.submit(cache.ensure);time.sleep(.1);lock.rmdir();self.assertTrue(result.result(2)[0])

            self.assertEqual(calls,[1])

    def test_failed_fetch_cleans_lock_then_retry_recovers(self):

        with tempfile.TemporaryDirectory() as tmp:

            calls=[]

            def fetch():

                calls.append(1)

                if len(calls)==1:raise OSError('controlled transient failure')

                return list(rules_fixture().values())

            cache=RulesCache(Path(tmp)/'rules.json',fetch);self.assertTrue(cache.ensure()[0]);self.assertEqual(len(calls),2)

    def test_active_cold_lock_times_out_closed_without_duplicate_fetch(self):

        with tempfile.TemporaryDirectory() as tmp:

            path=Path(tmp)/'rules.json';cache=RulesCache(path,lambda:self.fail('lock owner active'));lock=path.with_suffix('.refresh.lock');lock.mkdir()

            started=time.monotonic()

            with self.assertRaisesRegex(ValueError,'unavailable'):cache.ensure(timeout_seconds=.15)

            self.assertLess(time.monotonic()-started,.5);self.assertTrue(lock.exists());self.assertFalse(path.exists())

    def test_warm_expired_snapshot_returns_immediately_under_owned_refresh_lock(self):

        with tempfile.TemporaryDirectory() as tmp:

            path=Path(tmp)/'rules.json';cache=RulesCache(path,lambda:list(rules_fixture().values()));cache.ensure();old=cache.snapshot;cache.snapshot=(*old[:2],time.time()-7201);lock=path.with_suffix('.refresh.lock');lock.mkdir()

            cache.fetcher=lambda:self.fail('warm ensure must not fetch');started=time.monotonic();self.assertIs(cache.ensure(),cache.snapshot);self.assertLess(time.monotonic()-started,.05)


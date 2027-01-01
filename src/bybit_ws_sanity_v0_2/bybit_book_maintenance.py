"""Nonblocking Bybit maintenance; one bounded control batch, ACK + update proof."""

import time

from datetime import datetime, timezone





def utc():

    return datetime.now(timezone.utc).isoformat()





class BookMaintenance:

    def __init__(self, symbols, config, books, depths, logger, *, started=None):

        self.symbols = sorted(set(symbols))

        self.books, self.depths, self.logger = books, depths, logger

        self.age = float(config.get('max_data_age_seconds',20))

        self.sweep = float(config.get('depth20_maintenance_interval_seconds',20))

        self.targeted_limit = int(config.get('depth1000_max_targeted_recoveries',25))

        self.ratio = float(config.get('stale_book_ratio_for_refresh',.4))

        self.timeout = float(config.get('depth20_recovery_update_timeout_seconds',5))

        self.retry_initial = float(config.get('depth20_recovery_retry_initial_seconds',60))

        self.retry_max = float(config.get('depth20_recovery_retry_max_seconds',300))

        self.interval = float(config.get('websocket_preventive_maintenance_interval_seconds',3600))

        self.preventive_ratio = float(config.get('websocket_preventive_stale_ratio_for_full_recovery',.1))

        started = time.monotonic() if started is None else started

        self.next_check,self.next_preventive = started+self.sweep,started+self.interval

        self.pending,self.commands,self.ticker_pending,self.ticker_commands = set(),set(),set(),set()

        self.attempts,self.next_allowed,self.proof,self.controls = {},{},{},{}

        self.lease=set();self.started=None;self.had_timeout=False

        self.hourly_due=set()

        self.bulk_next_allowed=0.0;self.bulk_attempts=0

        self.ticker_attempts,self.ticker_next_allowed={},{}

        self.state=dict(state='IDLE',source='BYBIT_LEVEL1_AND_DEPTH1000',depth20_recovery_mode='NONE',

            depth20_recovery_state='IDLE',depth20_recovery_pending=0,preventive_interval_seconds=self.interval,

            preventive_trigger_percent=self.preventive_ratio*100,

            depth20_control_ack_pending=0,depth20_control_ack_failed=0)



    def _sync(self,now):

        self.state['depth20_recovery_pending']=len(self.pending)+len(self.ticker_pending)

        self.state['depth20_recovery_backoff_symbols']=sum(t>now for t in list(self.next_allowed.values())+list(self.ticker_next_allowed.values()))

        self.state['depth20_control_ack_pending']=len(self.controls)

        self.state['depth20_bulk_retry_attempts']=self.bulk_attempts

        self.state['depth20_bulk_retry_seconds']=max(0.0,self.bulk_next_allowed-now)



    def poll(self,now,wall):

        from ws_price_qty_sanity import (stale_or_missing_symbols,depth20_recovery_mode,

            depth20_recovery_eligible_symbols,preventive_full_recovery_required)

        for key,proof in list(self.proof.items()):

            if now-proof['sent']>=self.timeout:self._failed(key,now)

        for request,value in list(self.controls.items()):

            if not value['keys'].intersection(self.lease):self.controls.pop(request)

        self._sync(now)

        if self.started is not None and not self.pending and not self.ticker_pending:

            self._finish(now,'TIMEOUT_BACKOFF' if self.had_timeout else 'SUCCESS')

        if now<self.next_check and now<self.next_preventive:return

        stale=stale_or_missing_symbols(self.symbols,self.depths,wall,self.age)

        eligible=depth20_recovery_eligible_symbols(stale,self.next_allowed,now)

        percent=len(stale)/max(1,len(self.symbols))*100

        self.state['depth20_current_maintenance_affected_percent']=percent

        mode=depth20_recovery_mode(len(stale),len(self.symbols),self.ratio)

        ticker_targets=[]

        if now>=self.next_preventive:

            ticker_stale=stale_or_missing_symbols(self.symbols,self.books,wall,self.age)

            ticker_full=preventive_full_recovery_required(len(ticker_stale),len(self.symbols),self.preventive_ratio)

            depth_full=preventive_full_recovery_required(len(stale),len(self.symbols),self.preventive_ratio)

            self.state.update(last_preventive_check_at_utc=utc(),

                last_preventive_book_ticker_stale_percent=len(ticker_stale)/max(1,len(self.symbols))*100,

                last_preventive_depth20_stale_percent=percent,

                last_preventive_actions=f'ticker={ticker_full} depth={depth_full}')

            self.next_preventive=now+self.interval

            if ticker_full or depth_full:

                if ticker_full:self.hourly_due.add('ticker')

                if depth_full:self.hourly_due.add('depth')

            self.logger.info('WS HOURLY PREVENTIVE ticker=%s depth=%s source=BACKGROUND',ticker_full,depth_full)

        if not self.pending and not self.ticker_pending:

            if self.hourly_due:

                mode='HOURLY_BULK'

                targets=self.symbols if 'depth' in self.hourly_due else ()

                ticker_targets=self.symbols if 'ticker' in self.hourly_due else ()

                self.hourly_due.clear()

            elif mode=='BULK' and now>=self.bulk_next_allowed:targets=self.symbols if eligible else ()

            elif mode=='BULK':

                mode='INDIVIDUAL';targets=eligible[:self.targeted_limit]

            else:

                mode='INDIVIDUAL'

                targets=eligible[:self.targeted_limit]

            if targets or ticker_targets:

                self.state['depth20_maintenance_affected_percent']=percent

                self._start(targets,ticker_targets,mode,now,f'maintenance affected {percent:.2f}%')

        self.next_check=now+self.sweep



    def _start(self,targets,ticker_targets,mode,now,cause):

        self.started,self.had_timeout=now,False

        self.operation_error=None

        self.pending.update(targets);self.commands.update(targets)

        self.ticker_pending.update(ticker_targets);self.ticker_commands.update(ticker_targets)

        for s in targets:self.depths.pop(s,None)

        for s in ticker_targets:self.books.pop(s,None)

        self.state.update(state='RUNNING',depth20_recovery_mode=mode,depth20_recovery_state='RUNNING',

            depth20_recovery_cause=cause,last_depth20_recovery_result='RUNNING')

        self._sync(now)

        self.logger.info('DEPTH1000 RECOVERY mode=%s pending=%d cause=%s source=BACKGROUND',mode,len(self.pending)+len(self.ticker_pending),cause)



    def take(self,group,source='depth'):

        if self.lease:return []

        commands=self.commands if source=='depth' else self.ticker_commands

        targets=sorted(commands.intersection(group))[:10];commands.difference_update(targets)

        self.lease={(source,s) for s in targets}

        return targets



    def control_sent(self,request,symbols,source,operation,generation,now):

        keys={(source,s) for s in symbols}

        self.controls[request]=dict(keys=keys,operation=operation)

        if operation=='subscribe':

            for key in keys:self.proof[key]=dict(sent=now,generation=generation,ack=False)

        self._sync(now)



    def control_ack(self,request,accepted,now):

        value=self.controls.pop(request,None)

        if value is None:return

        if not accepted:

            self.state['depth20_control_ack_failed']+=1

            self.operation_error='CONTROL_ACK_FAILED'

            for key in value['keys']:self._failed(key,now)

        elif value['operation']=='subscribe':

            for key in value['keys']:

                if key in self.proof:self.proof[key]['ack']=True

        self._sync(now)



    def snapshot_received(self,symbol,now,generation=None,source='depth'):

        key=(source,symbol);proof=self.proof.get(key)

        if proof is None or generation!=proof['generation'] or not proof['ack']:return False

        if any(key in c['keys'] for c in self.controls.values()):return False

        self.proof.pop(key);self.lease.discard(key)

        (self.pending if source=='depth' else self.ticker_pending).discard(symbol)

        attempts=self.attempts if source=='depth' else self.ticker_attempts

        allowed=self.next_allowed if source=='depth' else self.ticker_next_allowed

        attempts.pop(symbol,None);allowed.pop(symbol,None)

        self._sync(now)

        if not self.pending and not self.ticker_pending and self.started is not None:

            self._finish(now,'TIMEOUT_BACKOFF' if self.had_timeout else 'SUCCESS')

        return True



    def _failed(self,key,now):

        from ws_price_qty_sanity import depth20_recovery_backoff_seconds

        source,symbol=key;self.proof.pop(key,None);self.lease.discard(key)

        (self.pending if source=='depth' else self.ticker_pending).discard(symbol)

        (self.depths if source=='depth' else self.books).pop(symbol,None)

        attempts=self.attempts if source=='depth' else self.ticker_attempts

        allowed=self.next_allowed if source=='depth' else self.ticker_next_allowed

        attempts[symbol]=attempts.get(symbol,0)+1

        allowed[symbol]=now+depth20_recovery_backoff_seconds(attempts[symbol],self.retry_initial,self.retry_max)

        self.had_timeout=True



    def request_invalid(self,symbol,source,now):

        """Coalesce a corrupt book into the same bounded recovery scheduler."""

        if symbol not in self.symbols:return False

        pending=self.pending if source=='depth' else self.ticker_pending

        allowed=self.next_allowed if source=='depth' else self.ticker_next_allowed

        if symbol in pending or now<allowed.get(symbol,0):return False

        if len(self.pending)+len(self.ticker_pending)>=self.targeted_limit:return False

        if self.started is None:

            self._start([symbol] if source=='depth' else [],[symbol] if source=='ticker' else [],'INDIVIDUAL',now,'invalid '+source+' book')

        else:

            pending.add(symbol)

            (self.commands if source=='depth' else self.ticker_commands).add(symbol)

            self._sync(now)

        return True



    def _finish(self,now,result):

        duration=round((now-self.started)*1000,1);stamp=utc()

        result=self.operation_error or result

        state='ERROR' if self.operation_error else 'IDLE'

        self.state.update(state=state,depth20_recovery_state=state,last_depth20_recovery_at_utc=stamp,

            last_depth20_recovery_duration_ms=duration,last_depth20_recovery_result=result)

        if self.state['depth20_recovery_mode'] in ('BULK','HOURLY_BULK'):

            if self.had_timeout:

                self.bulk_attempts+=1

                self.bulk_next_allowed=now+max(self.interval,self.retry_max)

                result='PARTIAL_TIMEOUT_BACKOFF'

                self.state['last_depth20_recovery_result']=result

            else:

                self.bulk_attempts=0;self.bulk_next_allowed=0.0

            self.state.update(last_bulk_refresh_at_utc=stamp,last_bulk_refresh_duration_ms=duration,last_bulk_refresh_result=result)

        self.logger.info('DEPTH1000 RECOVERY result=%s elapsed_ms=%.1f source=BACKGROUND',result,duration)

        self.started=None


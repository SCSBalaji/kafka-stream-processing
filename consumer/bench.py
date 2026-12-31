"""Step 9. Write once, replay the identical three partitions per group."""
import argparse, csv, json, logging, multiprocessing as mp, time, uuid
from pathlib import Path
from kafka import KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from psycopg2.pool import SimpleConnectionPool
import consumer as c

clock = time.monotonic
logging.getLogger('kafka').setLevel(logging.WARNING)


def worker(topic, group):
    # Each spawned process gets its own copy of the Step 8 module.
    c.KAFKA_TOPIC, c.KAFKA_CONSUMER_GROUP_ID, c.DLQ = topic, group, topic+'-dlq'
    def isolated_pool(*args, **kw):
        kw['options'] = '-c search_path=' + group + ' -c statement_timeout=15000'
        return SimpleConnectionPool(*args, **kw)
    c.SimpleConnectionPool = isolated_pool
    logging.getLogger().setLevel(logging.WARNING)
    c.main()


def payload(row):
    obj = {}
    for key in c.FIELDS:
        v = row[key]
        if key in ('light','motion'):
            v = {'true':True,'false':False,'1':True,'0':False}[v.lower().strip()]
        elif key != 'device':
            v = float(v)
        obj[key] = v
    raw = json.dumps(obj, allow_nan=False).encode()
    c.decode(raw)
    return raw, (obj['ts'], obj['device'])


def publish(topic, limit):
    p = KafkaProducer(bootstrap_servers=c.KAFKA_BROKER_URL, batch_size=32768,
                      linger_ms=20, compression_type='gzip', acks='all', retries=10)
    keys, pending = set(), []
    ends = [0,0,0]
    def confirm():
        for f in pending:
            m = f.get(timeout=90)
            if m.offset != ends[m.partition]:
                raise RuntimeError('Unexpected offset. Discarding this run.')
            ends[m.partition] += 1
        pending.clear()
    try:
        p.partitions_for(topic)
        start = clock()
        with open('/input/iot_telemetry_data.csv',encoding='utf-8-sig',newline='') as src:
            for i,row in enumerate(csv.DictReader(src)):
                if limit and i >= limit:
                    break
                raw,key = payload(row)
                keys.add(key)
                pending.append(p.send(topic, raw, partition=i%3))
                if len(pending)==5000:
                    confirm()
        confirm()
        if min(ends)==0:
            raise ValueError('Need at least three records')
        return ends,len(keys),clock()-start
    finally:
        p.close(timeout=10)


def lag(topic,ends,offsets):
    return sum(end-max(0,offsets[tp].offset if tp in offsets else 0)
               for tp,end in ((TopicPartition(topic,i),v) for i,v in enumerate(ends)))


def replay(admin,cur,topic,group,n,ends,unique):
    cur.execute(f'CREATE SCHEMA {group}')
    procs=[]
    try:
        cur.execute(f'CREATE TABLE {group}.telemtry_data (LIKE public.telemtry_data INCLUDING ALL)')
        start=clock()
        for _ in range(n):
            proc=mp.get_context('spawn').Process(target=worker,args=(topic,group))
            proc.start()
            procs.append(proc)
        next_log=0
        members=0
        while True:
            if any(not p.is_alive() for p in procs):
                raise RuntimeError('Worker exited. See traceback above.')
            offsets=admin.list_consumer_group_offsets(group)
            left=lag(topic,ends,offsets)
            elapsed=clock()-start
            if elapsed>=next_log or left==0:
                state=admin.describe_consumer_groups([group])[0]
                members=len(state.members)
                print(f'{group}: {elapsed:.1f}s members={members} lag={left}',flush=True)
                next_log=elapsed+10
            if left==0:
                break
            if elapsed>1800:
                raise TimeoutError('Replay exceeded 30 minutes')
            time.sleep(1)
        cur.execute(f'SELECT count(*) FROM {group}.telemtry_data')
        rows=cur.fetchone()[0]
        if rows!=unique or members!=n:
            raise RuntimeError(f'Invalid run: {rows}/{unique} unique rows, {members}/{n} members')
        return elapsed,rows
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.join(10)
        cur.execute(f'DROP TABLE IF EXISTS {group}.telemtry_data')
        cur.execute(f'DROP SCHEMA {group}')


def main():
    a=argparse.ArgumentParser()
    a.add_argument('--limit',type=int,default=0)
    a.add_argument('--rounds',type=int,choices=range(1,11),default=1)
    args=a.parse_args()
    topic='bench_'+uuid.uuid4().hex[:12]
    print('Benchmark:',topic,flush=True)
    db=c.psycopg2.connect(host=c.POSTGRES_HOST,dbname=c.POSTGRES_DB,user=c.POSTGRES_USER,
                          password=c.POSTGRES_PASSWORD,connect_timeout=5)
    db.autocommit=True
    admin=KafkaAdminClient(bootstrap_servers=c.KAFKA_BROKER_URL)
    names=[topic,topic+'-dlq']
    admin.create_topics([NewTopic(t,3,3,topic_configs={'retention.ms':'86400000'}) for t in names])
    try:
        ends,unique,secs=publish(topic,args.limit)
        count=sum(ends)
        print(f'Acknowledged={count}, unique={unique}, publish={secs:.2f}s, {count/secs:.1f} msg/s',flush=True)
        path=Path('/results')/(topic+'.csv')
        with path.open('w',newline='') as out,db.cursor() as cur:
            writer=csv.writer(out)
            writer.writerow('round consumers messages unique_rows publish_s publish_msg_s drain_s consume_msg_s db_rows_s serial_total_s final_lag'.split())
            for r in range(args.rounds):
                for i in range(3):
                    n=(r+i)%3+1
                    group=f'{topic}_r{r+1}_c{n}'
                    elapsed,rows=replay(admin,cur,topic,group,n,ends,unique)
                    writer.writerow([r+1,n,count,rows,*[round(x,3) for x in
                        (secs,count/secs,elapsed,count/elapsed,rows/elapsed,secs+elapsed)],0])
                    out.flush()
                    print(f'PASS {n} consumers: {elapsed:.2f}s, {count/elapsed:.1f} msg/s, {rows/elapsed:.1f} rows/s',flush=True)
        print('Results: benchmark-results/'+path.name)
    finally:
        db.close()
        admin.delete_topics(names)
        admin.close()


if __name__=='__main__':
    main()

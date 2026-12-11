import json, time, statistics, sys
from datetime import datetime, timezone
import boto3
from pyspark.sql import SparkSession, functions as F
from pyspark import StorageLevel
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext

BUCKET='tradesignal-data-lake-2026'
ROOT='s3://'+BUCKET+'/'
RUN=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
PREFIX='temp/benchmarks/'+RUN+'/'
REPORT='reports/benchmarks/'+RUN+'/'
REPS=3
sc=SparkContext.getOrCreate()
gc=GlueContext(sc)
spark=gc.spark_session
job=Job(gc)
job.init(getResolvedOptions(sys.argv,['JOB_NAME'])['JOB_NAME'],getResolvedOptions(sys.argv,['JOB_NAME']))
s3=boto3.client('s3')
spark.conf.set('spark.sql.adaptive.enabled','false')
spark.conf.set('spark.sql.autoBroadcastJoinThreshold','-1')
spark.conf.set('spark.sql.shuffle.partitions','48')
spark.conf.set('spark.sql.parquet.compression.codec','snappy')
results=[]
plans={}

def save(name,obj):
    s3.put_object(Bucket=BUCKET,Key=REPORT+name,Body=json.dumps(obj,indent=2,default=str).encode(),ContentType='application/json')

def size(path):
    objects=[o for p in s3.get_paginator('list_objects_v2').paginate(Bucket=BUCKET,Prefix=PREFIX+path+'/') for o in p.get('Contents',[]) if o['Key'].split('/')[-1].startswith('part-')]
    return {'bytes':sum(o['Size'] for o in objects),'files':len(objects)}

def aggregate(df):
    return df.agg(F.count('*').alias('n'),F.sum(F.col('close_price').cast('decimal(28,8)')).alias('sum_close'),F.sum(F.col('volume').cast('decimal(30,0)')).alias('sum_volume'))

def measure(exp,variant,rep,build):
    label=f'{exp}/{variant}/{rep}'
    sc.setJobGroup(label,label)
    start=time.perf_counter()
    q=build()
    rows=[r.asDict() for r in q.collect()]
    elapsed=time.perf_counter()-start
    plan=q._jdf.queryExecution().executedPlan().toString()
    plans[label]=plan
    results.append({'experiment':exp,'variant':variant,'repetition':rep,'seconds':elapsed,'result':rows,'job_group':label,'spark_job_ids':list(sc.statusTracker().getJobIdsForGroup(label))})
    sc.clearJobGroup() if hasattr(sc,'clearJobGroup') else sc.setLocalProperty('spark.jobGroup.id',None)
    save('measurements.json',results)
    print(label,elapsed,rows,flush=True)
    return rows

def compare(exp, a, b):
    for rep in range(1,REPS+1):
        order=[('baseline',a),('optimized',b)] if rep%2 else [('optimized',b),('baseline',a)]
        out={v:measure(exp,v,rep,fn) for v,fn in order}
        if out['baseline']!=out['optimized']:
            raise RuntimeError('Result mismatch: '+exp)

try:
    src=spark.read.parquet(ROOT+'silver/stock_prices/').where(F.col('year').cast('int').between(2006,2026)).select('ticker','trade_date','close_price','volume',F.col('year').cast('int').alias('year'))
    # Identical projected data and initial distribution for all layouts.
    src=src.repartition(48).persist(StorageLevel.DISK_ONLY)
    n=src.count()
    if n!=26518511: raise RuntimeError(f'Unexpected source count {n}')
    paths={k:ROOT+PREFIX+k+'/' for k in ['csv','parquet','partitioned']}
    src.write.mode('errorifexists').option('header','true').option('compression','none').csv(paths['csv'])
    src.write.mode('errorifexists').parquet(paths['parquet'])
    src.write.mode('errorifexists').partitionBy('year').parquet(paths['partitioned'])
    schema=src.schema
    src.unpersist(blocking=True)
    storage={k:size(k) for k in paths}
    save('storage.json',storage)
    def csv(): return spark.read.option('header','true').schema(schema).csv(paths['csv'])
    def pq(): return spark.read.parquet(paths['parquet'])
    def part(): return spark.read.parquet(paths['partitioned'])
    # Warm-up, not included in measured timings.
    aggregate(csv()).collect(); aggregate(pq()).collect(); aggregate(part().where('year = 2025')).collect()
    compare('01_csv_vs_parquet',lambda:aggregate(csv()),lambda:aggregate(pq()))
    compare('02_partitioning',lambda:aggregate(pq().where('year = 2025')),lambda:aggregate(part().where('year = 2025')))
    # Cache experiment: same query repeated; separately report materialization cost.
    cached=pq().persist(StorageLevel.MEMORY_AND_DISK)
    start=time.perf_counter(); cached.count(); cache_seconds=time.perf_counter()-start
    # Avoid Spark substituting cached plan for baseline: read equivalent partitioned copy.
    # Instead unpersist/rebuild for each paired repetition using identical unpartitioned input.
    cached.unpersist(blocking=True)
    cache_build=[]
    for rep in range(1,REPS+1):
        out={}
        for variant in (['baseline','optimized'] if rep%2 else ['optimized','baseline']):
            if variant=='baseline':
                out[variant]=measure('03_cache',variant,rep,lambda:aggregate(pq()))
            else:
                cached=pq().persist(StorageLevel.MEMORY_AND_DISK)
                start=time.perf_counter(); cached.count(); cache_build.append(time.perf_counter()-start)
                out[variant]=measure('03_cache',variant,rep,lambda:aggregate(cached))
                cached.unpersist(blocking=True)
        if out['baseline']!=out['optimized']: raise RuntimeError('Cache result mismatch')
    # Use unique SPY dates as a small dimension, avoiding assumptions about calendar schema.
    dim=spark.read.parquet(ROOT+'silver/market_benchmark/').select('trade_date').distinct()
    def join_query(broadcast):
        fact=pq()
        d=F.broadcast(dim) if broadcast else dim.hint('MERGE')
        if not broadcast: fact=fact.hint('MERGE')
        return aggregate(fact.join(d,'trade_date','inner'))
    join_query(False).collect(); join_query(True).collect()
    compare('04_join_strategy',lambda:join_query(False),lambda:join_query(True))
    for r in results:
        if r['experiment']=='04_join_strategy':
            expected='BroadcastHashJoin' if r['variant']=='optimized' else 'SortMergeJoin'
            if expected not in plans[r['job_group']]: raise RuntimeError('Unexpected join plan: '+r['job_group'])
    summary=[]
    for exp in sorted(set(r['experiment'] for r in results)):
        a=[r['seconds'] for r in results if r['experiment']==exp and r['variant']=='baseline']
        b=[r['seconds'] for r in results if r['experiment']==exp and r['variant']=='optimized']
        x,y=statistics.median(a),statistics.median(b)
        summary.append({'experiment':exp,'baseline_seconds':a,'optimized_seconds':b,'baseline_median_seconds':x,'optimized_median_seconds':y,'speedup':x/y,'time_reduction_pct':100*(1-y/x)})
    save('physical_plans.json',plans)
    save('benchmark_summary.json',{'status':'PASSED','run_id':RUN,'source_rows':n,'repetitions':REPS,'storage':storage,'cache_materialization_seconds':cache_build,'initial_cache_warmup_seconds':cache_seconds,'experiments':summary,'limitations':['Spark timings exclude dataset preparation and cache materialization; cache build reported separately.','Athena scanned bytes and Spark shuffle metrics must be collected separately.','Partitioned layout has different file counts; measured effect includes layout overhead.','Temporary benchmark data retained for Athena experiments.']})
    job.commit()
    print('REPORT:',ROOT+REPORT+'benchmark_summary.json',flush=True)
except Exception as e:
    save('failure.json',{'status':'FAILED','error':str(e),'completed_measurements':len(results)})
    save('physical_plans.json',plans)
    raise

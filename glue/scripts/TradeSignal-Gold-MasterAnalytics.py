import sys, json, hashlib, time, boto3
from datetime import datetime, timezone
from pyspark.context import SparkContext
from pyspark.sql import functions as F, Window
from pyspark.storagelevel import StorageLevel
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
gc = GlueContext(SparkContext.getOrCreate()); spark = gc.spark_session
job = Job(gc); job.init(args['JOB_NAME'], args)
for k,v in {'spark.sql.session.timeZone':'UTC','spark.sql.ansi.enabled':'false','spark.sql.adaptive.enabled':'true','spark.sql.shuffle.partitions':'256','spark.sql.parquet.compression.codec':'snappy','spark.sql.parquet.datetimeRebaseModeInRead':'CORRECTED','spark.sql.parquet.datetimeRebaseModeInWrite':'CORRECTED','spark.sql.parquet.int96RebaseModeInRead':'CORRECTED','spark.sql.parquet.int96RebaseModeInWrite':'CORRECTED'}.items(): spark.conf.set(k,v)
B='tradesignal-data-lake-2026'; s3=boto3.client('s3',region_name='us-east-2')
RUN=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ'); START=time.time(); VERSION='master-v1.1'
ROOT='reports/gold/master_analytics/'; H=[1,7,30,90]
I='silver/insider_transactions/'; T='silver/institutional_holdings/'; M='silver/reference_data/cusip_provisional_price_mapping/'; R='gold/stock_returns/'; C='gold/trading_calendar/'
A='gold/insider_analytics/'; Q='gold/institutional_quarterly_positions/'; D='gold/institutional_holdings_changes/'; E='gold/institutional_return_analytics/'; K='gold/insider_clusters/'; S='gold/combined_signals/'; G='gold/dashboard_aggregations/'
report={'run_id':RUN,'version':VERSION,'status':'RUNNING','stages':{},'limitations':['Historical security identity and price adjustment unverified','Original insider filings only; amended filings and original filings with identifiable amendments excluded conservatively','Institutional manager-quarter groups with amendments or multiple original reports excluded','Institutional exits require an eligible consecutive manager report; no missing filing treated as exit','13F share changes not adjusted for splits; value units not used for change classification','Filing date only: baseline is next observed SPY session close','Combined signals are same-session co-occurrences, not causal or predictive evidence','Sector analysis unavailable without validated sector reference']}
def log(x): print(x,flush=True)
def uri(p): return f's3://{B}/{p}'
def read(p): return spark.read.parquet(uri(p))
def put(p,x): s3.put_object(Bucket=B,Key=p,Body=json.dumps(x,default=str,indent=2).encode(),ContentType='application/json',ServerSideEncryption='AES256')
def manifest(p):
    a=[]
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=B,Prefix=p):
        for o in page.get('Contents',[]):
            if o['Key'].endswith('.parquet'): a.append((o['Key'],o['Size'],o['ETag'],str(o['LastModified'])))
    if not a: raise RuntimeError('No Parquet objects: '+p)
    return hashlib.sha256(json.dumps(sorted(a)).encode()).hexdigest()
def pick(df,*names):
    lookup={x.lower():x for x in df.columns}
    for n in names:
        if n.lower() in lookup: return F.col(lookup[n.lower()])
    raise RuntimeError(f'Missing any of {names}; available: {df.columns}')
def norm(c): return F.regexp_replace(F.upper(F.trim(c.cast('string'))),r'\.US$','')
def cik(c): return F.lpad(F.trim(c.cast('string')),10,'0')
def flag(c): return F.lower(c.cast('string')).isin('true','1','y','yes')
def date(c): return c.cast('date')
def ntrue(c): return F.sum(F.when(c,1).otherwise(0))
def write(df,p,partition=None):
    df=df.persist(StorageLevel.DISK_ONLY); n=df.count()
    w=(df.repartition(64,partition) if partition else df.coalesce(32)).write.mode('overwrite').option('compression','snappy')
    if partition: w=w.partitionBy(partition)
    w.parquet(uri(p)); actual=read(p).count(); df.unpersist()
    if actual!=n: raise RuntimeError(f'Row mismatch {p}: {n} != {actual}')
    return n

def stage(name,inputs,outputs,fn):
    log('START '+name); fingerprint={p:manifest(p) for p in inputs}; key=ROOT+'checkpoints/'+name+'.json'
    try: old=json.loads(s3.get_object(Bucket=B,Key=key)['Body'].read())
    except s3.exceptions.NoSuchKey: old={}
    if (old.get('version')==VERSION or (name=='01_insider' and old.get('version')=='master-v1.0')) and old.get('inputs')==fingerprint:
        try: same=old['outputs']=={p:manifest(p) for p in outputs}
        except RuntimeError: same=False
        if same:
            report['stages'][name]={**old,'execution':'REUSED'}; log('REUSED '+name); return
    metrics=fn(); current={p:manifest(p) for p in outputs}
    if fingerprint!={p:manifest(p) for p in inputs}: raise RuntimeError('Inputs changed during '+name)
    record={'version':VERSION,'inputs':fingerprint,'outputs':current,'metrics':metrics,'execution':'COMPLETED'}
    put(key,record); report['stages'][name]=record; put(ROOT+RUN+'/validation_summary.json',report)

def calendar_lookup():
    cal=read(C).select('trade_date').distinct()
    # Each calendar date maps to the strictly following market session.
    days=spark.sql("SELECT explode(sequence(to_date('2006-01-01'),to_date('2026-12-31'),interval 1 day)) AS filing_date")
    w=Window.orderBy('filing_date').rowsBetween(1,Window.unboundedFollowing)
    return days.join(cal,days.filing_date==cal.trade_date,'left').withColumn('event_date',F.min('trade_date').over(w)).select('filing_date','event_date')
def returns():
    return read(R).filter(F.col('year')>=2006).select('ticker',F.col('trade_date').alias('event_date'),*[f'{kind}_{h}d' for h in H for kind in ['stock_return','market_return','abnormal_return','return_status']])
def attach(df):
    n=df.count(); out=df.join(F.broadcast(calendar_lookup()),'filing_date','left').join(returns(),['ticker','event_date'],'left')
    # Caller checks persisted output count against this count.
    return out,n

def insider():
    x=read(I); log('Insider schema: '+str(x.columns))
    z=x.select(pick(x,'accession_number').alias('accession'),pick(x,'transaction_id').cast('string').alias('transaction_id'),cik(pick(x,'issuer_cik','issuercik')).alias('issuer_cik'),norm(pick(x,'issuer_ticker','issuer_trading_symbol','issuertradingsymbol','ticker')).alias('ticker'),date(pick(x,'filing_date')).alias('filing_date'),date(pick(x,'transaction_date','trans_date')).alias('transaction_date'),pick(x,'transaction_code','trans_code').alias('direction'),pick(x,'transaction_value').cast('double').alias('transaction_value'),flag(pick(x,'analytics_candidate','is_analytics_candidate')).alias('candidate'),flag(pick(x,'is_amendment','is_amended_filing')).alias('amended'),pick(x,'document_type','form_type').alias('form_type'))
    # Original date is sourced from submission table, not inferred from transaction date.
    sub=read('silver/sec_insider_345/submission/')
    amendments=sub.filter(F.upper(pick(sub,'document_type')).endswith('/A')).select(cik(pick(sub,'issuercik','issuer_cik')).alias('issuer_cik'),date(pick(sub,'date_of_orig_sub')).alias('filing_date')).filter(F.col('filing_date').isNotNull()).distinct().withColumn('known_amendment',F.lit(True))
    z=z.join(amendments,['issuer_cik','filing_date'],'left').withColumn('known_amendment',F.coalesce('known_amendment',F.lit(False)))
    z=z.withColumn('eligibility',F.when(~F.coalesce('candidate',F.lit(False)),'NOT_CANDIDATE').when(F.col('amended')|F.col('known_amendment'),'AMENDMENT_EXCLUDED').when(~F.col('form_type').isin('4','5'),'FORM_EXCLUDED').when((F.col('transaction_date')<F.lit('1900-01-01').cast('date'))|(F.col('transaction_date')>F.col('filing_date')),'DATE_EXCLUDED').otherwise('ELIGIBLE'))
    counts={r['eligibility']:r['count'] for r in z.groupBy('eligibility').count().collect()}
    if sum(counts.values())!=10111543: raise RuntimeError('Insider source reconciliation failed')
    eligible=z.filter(F.col('eligibility')=='ELIGIBLE').drop('candidate','amended','known_amendment')
    # Remove exact duplicates only; ambiguous transaction keys excluded.
    eligible=eligible.dropDuplicates(); w=Window.partitionBy('accession','transaction_id'); eligible=eligible.withColumn('_n',F.count('*').over(w)).filter(F.col('_n')==1).drop('_n')
    out,n=attach(eligible); out=out.withColumn('year',F.year('filing_date')).withColumn('identity_status',F.lit('FILING_TICKER_UNVERIFIED'))
    actual=write(out,A,'year'); assert actual==n
    return {'source_rows':sum(counts.values()),'eligibility':counts,'output_rows':actual,'eligible_duplicates_or_conflicts_removed':counts.get('ELIGIBLE',0)-n}

def institutional():
    x=read(T); log('Institutional schema: '+str(x.columns))
    # Use all holding rows to identify report-level ambiguity before filtering positions.
    z=x.select(pick(x,'accession_number').alias('accession'),cik(pick(x,'manager_cik','cik','cik_normalized')).alias('manager_cik'),date(pick(x,'report_date','period_of_report','periodofreport_parsed','period_of_report_parsed')).alias('report_date'),date(pick(x,'filing_date','filing_date_parsed')).alias('filing_date'),pick(x,'submissiontype','submission_type','form_type').alias('form_type'),flag(pick(x,'is_amended_filing','is_amendment')).alias('amended'),F.upper(F.trim(pick(x,'cusip_normalized','cusip'))).alias('cusip'),pick(x,'position_type').alias('position_type'),pick(x,'sshprnamt_numeric','shares','shares_or_principal').cast('decimal(38,6)').alias('shares'),flag(pick(x,'analytics_candidate','is_analytics_candidate')).alias('candidate'))
    z=z.persist(StorageLevel.DISK_ONLY); total=z.count(); assert total==124012468
    filings=z.select('accession','manager_cik','report_date','filing_date','form_type','amended').distinct()
    # Strictly exclude ambiguous manager-quarter filings, including amendments.
    filings=filings.filter(F.col('report_date').between('2013-03-31','2026-06-30') & (F.col('report_date')==F.last_day('report_date')) & F.month('report_date').isin(3,6,9,12))
    good=filings.groupBy('manager_cik','report_date').agg(F.count('*').alias('filings'),F.max(F.when(F.col('amended')| (F.col('form_type')!='13F-HR'),1).otherwise(0)).alias('bad')).filter((F.col('filings')==1)&(F.col('bad')==0)).select('manager_cik','report_date').join(filings,['manager_cik','report_date'])
    good=good.select('accession','manager_cik','report_date','filing_date').persist(StorageLevel.MEMORY_AND_DISK)
    positions=z.join(good.select('accession'),'accession','inner').filter(F.col('candidate') & (F.col('position_type')=='SHARES') & F.col('shares').isNotNull() & (F.col('shares')>=0))
    # Aggregate reported share lines per manager, quarter and CUSIP; not beneficial ownership.
    pos=positions.groupBy('manager_cik','report_date','filing_date','cusip').agg(F.sum('shares').alias('shares'),F.count('*').alias('holding_lines')).withColumn('year',F.year('report_date'))
    pn=write(pos,Q,'year'); z.unpersist()
    # Compare only consecutive eligible reports; use observed positions on both sides.
    prev=good.select('manager_cik',F.add_months('report_date',3).alias('_next'),F.col('report_date').alias('previous_report_date'))
    pairs=good.alias('current').join(prev.alias('prior'),
        (F.col('current.manager_cik')==F.col('prior.manager_cik')) &
        (F.col('current.report_date')==F.last_day(F.col('prior._next'))),
        'inner').select(F.col('current.manager_cik').alias('manager_cik'),
        F.col('current.report_date').alias('report_date'),
        F.col('current.filing_date').alias('filing_date'),
        F.col('prior.previous_report_date').alias('previous_report_date'))
    p=read(Q).select('manager_cik','report_date','cusip','shares')
    curr=pairs.join(p,['manager_cik','report_date']).select('manager_cik','report_date','filing_date','previous_report_date','cusip',F.col('shares').alias('current_shares'))
    old=pairs.alias('a').join(p.alias('b'),(F.col('a.manager_cik')==F.col('b.manager_cik'))&(F.col('a.previous_report_date')==F.col('b.report_date'))).select('a.manager_cik','a.report_date','a.filing_date','a.previous_report_date','b.cusip',F.col('b.shares').alias('previous_shares'))
    keys=['manager_cik','report_date','filing_date','previous_report_date','cusip']
    changes=curr.join(old,keys,'full').fillna(0,subset=['current_shares','previous_shares']).withColumn('share_change',F.col('current_shares')-F.col('previous_shares')).withColumn('change_type',F.when((F.col('previous_shares')==0)&(F.col('current_shares')>0),'NEW').when((F.col('previous_shares')>0)&(F.col('current_shares')==0),'EXITED').when(F.col('share_change')>0,'INCREASED').when(F.col('share_change')<0,'REDUCED').otherwise('UNCHANGED')).withColumn('year',F.year('report_date'))
    dn=write(changes,D,'year'); good.unpersist()
    return {'source_rows':total,'quarterly_positions':pn,'quarterly_changes':dn,'change_counts':{r['change_type']:r['count'] for r in read(D).groupBy('change_type').count().collect()}}

def institutional_returns():
    x=read(M); log('CUSIP mapping schema: '+str(x.columns))
    m=x.select(F.upper(F.trim(pick(x,'cusip','cusip_normalized'))).alias('cusip'),norm(pick(x,'provisional_ticker','ticker','mapped_ticker','resolved_ticker','price_ticker')).alias('ticker')).filter(F.col('ticker').isNotNull()).distinct()
    if m.groupBy('cusip').count().filter('count > 1').count(): raise RuntimeError('Nonunique provisional CUSIP mapping')
    d=read(D).join(F.broadcast(m),'cusip','left').withColumn('identity_status',F.when(F.col('ticker').isNull(),'UNRESOLVED').otherwise('PROVISIONAL_CURRENT_MAPPING'))
    out,n=attach(d); actual=write(out,E,'year'); assert actual==n
    return {'output_rows':actual,'mapped_rows':read(E).filter(F.col('ticker').isNotNull()).count()}

def clusters():
    x=read(A).filter(F.col('event_date').isNotNull() & F.col('ticker').isNotNull())
    # Distinct filings, not distinct insiders; multi-owner filings cannot establish independent people.
    daily=x.groupBy('ticker','event_date').agg(F.countDistinct(F.when(F.col('direction')=='P',F.col('accession'))).alias('purchase_filings'),F.countDistinct(F.when(F.col('direction')=='S',F.col('accession'))).alias('sale_filings'),F.sum(F.when(F.col('direction')=='P',F.col('transaction_value')).otherwise(0)).alias('purchase_value'),F.sum(F.when(F.col('direction')=='S',F.col('transaction_value')).otherwise(0)).alias('sale_value'))
    cal=read(C).select(F.col('trade_date').alias('event_date'),'market_session_id'); daily=daily.join(F.broadcast(cal),'event_date')
    w=Window.partitionBy('ticker').orderBy('market_session_id').rangeBetween(-6,0)
    daily=daily.withColumn('purchase_filings_7_sessions',F.sum('purchase_filings').over(w)).withColumn('sale_filings_7_sessions',F.sum('sale_filings').over(w)).withColumn('purchase_cluster',F.col('purchase_filings_7_sessions')>=3).withColumn('sale_cluster',F.col('sale_filings_7_sessions')>=3).withColumn('year',F.year('event_date'))
    return {'output_rows':write(daily,K,'year')}

def combined():
    i=read(K).drop('year'); e=read(E).filter(F.col('ticker').isNotNull() & F.col('event_date').isNotNull())
    e=e.groupBy('ticker','event_date').agg(F.countDistinct(F.when(F.col('change_type').isin('NEW','INCREASED'),F.col('manager_cik'))).alias('increasing_managers'),F.countDistinct(F.when(F.col('change_type').isin('EXITED','REDUCED'),F.col('manager_cik'))).alias('decreasing_managers'))
    out=i.join(e,['ticker','event_date'],'inner').withColumn('same_direction_purchase',F.col('purchase_cluster')&(F.col('increasing_managers')>0)).withColumn('same_direction_sale',F.col('sale_cluster')&(F.col('decreasing_managers')>0)).join(returns(),['ticker','event_date'],'left').withColumn('year',F.year('event_date'))
    return {'output_rows':write(out,S,'year')}

def dashboard():
    results=[]
    for p,name,group in [(A,'INSIDER','direction'),(E,'INSTITUTIONAL','change_type'),(S,'COMBINED','same_direction_purchase')]:
        x=read(p).withColumn('event_year',F.year('event_date')).withColumn('category',F.col(group).cast('string'))
        metrics=[F.count('*').alias('records')]
        for h in H: metrics += [F.count(f'abnormal_return_{h}d').alias(f'observations_{h}d'),F.avg(f'abnormal_return_{h}d').alias(f'mean_abnormal_return_{h}d'),F.stddev_samp(f'abnormal_return_{h}d').alias(f'stddev_abnormal_return_{h}d')]
        results.append(x.groupBy('event_year','category').agg(*metrics).withColumn('dataset',F.lit(name)))
    out=results[0].unionByName(results[1]).unionByName(results[2]); return {'output_rows':write(out,G)}

try:
    for p in [I,T,M,R,C]: log(p+' schema: '+str(read(p).columns))
    stage('01_insider',[I,'silver/sec_insider_345/submission/',R,C],[A],insider)
    stage('02_institutional',[T],[Q,D],institutional)
    stage('03_institutional_returns',[D,M,R,C],[E],institutional_returns)
    stage('04_clusters',[A,C],[K],clusters)
    stage('05_combined',[K,E,R],[S],combined)
    stage('06_dashboard',[A,E,S],[G],dashboard)
    report['status']='PASSED_WITH_WARNINGS'; report['execution_minutes']=round((time.time()-START)/60,2); job.commit(); put(ROOT+RUN+'/validation_summary.json',report); log(json.dumps(report,default=str))
except Exception as exc:
    report['status']='FAILED'; report['error']=str(exc); report['execution_minutes']=round((time.time()-START)/60,2); put(ROOT+RUN+'/validation_summary.json',report); raise

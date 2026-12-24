from __future__ import annotations
from pathlib import Path
from contextlib import redirect_stdout
from io import StringIO
from statistics import median
import time
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.functions import broadcast
from .common import project_root, write_csv, write_text
from .member5_checkpoint import read_state, commit_state

CUTOFF = "2025-06-30"
KEY = "order_line_id"

def _stats(df):
    r=df.agg(F.count("*").alias("rows"),F.countDistinct(KEY).alias("keys"),F.sum("net_sales").alias("net")).first()
    if r.rows != r.keys:
        raise ValueError("Null or duplicate order_line_id detected.")
    return r.rows,r.net

def _schema_types(df):
    return {f.name:f.dataType.simpleString() for f in df.schema.fields}

def _same(actual,expected):
    if _schema_types(actual)!=_schema_types(expected):
        raise ValueError("Parquet schema differs (compared by column name/type; nullable metadata may differ).")
    a=actual.select(*expected.columns)
    if a.exceptAll(expected).limit(1).count() or expected.exceptAll(a).limit(1).count():
        raise ValueError("Data mismatch: changed, missing or extra rows. Do not advance checkpoint.")

def _validate_parquet(spark, df, path, name):
    expected_rows,expected_net=_stats(df)
    df.write.mode("overwrite").partitionBy("order_month").parquet(str(path))
    back=spark.read.parquet(str(path))
    rows,net=_stats(back)
    same_schema=_schema_types(back)==_schema_types(df)
    same=rows==expected_rows and net==expected_net and same_schema
    if not same: raise ValueError(f"{name} read-back check failed.")
    partition_count=len(list(path.glob("order_month=*")))
    if not partition_count: raise ValueError("No month partitions found.")
    return (name,expected_rows,rows,rows==expected_rows,same_schema,expected_net==net,partition_count,str(net)),back

def _plan(df):
    stream=StringIO()
    with redirect_stdout(stream):
        df.explain("formatted")
    return stream.getvalue()

def _benchmark(spark, accepted, products, reports, logs):
    # Identical output and business filter in both arms; Catalyst may push filter down itself.
    left=accepted.select(KEY,"product_id","net_sales","order_date").cache()
    right=products.select("product_id","category","brand").cache()
    left.count();right.count()
    if right.groupBy("product_id").count().filter("count > 1").limit(1).count():
        raise ValueError("Product master is not unique.")
    config={"spark.sql.autoBroadcastJoinThreshold":"-1","spark.sql.adaptive.enabled":"false"}
    previous={key:spark.conf.get(key) for key in config}
    try:
        for key,value in config.items():spark.conf.set(key,value)
        cutoff=F.to_date(F.lit(CUTOFF))
        base=left.join(right,"product_id","inner").filter(F.col("order_date")>cutoff).select(KEY,"net_sales","category","brand")
        improved=left.filter(F.col("order_date")>cutoff).join(broadcast(right),"product_id","inner").select(KEY,"net_sales","category","brand")
        # The aggregate uses selected dimension fields as well as revenue.
        def action(df):
            return df.agg(F.count("*").alias("rows"),F.sum("net_sales").alias("net"),F.count("category").alias("category_rows"),F.count("brand").alias("brand_rows"))
        plans={"baseline":_plan(action(base)),"broadcast":_plan(action(improved))}
        frames={"baseline":base,"broadcast":improved}
        stats={key:action(value).first() for key,value in frames.items()} # warm up both
        if stats["baseline"]!=stats["broadcast"]:raise ValueError("Benchmark output aggregates differ.")
        if base.exceptAll(improved).limit(1).count() or improved.exceptAll(base).limit(1).count():
            raise ValueError("Benchmark output rows differ.")
        samples={key:[] for key in frames}
        for sequence in (("baseline","broadcast"),("broadcast","baseline"),("baseline","broadcast")):
            for key in sequence:
                t=time.perf_counter()
                result=action(frames[key]).first()
                samples[key].append(time.perf_counter()-t)
                if result!=stats[key]:raise ValueError("Benchmark changed results.")
        report=spark.createDataFrame([(key,round(median(samples[key]),4),int(stats[key].rows),str(stats[key].net),3,";".join(f"{x:.4f}" for x in samples[key])) for key in frames],
            ["approach","median_runtime_seconds","joined_rows","net_sales","repetitions","sample_seconds"])
        write_csv(report,reports/"performance_comparison")
        write_text(logs/"join_plan_comparison.txt","BASELINE (automatic broadcast disabled)\n"+plans["baseline"]+"\nBROADCAST (explicit small-side hint)\n"+plans["broadcast"])
        print("T05: equal results; median seconds:", {k:round(median(v),4) for k,v in samples.items()})
        return report
    finally:
        for key,value in previous.items():spark.conf.set(key,value)
        left.unpersist();right.unpersist()

def _incremental(spark, integrated, root, reports):
    batchroot=root/"data"/"curated"/"incremental_demo"
    checkpoint=root/"data"/"checkpoints"/"watermark.json"
    state=read_state(checkpoint,CUTOFF)
    batchroot.mkdir(parents=True,exist_ok=True)
    batches=[("batch1",integrated.filter(F.col("order_date")<=F.to_date(F.lit(CUTOFF)))) ,
             ("batch2",integrated.filter(F.col("order_date")>F.to_date(F.lit(CUTOFF))))]
    rows=[]
    for batch_id,candidates in batches:
        n,_=_stats(candidates)
        maxdate=candidates.agg(F.max("order_date")).first()[0]
        if not n or maxdate is None: raise ValueError(f"{batch_id} is empty.")
        path=batchroot/batch_id
        committed=next((b for b in state["batches"] if b["batch_id"]==batch_id),None)
        if committed:
            if committed["rows"]!=n or committed["max_order_date"]!=maxdate.isoformat():
                raise ValueError("Committed batch changed; use a new output root or explicit correction workflow.")
            _same(spark.read.parquet(str(path)),candidates)
            inserted=0
        else:
            if batch_id=="batch2":
                prior=spark.read.parquet(str(batchroot/"batch1"))
                watermark=state["last_successful_order_date"]
                if candidates.filter(F.col("order_date")<=F.to_date(F.lit(watermark))).limit(1).count():
                    raise ValueError("Second batch violates prior watermark.")
                if candidates.join(prior.select(KEY),KEY,"inner").limit(1).count():
                    raise ValueError("Cross-batch duplicate business key.")
            # Unpublished files from a failed run may be safely rewritten; committed files are never overwritten.
            candidates.write.mode("overwrite").partitionBy("order_month").parquet(str(path))
            _same(spark.read.parquet(str(path)),candidates)
            state=commit_state(checkpoint,state,batch_id,n,maxdate.isoformat())
            inserted=n
        rows.append((batch_id,n,inserted,n-inserted,maxdate.isoformat()))
    final=spark.read.parquet(str(batchroot/"batch1")).unionByName(spark.read.parquet(str(batchroot/"batch2")))
    final_count,_=_stats(final)
    _same(final,integrated)
    # Explicit T08 replay check: no candidate is missing, no changed payload is accepted.
    rerun_added=sum(c.join(final.select(KEY),KEY,"left_anti").count() for _,c in batches)
    if rerun_added:raise ValueError("Replay would insert unexpected rows.")
    report=spark.createDataFrame(rows,["batch_id","candidate_rows","new_rows_written","existing_rows_skipped","batch_watermark"])
    write_csv(report,reports/"batch_reconciliation")
    incremental_report=spark.createDataFrame([
        ("batch1_rows",str(rows[0][1])),("batch2_rows",str(rows[1][1])),
        ("rows_written_this_run",str(sum(r[2] for r in rows))),
        ("rows_skipped_this_run",str(sum(r[3] for r in rows))),
        ("rerun_rows_added",str(rerun_added)),("final_rows_after_rerun",str(final_count)),
        ("last_successful_order_date",state["last_successful_order_date"])],["metric","value"])
    write_csv(incremental_report,reports/"incremental_batch_report")
    print("A2/T08: batch writes",rows,"final rows",final_count,"replay adds",rerun_added)
    return incremental_report

def run_storage_and_performance(spark,accepted_orders,clean_products,integrated,analytics,output_root=None):
    root=Path(output_root) if output_root else project_root()
    curated=root/"data"/"curated";reports=root/"reports";logs=root/"logs"
    curated.mkdir(parents=True,exist_ok=True);logs.mkdir(parents=True,exist_ok=True)
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled","false")
    accepted=accepted_orders.cache();fact=integrated.cache()
    try:
        if _stats(accepted)!=_stats(fact):
            raise ValueError("Accepted and integrated counts/net sales differ.")
        a,ab=_validate_parquet(spark,accepted,curated/"accepted_order_lines_parquet","accepted_order_lines")
        i,ib=_validate_parquet(spark,fact,curated/"integrated_orders_parquet","integrated_order_lines")
        validation=spark.createDataFrame([a,i],["dataset","source_rows","parquet_rows","row_count_matches","schema_matches","net_sales_matches","month_partitions","net_sales"])
        write_csv(validation,reports/"parquet_validation")
        write_text(logs/"parquet_schema.txt","ACCEPTED\n"+ab._jdf.schema().treeString()+"\nINTEGRATED\n"+ib._jdf.schema().treeString())
        print("PARQUET VALIDATION PASS:",a,i)
        performance=_benchmark(spark,accepted,clean_products,reports,logs)
        incremental=_incremental(spark,fact,root,reports)
        return {"parquet_validation":validation,"performance_comparison":performance,"incremental_batch_report":incremental}
    finally:
        accepted.unpersist();fact.unpersist()

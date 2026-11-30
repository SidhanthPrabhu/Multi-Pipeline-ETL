-- Hive dataset-wide (final) Q1-Q3 over the valid records of every batch kept by queries.hql.
-- Variables (hivevar): parsed_table = run-scoped table, out_dir = local output dir.
SET mapreduce.framework.name=local;
SET hive.exec.mode.local.auto=true;
SET hive.exec.mode.local.auto.inputbytes.max=2147483648;
SET hive.support.concurrency=false;
SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DummyTxnManager;
SET hive.execution.engine=mr;
SET hive.exec.submit.local.task.via.child=false;
SET hive.local.time.zone=UTC;
SET hive.vectorized.execution.enabled=false;
SET hive.vectorized.execution.reduce.enabled=false;

-- Same definitions as queries.hql; the table holds valid records only.
INSERT OVERWRITE LOCAL DIRECTORY '${hivevar:out_dir}/q1'
SELECT log_date, status_code, count(*) AS request_count, sum(bytes_transferred) AS total_bytes
FROM ${hivevar:parsed_table}
GROUP BY log_date, status_code
ORDER BY log_date, status_code;

INSERT OVERWRITE LOCAL DIRECTORY '${hivevar:out_dir}/q2'
SELECT resource_path, count(*) AS request_count, sum(bytes_transferred) AS total_bytes,
       count(DISTINCT host) AS distinct_host_count
FROM ${hivevar:parsed_table}
GROUP BY resource_path
ORDER BY request_count DESC, resource_path ASC
LIMIT 20;

INSERT OVERWRITE LOCAL DIRECTORY '${hivevar:out_dir}/q3'
SELECT log_date, log_hour,
       sum(CASE WHEN status_code BETWEEN 400 AND 599 THEN 1 ELSE 0 END) AS error_request_count,
       count(*) AS total_request_count,
       sum(CASE WHEN status_code BETWEEN 400 AND 599 THEN 1 ELSE 0 END) / count(*) AS error_rate,
       count(DISTINCT CASE WHEN status_code BETWEEN 400 AND 599 THEN host END) AS distinct_error_hosts
FROM ${hivevar:parsed_table}
GROUP BY log_date, log_hour
ORDER BY log_date, log_hour;

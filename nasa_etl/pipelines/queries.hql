-- Hive: ALL parsing, casting, malformed filtering and Q1-Q3 happen here.
-- Variables (hivevar): chunk_path = local raw chunk file, out_dir = local output dir.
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

-- 1) One Base64 transport record per original line, including empty lines.
CREATE TEMPORARY TABLE raw_stage (encoded_line STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES ('input.regex' = '^(.*)$') STORED AS TEXTFILE;
LOAD DATA LOCAL INPATH '${hivevar:chunk_path}' OVERWRITE INTO TABLE raw_stage;

-- 2) Parse. One regex literal; pack 12 captures plus a nonempty sentinel, then split.
--    No match => line is returned unchanged => split() yields 1 element => malformed.
--    Groups: 1 host,2 day,3 mon,4 year,5 hh,6 mm,7 ss,8 method,9 path,10 proto,11 status,12 bytes
DROP TABLE IF EXISTS parsed_all;
CREATE TEMPORARY TABLE parsed_all STORED AS ORC AS
SELECT host, ts, log_date, log_hour, http_method, resource_path, protocol_version,
       status_code, bytes_transferred,
       COALESCE(shape_ok AND ts IS NOT NULL AND substr(cast(ts AS STRING), 9, 2) = day_s, false) AS is_valid
FROM (
  SELECT shape_ok, host, day_s, log_date, log_hour, http_method, resource_path,
         protocol_version, status_code, bytes_transferred,
         cast(concat(log_date, ' ', hms) AS TIMESTAMP) AS ts
  FROM (
    SELECT (size(f) = 13 AND f[12] = 'end' AND NOT raw_line RLIKE '[\\x00\\x01]') AS shape_ok,
           f[0]                                             AS host,
           f[1]                                             AS day_s,
           concat(f[3], '-',
                  CASE f[2] WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03'
                       WHEN 'Apr' THEN '04' WHEN 'May' THEN '05' WHEN 'Jun' THEN '06'
                       WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08' WHEN 'Sep' THEN '09'
                       WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' WHEN 'Dec' THEN '12' END,
                  '-', f[1])                                AS log_date,
           concat(f[4], ':', f[5], ':', f[6])               AS hms,
           cast(f[4] AS INT)                                AS log_hour,
           f[7]                                             AS http_method,
           f[8]                                             AS resource_path,
           CASE WHEN f[9] = '' THEN NULL ELSE f[9] END      AS protocol_version,
           cast(f[10] AS INT)                               AS status_code,
           -- '-' (or empty) bytes => 0 BEFORE the cast, so no number-parse failure
           cast(CASE WHEN f[11] IN ('-', '') THEN '0' ELSE f[11] END AS BIGINT) AS bytes_transferred
    FROM (
      SELECT raw_line, split(
               regexp_replace(raw_line,
                 '^([^ ]+) [^ ]+ [^ ]+ \\[(0[1-9]|[12][0-9]|3[01])/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([1-9][0-9]{3}):([01][0-9]|2[0-3]):([0-5][0-9]):([0-5][0-9]) [+-][0-9]{4}\\] "([A-Z]+) ([^"]*?)(?: (HTTP/[0-9.]+))?" ([0-9]{3})(?: ([0-9]{1,15}|-))?[ ]*\\z',
                 concat_ws(chr(1), '$1','$2','$3','$4','$5','$6','$7','$8','$9','$10','$11','$12','end')),
               chr(1)) AS f
      FROM (SELECT decode(unbase64(encoded_line), 'ISO-8859-1') AS raw_line FROM raw_stage) decoded
    ) s
  ) p
) q;

-- 2b) Keep this batch's valid records, partitioned by batch_id, for the dataset-wide (final.hql)
--     queries. A plain non-transactional ORC table: the project uses DummyTxnManager.
CREATE TABLE IF NOT EXISTS ${hivevar:parsed_table} (
  host STRING, ts TIMESTAMP, log_date STRING, log_hour INT, http_method STRING, resource_path STRING,
  protocol_version STRING, status_code INT, bytes_transferred BIGINT)
PARTITIONED BY (batch_id INT) STORED AS ORC TBLPROPERTIES ('transactional'='false');
INSERT OVERWRITE TABLE ${hivevar:parsed_table} PARTITION (batch_id=${hivevar:batch_id})
SELECT host, ts, log_date, log_hour, http_method, resource_path, protocol_version, status_code,
       bytes_transferred
FROM parsed_all WHERE is_valid;

-- 3) Outputs (default \001 delimiter: paths may contain tabs).
INSERT OVERWRITE LOCAL DIRECTORY '${hivevar:out_dir}/stats'
SELECT count(*), coalesce(sum(CASE WHEN is_valid THEN 0 ELSE 1 END), 0) FROM parsed_all;

-- Q1: daily traffic
INSERT OVERWRITE LOCAL DIRECTORY '${hivevar:out_dir}/q1'
SELECT log_date, status_code, count(*) AS request_count, sum(bytes_transferred) AS total_bytes
FROM parsed_all WHERE is_valid
GROUP BY log_date, status_code
ORDER BY log_date, status_code;

-- Q2: top 20 resources (deterministic tie-break: path ASC)
INSERT OVERWRITE LOCAL DIRECTORY '${hivevar:out_dir}/q2'
SELECT resource_path, count(*) AS request_count, sum(bytes_transferred) AS total_bytes,
       count(DISTINCT host) AS distinct_host_count
FROM parsed_all WHERE is_valid
GROUP BY resource_path
ORDER BY request_count DESC, resource_path ASC
LIMIT 20;

-- Q3: hourly error analysis (status 400-599), including zero-error hours; rate unrounded
INSERT OVERWRITE LOCAL DIRECTORY '${hivevar:out_dir}/q3'
SELECT log_date, log_hour,
       sum(CASE WHEN status_code BETWEEN 400 AND 599 THEN 1 ELSE 0 END) AS error_request_count,
       count(*) AS total_request_count,
       sum(CASE WHEN status_code BETWEEN 400 AND 599 THEN 1 ELSE 0 END) / count(*) AS error_rate,
       count(DISTINCT CASE WHEN status_code BETWEEN 400 AND 599 THEN host END) AS distinct_error_hosts
FROM parsed_all WHERE is_valid
GROUP BY log_date, log_hour
ORDER BY log_date, log_hour;

-- Q1-Q3 definitions shared by batch.pig (one batch) and final.pig (every batch).
-- The input relation must have: host, log_date, log_hour, resource_path, status_code, bytes_transferred.

-- Q1: daily traffic
DEFINE q1_macro(valid) RETURNS q1o {
    g1 = GROUP $valid BY (log_date, status_code);
    q1 = FOREACH g1 GENERATE FLATTEN(group) AS (log_date, status_code), COUNT_STAR($valid) AS request_count,
        SUM($valid.bytes_transferred) AS total_bytes;
    $q1o = ORDER q1 BY log_date, status_code;
};

-- Q2: top 20 resources (tie-break: path ASC)
DEFINE q2_macro(valid) RETURNS q2l {
    g2 = GROUP $valid BY resource_path;
    q2 = FOREACH g2 {
        h = DISTINCT $valid.host;
        GENERATE group AS resource_path, COUNT_STAR($valid) AS request_count,
            SUM($valid.bytes_transferred) AS total_bytes, COUNT_STAR(h) AS distinct_host_count;
    };
    q2o = ORDER q2 BY request_count DESC, resource_path ASC;
    $q2l = LIMIT q2o 20;
};

-- Q3: hourly errors (status 400-599), including zero-error hours; rate is a double, rounded once in PostgreSQL
DEFINE q3_macro(valid) RETURNS q3o {
    g3 = GROUP $valid BY (log_date, log_hour);
    q3 = FOREACH g3 {
        e = FILTER $valid BY status_code >= 400 AND status_code <= 599;
        eh = DISTINCT e.host;
        GENERATE FLATTEN(group) AS (log_date, log_hour), COUNT_STAR(e) AS error_request_count,
            COUNT_STAR($valid) AS total_request_count,
            (double)COUNT_STAR(e) / (double)COUNT_STAR($valid) AS error_rate, COUNT_STAR(eh) AS distinct_error_hosts;
    };
    $q3o = ORDER q3 BY log_date, log_hour;
};

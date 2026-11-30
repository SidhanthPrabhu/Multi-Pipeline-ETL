-- Pig (local mode): ALL parsing, casting, malformed filtering and Q1-Q3 happen here.
-- Parameters: $jar (loader jar), $chunk (raw LF-delimited chunk), $out (output dir),
-- $parsed (dir keeping this batch's valid records for final.pig), $queries (macro file).
-- The Java loader only reads lines (LF-only, Latin-1); it never parses log fields.
-- Outputs use the SOH control character (code 1) as delimiter because paths can contain tabs.
REGISTER '$jar';
SET default_parallel 1;
IMPORT '$queries';  -- Q1-Q3 macros, shared with final.pig

raw = LOAD '$chunk' USING nasa.etl.LfLatin1LineLoader() AS (line:chararray);

-- 1) One regex literal, same text as queries.hql. A non-matching line gives f = null.
m = FOREACH raw GENERATE line,
    REGEX_EXTRACT_ALL(line, '^([^ ]+) [^ ]+ [^ ]+ \\[(0[1-9]|[12][0-9]|3[01])/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([1-9][0-9]{3}):([01][0-9]|2[0-3]):([0-5][0-9]):([0-5][0-9]) [+-][0-9]{4}\\] "([A-Z]+) ([^"]*?)(?: (HTTP/[0-9.]+))?" ([0-9]{3})(?: ([0-9]{1,15}|-))?[ ]*\\z') AS f;

a = FOREACH m GENERATE line,
    f.$0 AS host, f.$1 AS day_s, f.$2 AS mon_s, f.$3 AS year_s, f.$4 AS hh_s, f.$5 AS mm_s, f.$6 AS ss_s,
    f.$7 AS http_method, f.$8 AS resource_path, f.$9 AS protocol_version, f.$10 AS status_s, f.$11 AS bytes_s;

b = FOREACH a GENERATE line, host, day_s, year_s, hh_s, mm_s, ss_s, http_method, resource_path,
    protocol_version, status_s, bytes_s,
    (CASE mon_s WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03' WHEN 'Apr' THEN '04' WHEN 'May' THEN '05' WHEN 'Jun' THEN '06' WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08' WHEN 'Sep' THEN '09' WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' WHEN 'Dec' THEN '12' END) AS mon_2;

c = FOREACH b GENERATE line, host, (int)day_s AS day_n, (int)mon_2 AS mon_n, (int)year_s AS year_n,
    day_s, mon_2, year_s, hh_s, mm_s, ss_s, http_method, resource_path, protocol_version, status_s, bytes_s;

-- 2) Validity: regex shape, no NUL/SOH, and a real calendar date (explicit leap-year arithmetic;
--    ToDate would throw and fail the job on 31 Feb).
d = FOREACH c GENERATE line, host,
    CONCAT(CONCAT(CONCAT(year_s, '-'), CONCAT(mon_2, '-')), day_s) AS log_date,
    (int)hh_s AS log_hour,
    CONCAT(hh_s, CONCAT(':', CONCAT(mm_s, CONCAT(':', ss_s)))) AS hms,
    http_method, resource_path, protocol_version,
    (int)status_s AS status_code,
    (bytes_s IS NULL OR bytes_s == '-' ? 0L : (long)bytes_s) AS bytes_transferred,
    (host IS NULL ? 0 :
      ((line MATCHES '(?s).*[\\u0000\\u0001].*') ? 0 :
        (day_n <= (CASE mon_n WHEN 2 THEN ((year_n % 4 == 0 AND year_n % 100 != 0) OR year_n % 400 == 0 ? 29 : 28)
                              WHEN 4 THEN 30 WHEN 6 THEN 30 WHEN 9 THEN 30 WHEN 11 THEN 30 ELSE 31 END)
         ? 1 : 0))) AS is_valid;

-- Parsed record with the nine required fields (timestamp as 'YYYY-MM-DD HH:MM:SS').
p = FOREACH d GENERATE host, CONCAT(CONCAT(log_date, ' '), hms) AS ts, log_date, log_hour, http_method,
    resource_path, protocol_version, status_code, bytes_transferred, is_valid;

-- 3) Batch counts. COUNT_STAR counts every tuple (COUNT would skip nulls).
stats = FOREACH (GROUP p ALL) GENERATE COUNT_STAR(p), COUNT_STAR(p) - SUM(p.is_valid);
STORE stats INTO '$out/stats' USING PigStorage('\\u0001');

valid = FILTER p BY is_valid == 1;

-- Keep this batch's valid records for the dataset-wide (final) queries. BinStorage is lossless.
kept = FOREACH valid GENERATE host, ts, log_date, log_hour, http_method, resource_path,
    protocol_version, status_code, bytes_transferred;
STORE kept INTO '$parsed' USING BinStorage();

q1o = q1_macro(valid);
q2l = q2_macro(valid);
q3o = q3_macro(valid);
STORE q1o INTO '$out/q1' USING PigStorage('\\u0001');
STORE q2l INTO '$out/q2' USING PigStorage('\\u0001');
STORE q3o INTO '$out/q3' USING PigStorage('\\u0001');

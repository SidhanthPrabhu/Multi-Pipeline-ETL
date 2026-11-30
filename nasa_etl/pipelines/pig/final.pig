-- Pig dataset-wide (final) Q1-Q3 over the valid records of every batch kept by batch.pig.
-- Parameters: $parsed (dir with batch_* subdirs), $out (output dir), $queries (macro file).
-- Outputs use the SOH control character (code 1) as delimiter because paths can contain tabs.
SET default_parallel 1;
IMPORT '$queries';

valid = LOAD '$parsed/batch_*' USING BinStorage()
    AS (host:chararray, ts:chararray, log_date:chararray, log_hour:int, http_method:chararray,
        resource_path:chararray, protocol_version:chararray, status_code:int, bytes_transferred:long);

q1o = q1_macro(valid);
q2l = q2_macro(valid);
q3o = q3_macro(valid);
STORE q1o INTO '$out/q1' USING PigStorage('\\u0001');
STORE q2l INTO '$out/q2' USING PigStorage('\\u0001');
STORE q3o INTO '$out/q3' USING PigStorage('\\u0001');

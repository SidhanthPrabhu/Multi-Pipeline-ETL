# Cross-check the checked-in Q1 export independently, using GNU awk on the
# checksum-verified official traces. The first file is a Q1 CSV with a header row; any
# engine found in it is checked, and only per-batch rows (result_scope = batch) are summed.
BEGIN {
    split("Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec", names)
    for (i = 1; i <= 12; i++) month[names[i]] = i
}
ARGIND == 1 {
    sub(/\r$/, "")   # Phase 1 exports are CRLF
    if (FNR == 1) {
        n = split($0, header, ",")
        for (i = 1; i <= n; i++) idx[header[i]] = i
        scoped = ("result_scope" in idx)
        next
    }
    split($0, col, ",")
    if (scoped && col[idx["result_scope"]] != "batch") next
    engine = col[idx["pipeline_name"]]
    key = col[idx["log_date"]] "," col[idx["status_code"]]
    requests[engine, key] += col[idx["request_count"]]
    bytes[engine, key] += col[idx["total_bytes"]]
    seen[engine] = 1
    keys[key] = 1
    next
}
match($0, /^[^ ]+ [^ ]+ [^ ]+ \[([0-9]{2})\/([A-Za-z]{3})\/([0-9]{4}):[0-9:]{8} [+-][0-9]{4}\] "[A-Z]+ [^"]*" ([0-9]{3})( ([0-9]{1,15}|-))? *$/, field) {
    key = sprintf("%04d-%02d-%02d,%s", field[3], month[field[2]], field[1], field[4])
    actual_count[key]++
    actual_bytes[key] += field[6] + 0
    keys[key] = 1
}
END {
    for (key in keys) {
        for (engine in seen) {
            if (requests[engine, key] != actual_count[key] || bytes[engine, key] != actual_bytes[key]) {
                print "Q1 mismatch", engine, key > "/dev/stderr"
                failed = 1
            }
        }
        records += actual_count[key]
        total += actual_bytes[key]
    }
    if (failed || !records) exit 1
    printf "PASS: %d date/status groups, %d requests, %.0f bytes match %d engine export(s).\n", length(keys), records, total, length(seen)
}

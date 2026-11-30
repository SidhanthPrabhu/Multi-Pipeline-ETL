package nasa.etl;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Native Java copy of the shared NASA log parsing rules (same regex as HiveQL, Mongo and Pig). */
public final class LogLine {
    /** Regex shared by every engine. Keep identical to queries.hql, mongo_pipeline.py and batch.pig. */
    public static final String REGEX =
        "^([^ ]+) [^ ]+ [^ ]+ \\[(0[1-9]|[12][0-9]|3[01])/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([1-9][0-9]{3}):([01][0-9]|2[0-3]):([0-5][0-9]):([0-5][0-9]) [+-][0-9]{4}\\] \"([A-Z]+) ([^\"]*?)(?: (HTTP/[0-9.]+))?\" ([0-9]{3})(?: ([0-9]{1,15}|-))?[ ]*\\z";
    private static final Pattern PATTERN = Pattern.compile(REGEX);
    private static final String MONTHS = "JanFebMarAprMayJunJulAugSepOctNovDec";

    public String host, logDate, hour, method, path, protocol, hms;
    public int status;
    public long bytes;

    /** Returns null when the line is malformed (no regex match, NUL/SOH, or impossible date). */
    public static LogLine parse(String line) {
        if (line.indexOf('\u0000') >= 0 || line.indexOf('\u0001') >= 0) return null;
        Matcher m = PATTERN.matcher(line);
        if (!m.matches()) return null;
        int month = MONTHS.indexOf(m.group(3)) / 3 + 1;
        try {
            LocalDate.of(Integer.parseInt(m.group(4)), month, Integer.parseInt(m.group(2)));
        } catch (DateTimeException e) {
            return null;
        }
        LogLine r = new LogLine();
        r.host = m.group(1);
        r.logDate = m.group(4) + "-" + (month < 10 ? "0" : "") + month + "-" + m.group(2);
        r.hour = m.group(5);
        r.hms = m.group(5) + ":" + m.group(6) + ":" + m.group(7);
        r.method = m.group(8);
        r.path = m.group(9);
        r.protocol = m.group(10);
        r.status = Integer.parseInt(m.group(11));
        String b = m.group(12);
        r.bytes = (b == null || b.equals("-")) ? 0L : Long.parseLong(b);
        return r;
    }

    public boolean isError() { return status >= 400 && status <= 599; }
}

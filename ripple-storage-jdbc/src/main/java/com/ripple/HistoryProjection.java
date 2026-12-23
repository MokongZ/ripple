package com.ripple;

/** Project a single URL-encoded field without transferring unrelated headers to the console. */
final class HistoryProjection {
    private HistoryProjection() {
    }

    static String trace(String prefix) {
        switch (prefix) {
            case "ripple.":
                return "substring('&' || headers from '&(traceId=[^&]*)')";
            case "ripple_":
                return "CASE WHEN LOCATE(BINARY '&traceId=',CONCAT('&',headers))>0 "
                        + "THEN CONCAT('traceId=',SUBSTRING_INDEX(SUBSTRING_INDEX("
                        + "CONCAT('&',headers), '&traceId=', -1), '&', 1)) END";
            case "":
                return sqlite();
            default:
                return "headers";
        }
    }

    private static String sqlite() {
        String position = "instr('&'||headers,'&traceId=')";
        String tail = "substr('&'||headers||'&'," + position + "+1)";
        return "CASE WHEN " + position + ">0 THEN substr(" + tail + ",1,instr("
                + tail + ",'&')-1) END";
    }
}

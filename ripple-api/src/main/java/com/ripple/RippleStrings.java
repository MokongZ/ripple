package com.ripple;

/** Java 8 equivalent of String.isBlank(). */
public final class RippleStrings {
    private RippleStrings() {}

    public static boolean isBlank(String value) {
        for (int i = 0; i < value.length(); ) {
            int point = value.codePointAt(i);
            if (!Character.isWhitespace(point)) {
                return false;
            }
            i += Character.charCount(point);
        }
        return true;
    }
}

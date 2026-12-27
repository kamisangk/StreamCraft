package com.streamcraft.core.runtime.transform.transforms;

final class WindowTime {
    private WindowTime() {
    }

    // A deadline past the representable timeline can only expire at the terminal watermark.
    static long deadline(long timestamp, long nonNegativeMillis) {
        return timestamp > Long.MAX_VALUE - nonNegativeMillis ? Long.MAX_VALUE : timestamp + nonNegativeMillis;
    }
}

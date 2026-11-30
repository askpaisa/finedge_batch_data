package com.valuepicker.finedge.client;

/** HTTP-layer retry policy (layer 1). Built from finedge_retry_policy / defaults. */
public record RetrySettings(int maxAttempts, long initialDelayMs, double multiplier, long maxDelayMs) {
    public long delayForAttempt(int failedAttempt) {   // failedAttempt is 1-based
        double d = initialDelayMs * Math.pow(multiplier, failedAttempt - 1);
        return (long) Math.min(d, maxDelayMs);
    }
}

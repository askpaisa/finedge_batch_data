package com.valuepicker.finedge.exception;

/** Exception hierarchy. Retryability is decided by {@link #isRetryable()}. */
public class FinedgeExceptions {
    private FinedgeExceptions() {}

    public abstract static class FinedgeException extends RuntimeException {
        protected FinedgeException(String m, Throwable c) { super(m, c); }
        public abstract boolean isRetryable();
        public abstract String category();
    }
    /** Transient API/network failure after HTTP-level retries were exhausted (still worth a job-level recovery). */
    public static class TransientApiException extends FinedgeException {
        private final int status;
        public TransientApiException(String m, int status, Throwable c) { super(m, c); this.status = status; }
        public int status() { return status; }
        public boolean isRetryable() { return true; }
        public String category() { return status == 429 ? "RATE_LIMITED" : "SOURCE_UNAVAILABLE"; }
    }
    /** 401/403 - credentials invalid. Never retried. */
    public static class AuthenticationException extends FinedgeException {
        public AuthenticationException(String m) { super(m, null); }
        public boolean isRetryable() { return false; }
        public String category() { return "AUTHENTICATION"; }
    }
    /** 401 ER0012: the token is valid but the plan/key is not entitled to this resource (e.g. a symbol outside the licensed set). Never retried. */
    public static class NotEntitledException extends FinedgeException {
        public NotEntitledException(String m) { super(m, null); }
        public boolean isRetryable() { return false; }
        public String category() { return "NOT_ENTITLED"; }
    }
    /** 400 etc. - our request is wrong. Never retried. */
    public static class BadRequestException extends FinedgeException {
        public BadRequestException(String m) { super(m, null); }
        public boolean isRetryable() { return false; }
        public String category() { return "BAD_REQUEST"; }
    }
    /** 404 - FineEdge documents it for "no data"; callers decide whether that means empty or unverifiable. */
    public static class NotFoundException extends FinedgeException {
        public NotFoundException(String m) { super(m, null); }
        public boolean isRetryable() { return false; }
        public String category() { return "NOT_FOUND"; }
    }
    /** Response body does not match the contract (not JSON array/object where documented). */
    public static class SchemaException extends FinedgeException {
        public SchemaException(String m) { super(m, null); }
        public boolean isRetryable() { return false; }
        public String category() { return "INVALID_SOURCE_SCHEMA"; }
    }
    public static class ConfigurationException extends FinedgeException {
        public ConfigurationException(String m) { super(m, null); }
        public boolean isRetryable() { return false; }
        public String category() { return "CONFIGURATION"; }
    }
    public static class DataQualityException extends FinedgeException {
        public DataQualityException(String m) { super(m, null); }
        public boolean isRetryable() { return false; }
        public String category() { return "DATA_QUALITY"; }
    }
    public static class DependencyUnmetException extends FinedgeException {
        public DependencyUnmetException(String m) { super(m, null); }
        public boolean isRetryable() { return true; }
        public String category() { return "DEPENDENCY"; }
    }
    public static class ConflictException extends RuntimeException {
        public ConflictException(String m) { super(m); }
    }
    public static class NotFoundResourceException extends RuntimeException {
        public NotFoundResourceException(String m) { super(m); }
    }
}

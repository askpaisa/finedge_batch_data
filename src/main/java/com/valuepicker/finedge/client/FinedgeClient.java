package com.valuepicker.finedge.client;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.valuepicker.finedge.exception.FinedgeExceptions.*;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.DoubleSupplier;

/**
 * FineEdge GET client. Auth: documented `token` query parameter (apiKey). Implements layer-1 retry:
 * 429/500/502/503/504, timeouts, connection/DNS errors and truncated/invalid JSON are retried with exponential backoff,
 * jitter and Retry-After; 400/401/403/404 are never retried. The API key is a static key so there is no token refresh.
 */
public class FinedgeClient {
    private static final Logger log = LoggerFactory.getLogger(FinedgeClient.class);
    private static final Set<Integer> RETRYABLE = Set.of(429, 500, 502, 503, 504);
    private static final long MAX_RETRY_AFTER_MS = Duration.ofMinutes(10).toMillis();

    public record ApiCall(String pathTemplate, Map<String, String> pathVars, Map<String, String> query, String datasetId, Long runId) {
        public static ApiCall of(String path, Map<String, String> pathVars, Map<String, String> query) {
            return new ApiCall(path, pathVars, query, null, null);
        }
        public ApiCall withContext(String datasetId, Long runId) { return new ApiCall(pathTemplate, pathVars, query, datasetId, runId); }
    }
    public record CallInfo(ApiCall call, int attempt, Integer status, long durationMs, String outcome, String errorClass, String errorMessage) {}
    public interface CallListener { void onCall(CallInfo info); }
    public interface Sleeper { void sleep(long ms) throws InterruptedException; }

    private final String baseUrl;
    private final String apiKey;
    private final HttpClient http;
    private final Throttle limiter;
    private final ObjectMapper mapper;
    private final MeterRegistry meters;
    private final CallListener listener;
    private final Sleeper sleeper;
    private final DoubleSupplier jitter;   // returns [0,1)

    public FinedgeClient(String baseUrl, String apiKey, Duration connectTimeout, Throttle limiter, ObjectMapper mapper,
                         MeterRegistry meters, CallListener listener, Sleeper sleeper, DoubleSupplier jitter) {
        this.baseUrl = baseUrl.replaceAll("/+$", "");
        this.apiKey = apiKey;
        this.http = HttpClient.newBuilder().connectTimeout(connectTimeout).followRedirects(HttpClient.Redirect.NEVER).build();
        this.limiter = limiter; this.mapper = mapper; this.meters = meters; this.listener = listener;
        this.sleeper = sleeper; this.jitter = jitter;
    }

    public FinedgeClient(String baseUrl, String apiKey, Duration connectTimeout, Throttle limiter, ObjectMapper mapper,
                         MeterRegistry meters, CallListener listener) {
        this(baseUrl, apiKey, connectTimeout, limiter, mapper, meters, listener, Thread::sleep, () -> ThreadLocalRandom.current().nextDouble());
    }

    public boolean isConfigured() { return apiKey != null && !apiKey.isBlank(); }

    public JsonNode get(ApiCall call, RetrySettings retry, Duration timeout) {
        if (!isConfigured()) throw new ConfigurationException("FINEDGE_API_KEY is not configured");
        URI uri = buildUri(call);
        RuntimeException last = null;
        for (int attempt = 1; attempt <= retry.maxAttempts(); attempt++) {
            try { limiter.acquire(); }
            catch (InterruptedException ie) { Thread.currentThread().interrupt(); throw new TransientApiException("Interrupted while waiting for the API rate limit", 0, ie); }
            long t0 = System.nanoTime();
            Integer status = null;
            long retryAfterMs = 0; boolean rateLimited = false;
            try {
                HttpRequest req = HttpRequest.newBuilder(uri).timeout(timeout).header("Accept", "application/json").GET().build();
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                status = resp.statusCode();
                if (status == 200) {
                    JsonNode body = mapper.readTree(resp.body());   // truncated body -> JsonProcessingException -> retry
                    if (body == null || body.isMissingNode()) throw new JsonProcessingException("empty body") {};
                    record(call, attempt, status, t0, "SUCCESS", null, null);
                    return body;
                }
                if (status == 401 || status == 403) {
                    // FineEdge uses 401 for two different things: ER006 = missing/invalid token (global), ER0012 = key not entitled to THIS resource
                    String b = resp.body() == null ? "" : resp.body();
                    // ER0012 symbol not licensed, ER013 endpoint not licensed, ER017 premium-only
                    java.util.regex.Matcher code = java.util.regex.Pattern.compile("ER(0012|013|017)\\b").matcher(b);
                    if (code.find()) { record(call, attempt, status, t0, "NOT_ENTITLED", null, null); throw new NotEntitledException("FineEdge key is not entitled to " + describe(call) + " (" + code.group() + ")"); }
                    record(call, attempt, status, t0, "AUTH_FAILED", null, null);
                    throw new AuthenticationException("FineEdge rejected credentials (HTTP " + status + ")");
                }
                if (status == 404) { record(call, attempt, status, t0, "NOT_FOUND", null, null); throw new NotFoundException("HTTP 404 for " + call.pathTemplate()); }
                if (RETRYABLE.contains(status)) {
                    retryAfterMs = parseRetryAfter(resp.headers().firstValue("Retry-After").orElse(null));
                    rateLimited = status == 429;
                    record(call, attempt, status, t0, "RETRYABLE_HTTP", null, null);
                    last = new TransientApiException("HTTP " + status + " from " + call.pathTemplate(), status, null);
                } else {
                    record(call, attempt, status, t0, "PERMANENT_HTTP", null, null);
                    throw new BadRequestException("HTTP " + status + " from " + call.pathTemplate());
                }
            } catch (FinedgeException e) {
                throw e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new TransientApiException("Interrupted while calling FineEdge", 0, e);
            } catch (IOException e) {   // timeouts, connect, DNS, reset, invalid/truncated JSON
                record(call, attempt, status, t0, "IO_ERROR", e.getClass().getSimpleName(), safe(e.getMessage()));
                last = new TransientApiException(e.getClass().getSimpleName() + " calling " + call.pathTemplate(), status == null ? 0 : status, e);
            }
            if (attempt < retry.maxAttempts()) {
                long delay = backoff(retry, attempt, retryAfterMs);
                // a 429 means the ACCOUNT is over budget: every worker in every pod pauses for as long as this one does, not just the failing thread
                if (rateLimited) limiter.penalize(delay * 1_000_000L);
                log.warn("FineEdge call {} failed (attempt {}/{}), retrying in {} ms", call.pathTemplate(), attempt, retry.maxAttempts(), delay);
                try { sleeper.sleep(delay); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); throw new TransientApiException("Interrupted during backoff", 0, ie); }
            }
        }
        throw last;
    }

    long backoff(RetrySettings r, int attempt, long retryAfterMs) {
        long base = r.delayForAttempt(attempt);
        long jittered = (long) (base * (0.8 + 0.4 * jitter.getAsDouble()));   // +-20%
        return retryAfterMs > 0 ? Math.max(jittered, retryAfterMs) : jittered;
    }

    static long parseRetryAfter(String v) {
        if (v == null || v.isBlank()) return 0;
        try { return Math.min(Long.parseLong(v.trim()) * 1000, MAX_RETRY_AFTER_MS); } catch (NumberFormatException ignore) { /* maybe a date */ }
        try {
            long ms = Duration.between(ZonedDateTime.now(), ZonedDateTime.parse(v.trim(), DateTimeFormatter.RFC_1123_DATE_TIME)).toMillis();
            return Math.max(0, Math.min(ms, MAX_RETRY_AFTER_MS));
        } catch (Exception e) { return 0; }
    }

    URI buildUri(ApiCall call) {
        String path = call.pathTemplate();
        if (call.pathVars() != null) for (var e : call.pathVars().entrySet())
            path = path.replace("{" + e.getKey() + "}", URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8).replace("+", "%20"));
        if (path.contains("{")) throw new BadRequestException("Unresolved path variable in " + path);
        StringBuilder sb = new StringBuilder(baseUrl).append(path).append("?token=").append(URLEncoder.encode(apiKey, StandardCharsets.UTF_8));
        if (call.query() != null) for (var e : new TreeMap<>(call.query()).entrySet())
            sb.append('&').append(URLEncoder.encode(e.getKey(), StandardCharsets.UTF_8)).append('=').append(URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8));
        return URI.create(sb.toString());
    }

    private void record(ApiCall call, int attempt, Integer status, long t0, String outcome, String errClass, String errMsg) {
        long ms = (System.nanoTime() - t0) / 1_000_000;
        if (meters != null) Timer.builder("finedge.api.request").tag("outcome", outcome).tag("status", status == null ? "none" : String.valueOf(status))
                .register(meters).record(Duration.ofMillis(ms));
        if (listener != null) {
            try { listener.onCall(new CallInfo(call, attempt, status, ms, outcome, errClass, errMsg)); }
            catch (RuntimeException e) { log.warn("request-log listener failed: {}", e.toString()); }
        }
    }

    private static String describe(ApiCall c) { return c.pathVars() == null || c.pathVars().isEmpty() ? c.pathTemplate() : c.pathTemplate() + " " + c.pathVars(); }

    private static String safe(String s) { return s == null ? null : s.replaceAll("token=[^&\\s]+", "token=***"); }
}

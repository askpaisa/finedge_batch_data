package com.valuepicker.finedge.client;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.valuepicker.finedge.client.FinedgeClient.ApiCall;
import com.valuepicker.finedge.client.FinedgeClient.CallInfo;
import com.valuepicker.finedge.exception.FinedgeExceptions.*;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.SocketPolicy;
import com.valuepicker.finedge.client.Throttle;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.*;

class FinedgeClientTest {
    MockWebServer server; FinedgeClient client; List<Long> sleeps = new ArrayList<>(); List<CallInfo> calls = new ArrayList<>();
    final RetrySettings retry = new RetrySettings(5, 10_000, 2, 120_000);

    @BeforeEach void setUp() throws Exception {
        server = new MockWebServer(); server.start();
        client = new FinedgeClient(server.url("/").toString(), "secret-key", Duration.ofSeconds(2), new RateLimiter(1000),
                new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS), null, calls::add, sleeps::add, () -> 0.5);
    }
    @AfterEach void tearDown() throws Exception { server.shutdown(); }

    ApiCall call() { return ApiCall.of("/api/v1/stock-symbols", Map.of(), Map.of("a", "b")); }
    Duration timeout() { return Duration.ofSeconds(2); }

    @Test void success_sendsTokenQueryParameter_andParsesJson() throws Exception {
        server.enqueue(new MockResponse().setBody("[{\"symbol\":\"ITC\"}]"));
        assertThat(client.get(call(), retry, timeout()).get(0).get("symbol").asText()).isEqualTo("ITC");
        var req = server.takeRequest();
        assertThat(req.getRequestUrl().queryParameter("token")).isEqualTo("secret-key");
        assertThat(req.getRequestUrl().queryParameter("a")).isEqualTo("b");
    }

    @Test void pathVariablesAreEncoded() throws Exception {
        server.enqueue(new MockResponse().setBody("{}"));
        client.get(ApiCall.of("/api/v2/daily-quotes/{symbol}", Map.of("symbol", "M&M/X"), Map.of()), retry, timeout());
        assertThat(server.takeRequest().getPath()).startsWith("/api/v2/daily-quotes/M%26M%2FX?token=");
    }

    @Test void http429_honoursRetryAfter_andThenSucceeds() {
        server.enqueue(new MockResponse().setResponseCode(429).setHeader("Retry-After", "1"));
        server.enqueue(new MockResponse().setBody("[]"));
        assertThat(client.get(call(), new RetrySettings(5, 10, 2, 100), timeout()).isArray()).isTrue();
        assertThat(sleeps).hasSize(1);
        assertThat(sleeps.get(0)).isGreaterThanOrEqualTo(1_000);   // Retry-After wins over the (tiny) computed backoff
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @Test void a429PausesTheSharedLimiterForTheWholeBackoff_notJustTheFailingThread() {
        List<Long> penalties = new ArrayList<>();
        Throttle recording = new Throttle() { public long acquire() { return 0; } public void penalize(long nanos) { penalties.add(nanos / 1_000_000); } };
        var c = new FinedgeClient(server.url("/").toString(), "secret-key", Duration.ofSeconds(2), recording, new ObjectMapper(), null, null, sleeps::add, () -> 0.5);
        server.enqueue(new MockResponse().setResponseCode(429));
        server.enqueue(new MockResponse().setResponseCode(500));      // non-429 failures do not penalise the shared limiter
        server.enqueue(new MockResponse().setBody("[]"));
        c.get(call(), new RetrySettings(5, 10_000, 2, 120_000), timeout());
        assertThat(penalties).containsExactly(10_000L);               // equals the 10 s backoff the failing worker sleeps
        assertThat(sleeps).containsExactly(10_000L, 20_000L);
    }

    @Test void http500_exponentialBackoff_thenExhausted() {
        for (int i = 0; i < 5; i++) server.enqueue(new MockResponse().setResponseCode(500));
        assertThatThrownBy(() -> client.get(call(), retry, timeout())).isInstanceOf(TransientApiException.class)
                .satisfies(e -> assertThat(((FinedgeException) e).isRetryable()).isTrue());
        assertThat(server.getRequestCount()).isEqualTo(5);                     // 5 attempts including the first
        assertThat(sleeps).containsExactly(10_000L, 20_000L, 40_000L, 80_000L); // 10s x2 each time; jitter fixed at 1.0 for the test
    }

    @Test void backoffIsCappedAtMaxDelay() {
        var r = new RetrySettings(8, 10_000, 2, 120_000);
        for (int i = 0; i < 8; i++) server.enqueue(new MockResponse().setResponseCode(503));
        assertThatThrownBy(() -> client.get(call(), r, timeout())).isInstanceOf(TransientApiException.class);
        assertThat(sleeps).containsExactly(10_000L, 20_000L, 40_000L, 80_000L, 120_000L, 120_000L, 120_000L);
    }

    @Test void allDocumentedTransientStatusesAreRetried() {
        for (int code : new int[]{429, 500, 502, 503, 504}) {
            server.enqueue(new MockResponse().setResponseCode(code));
        }
        server.enqueue(new MockResponse().setBody("{}"));
        assertThat(client.get(call(), new RetrySettings(6, 10, 2, 100), timeout()).isObject()).isTrue();
        assertThat(server.getRequestCount()).isEqualTo(6);
    }

    @Test void http401_isNotRetried() {
        server.enqueue(new MockResponse().setResponseCode(401).setBody("\"unauthorized\""));
        assertThatThrownBy(() -> client.get(call(), retry, timeout())).isInstanceOf(AuthenticationException.class);
        assertThat(server.getRequestCount()).isEqualTo(1);
        assertThat(sleeps).isEmpty();
    }

    @Test void er0012_meansNotEntitledToThisResource_notBadCredentials() {
        server.enqueue(new MockResponse().setResponseCode(401).setBody("ER0012 - user not authorized to view this content"));
        assertThatThrownBy(() -> client.get(call(), retry, timeout())).isInstanceOf(NotEntitledException.class)
                .satisfies(e -> { assertThat(((FinedgeException) e).category()).isEqualTo("NOT_ENTITLED"); assertThat(((FinedgeException) e).isRetryable()).isFalse(); });
        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @Test void entitlementCodesAreReportedAsReceived() {
        for (String code : new String[]{"ER0012", "ER013", "ER017"}) {
            server.enqueue(new MockResponse().setResponseCode(401).setBody(code + " - whatever"));
            assertThatThrownBy(() -> client.get(call(), retry, timeout())).isInstanceOf(NotEntitledException.class).hasMessageContaining("(" + code + ")");
        }
    }

    @Test void er006_meansInvalidToken() {
        server.enqueue(new MockResponse().setResponseCode(401).setBody("ER006 - missing or invalid token"));
        assertThatThrownBy(() -> client.get(call(), retry, timeout())).isInstanceOf(AuthenticationException.class);
    }

    @Test void http400_isNotRetried() {
        server.enqueue(new MockResponse().setResponseCode(400));
        assertThatThrownBy(() -> client.get(call(), retry, timeout())).isInstanceOf(BadRequestException.class);
        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @Test void http404_isNotFound_notRetried() {
        server.enqueue(new MockResponse().setResponseCode(404).setBody("\"not found\""));
        assertThatThrownBy(() -> client.get(call(), retry, timeout())).isInstanceOf(NotFoundException.class);
        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @Test void invalidJson_isRetried_thenSucceeds() {
        server.enqueue(new MockResponse().setBody("[{\"symbol\":"));    // truncated
        server.enqueue(new MockResponse().setBody("[{\"symbol\":\"ITC\"}]"));
        assertThat(client.get(call(), retry, timeout()).size()).isEqualTo(1);
        assertThat(calls).extracting(CallInfo::outcome).containsExactly("IO_ERROR", "SUCCESS");
    }

    @Test void interruptedResponse_isRetried() {
        server.enqueue(new MockResponse().setBody("[1,2,3]").setSocketPolicy(SocketPolicy.DISCONNECT_DURING_RESPONSE_BODY));
        server.enqueue(new MockResponse().setBody("[1,2,3]"));
        assertThat(client.get(call(), retry, timeout()).size()).isEqualTo(3);
    }

    @Test void readTimeout_isRetried() {
        server.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
        server.enqueue(new MockResponse().setBody("[]"));
        client.get(call(), retry, Duration.ofMillis(300));
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @Test void connectionRefused_isRetried_thenFails() throws Exception {
        server.shutdown();
        assertThatThrownBy(() -> client.get(call(), new RetrySettings(3, 1, 2, 10), timeout())).isInstanceOf(TransientApiException.class);
        assertThat(calls).hasSize(3);
    }

    @Test void requestLogNeverContainsTheApiKey() {
        server.enqueue(new MockResponse().setBody("[]"));
        client.get(call(), retry, timeout());
        assertThat(calls.toString()).doesNotContain("secret-key");
    }

    @Test void missingKeyIsAConfigurationError() {
        var c = new FinedgeClient("http://x", "", Duration.ofSeconds(1), new RateLimiter(10), new ObjectMapper(), null, null);
        assertThatThrownBy(() -> c.get(call(), retry, timeout())).isInstanceOf(ConfigurationException.class);
    }

    @Test void retryAfterParsing() {
        assertThat(FinedgeClient.parseRetryAfter("7")).isEqualTo(7000);
        assertThat(FinedgeClient.parseRetryAfter("garbage")).isEqualTo(0);
        assertThat(FinedgeClient.parseRetryAfter(null)).isEqualTo(0);
    }
}

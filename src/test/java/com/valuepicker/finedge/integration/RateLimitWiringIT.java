package com.valuepicker.finedge.integration;

import com.valuepicker.finedge.client.ClusterRateLimiter;
import com.valuepicker.finedge.client.Throttle;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.TestPropertySource;

import static org.assertj.core.api.Assertions.assertThat;

/** The limiter bean built from the PRODUCTION defaults (300/min account limit x 0.5 headroom) really paces calls 400 ms apart. */
@TestPropertySource(properties = {"finedge.api.cluster-rate-limit=true", "finedge.api.rate-limit-per-minute=300", "finedge.api.rate-limit-headroom=0.5", "finedge.api.requests-per-second=1"})
class RateLimitWiringIT extends AbstractIT {
    @Autowired Throttle throttle;

    @Test void productionDefaultsPaceCallsAtMost150PerMinute() throws Exception {
        assertThat(throttle).isInstanceOf(ClusterRateLimiter.class);
        jdbc.update("UPDATE finedge_rate_limiter SET next_slot = clock_timestamp() WHERE limiter_id='finedge-api'");
        long[] t = new long[8];
        for (int i = 0; i < t.length; i++) { throttle.acquire(); t[i] = System.nanoTime(); }
        for (int i = 1; i < t.length; i++) assertThat((t[i] - t[i - 1]) / 1_000_000).as("gap %d", i).isGreaterThanOrEqualTo(350);   // 400 ms nominal
        assertThat((t[7] - t[0]) / 1_000_000).isGreaterThanOrEqualTo(2700);                                                      // 7 gaps x 400 ms
    }
}

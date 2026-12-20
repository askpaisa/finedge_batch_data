package com.valuepicker.finedge.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * All application settings. Precedence (highest first): per-job / per-dataset values in PostgreSQL
 * (finedge_dataset_config, finedge_retry_policy, finedge_reconciliation_config) > environment variables > these defaults.
 */
@Validated
@ConfigurationProperties(prefix = "finedge")
public class FinedgeProperties {
    /** dev | staging | production. Production requires finedge.migrate-confirmed=true before Flyway runs. */
    @NotBlank private String environment = "dev";
    @NotBlank private String defaultTimezone = "Asia/Kolkata";
    private String instanceId = "";
    @Valid private final Api api = new Api();
    @Valid private final Batch batch = new Batch();
    @Valid private final Recovery recovery = new Recovery();
    @Valid private final Reconciliation reconciliation = new Reconciliation();
    @Valid private final Alerts alerts = new Alerts();
    @Valid private final Security security = new Security();
    private boolean schedulerEnabled = true;
    @Valid private final Sync sync = new Sync();
    public Sync getSync() { return sync; }

    /** Copy into the ValuePicker table stock_corporate_announcement after each announcement load. Off unless switched on. */
    public static class Sync {
        private boolean announcements = false;
        /** After each index-master load, update index_stock_mapping for indexes that already exist. */
        private boolean indexStocks = false;
        public boolean isIndexStocks() { return indexStocks; } public void setIndexStocks(boolean v) { indexStocks = v; }
        /** How far back each run looks. Raise once to load older history, then put it back. */
        @Min(3) private int lookbackDays = 10;
        public boolean isAnnouncements() { return announcements; } public void setAnnouncements(boolean v) { announcements = v; }
        public int getLookbackDays() { return lookbackDays; } public void setLookbackDays(int v) { lookbackDays = v; }
    }
    /** Datasets this instance may run (e.g. ANNOUNCEMENTS_ALL). Empty = all datasets enabled in finedge_dataset_config. Other jobs are not scheduled and are refused. */
    private java.util.List<String> enabledDatasets = new java.util.ArrayList<>();
    public java.util.List<String> getEnabledDatasets() { return enabledDatasets; }
    public void setEnabledDatasets(java.util.List<String> v) { enabledDatasets = v; }
    /** True when this instance is allowed to run the dataset. */
    public boolean runsDataset(String datasetId) {
        return enabledDatasets == null || enabledDatasets.stream().noneMatch(s -> s != null && !s.isBlank())
                || enabledDatasets.stream().anyMatch(s -> s.trim().equalsIgnoreCase(datasetId));
    }
    private boolean migrateConfirmed = false;

    public static class Api {
        @NotBlank private String baseUrl = "https://data.finedgeapi.com";
        /** Sent as the documented `token` query parameter. Never logged. */
        private String apiKey = "";
        @Min(1) private int maxAttempts = 5;
        @Min(0) private long initialBackoffSeconds = 10;
        @Min(1) private double backoffMultiplier = 2;
        @Min(1) private long maxBackoffSeconds = 120;
        /** The account's FineEdge limit, shared by ALL pods and ALL jobs (owner-confirmed: 300 calls per minute). */
        @Min(1) private int rateLimitPerMinute = 300;
        /** Fraction of the limit actually used. Default 0.5 (150/min = 2.5 calls/s): live testing saw HTTP 429 at ~145 calls in a minute, below the stated 300, so either the window is counted differently or the key is shared with other callers. Raise it only after measuring. */
        @jakarta.validation.constraints.DecimalMin("0.1") @jakarta.validation.constraints.DecimalMax("1.0") private double rateLimitHeadroom = 0.5;
        /** true = coordinate through PostgreSQL so the limit holds across replicas; false = per-pod only. */
        private boolean clusterRateLimit = true;
        /** Per-pod rate used when clusterRateLimit=false, and as the degraded mode if the database limiter is unreachable. */
        @Min(1) private double requestsPerSecond = 1;
        @NotNull private Duration connectTimeout = Duration.ofSeconds(10);
        @NotNull private Duration readTimeout = Duration.ofSeconds(60);
        public String getBaseUrl() { return baseUrl; } public void setBaseUrl(String v) { baseUrl = v; }
        public String getApiKey() { return apiKey; } public void setApiKey(String v) { apiKey = v; }
        public int getMaxAttempts() { return maxAttempts; } public void setMaxAttempts(int v) { maxAttempts = v; }
        public long getInitialBackoffSeconds() { return initialBackoffSeconds; } public void setInitialBackoffSeconds(long v) { initialBackoffSeconds = v; }
        public double getBackoffMultiplier() { return backoffMultiplier; } public void setBackoffMultiplier(double v) { backoffMultiplier = v; }
        public long getMaxBackoffSeconds() { return maxBackoffSeconds; } public void setMaxBackoffSeconds(long v) { maxBackoffSeconds = v; }
        public int getRateLimitPerMinute() { return rateLimitPerMinute; } public void setRateLimitPerMinute(int v) { rateLimitPerMinute = v; }
        public double getRateLimitHeadroom() { return rateLimitHeadroom; } public void setRateLimitHeadroom(double v) { rateLimitHeadroom = v; }
        public boolean isClusterRateLimit() { return clusterRateLimit; } public void setClusterRateLimit(boolean v) { clusterRateLimit = v; }
        public double getRequestsPerSecond() { return requestsPerSecond; } public void setRequestsPerSecond(double v) { requestsPerSecond = v; }
        public Duration getConnectTimeout() { return connectTimeout; } public void setConnectTimeout(Duration v) { connectTimeout = v; }
        public Duration getReadTimeout() { return readTimeout; } public void setReadTimeout(Duration v) { readTimeout = v; }
    }

    public static class Batch {
        @Min(1) private int chunkSize = 500;
        /** Separate bounded pools so reconciliation/backfill cannot starve daily ingestion. */
        @Min(1) private int maxConcurrentJobs = 3;
        @Min(1) private int backfillConcurrency = 1;
        @Min(1) private int recoveryConcurrency = 2;
        @Min(1) private int reconciliationConcurrency = 1;
        @Min(0) private int queueCapacity = 50;
        public int getChunkSize() { return chunkSize; } public void setChunkSize(int v) { chunkSize = v; }
        public int getMaxConcurrentJobs() { return maxConcurrentJobs; } public void setMaxConcurrentJobs(int v) { maxConcurrentJobs = v; }
        public int getBackfillConcurrency() { return backfillConcurrency; } public void setBackfillConcurrency(int v) { backfillConcurrency = v; }
        public int getRecoveryConcurrency() { return recoveryConcurrency; } public void setRecoveryConcurrency(int v) { recoveryConcurrency = v; }
        public int getReconciliationConcurrency() { return reconciliationConcurrency; } public void setReconciliationConcurrency(int v) { reconciliationConcurrency = v; }
        public int getQueueCapacity() { return queueCapacity; } public void setQueueCapacity(int v) { queueCapacity = v; }
    }

    public static class Recovery {
        private boolean enabled = true;
        @Min(1) private int maxAttempts = 3;
        @NotBlank private String delaysMinutes = "5,15,45";
        @NotNull private Duration dispatchInterval = Duration.ofSeconds(30);
        @NotNull private Duration supervisorInterval = Duration.ofSeconds(60);
        @NotNull private Duration heartbeatInterval = Duration.ofSeconds(15);
        /** A run whose heartbeat lease is older than this is considered abandoned. */
        @NotNull private Duration leaseDuration = Duration.ofSeconds(90);
        @NotNull private Duration claimLease = Duration.ofMinutes(10);
        public boolean isEnabled() { return enabled; } public void setEnabled(boolean v) { enabled = v; }
        public int getMaxAttempts() { return maxAttempts; } public void setMaxAttempts(int v) { maxAttempts = v; }
        public String getDelaysMinutes() { return delaysMinutes; } public void setDelaysMinutes(String v) { delaysMinutes = v; }
        public Duration getDispatchInterval() { return dispatchInterval; } public void setDispatchInterval(Duration v) { dispatchInterval = v; }
        public Duration getSupervisorInterval() { return supervisorInterval; } public void setSupervisorInterval(Duration v) { supervisorInterval = v; }
        public Duration getHeartbeatInterval() { return heartbeatInterval; } public void setHeartbeatInterval(Duration v) { heartbeatInterval = v; }
        public Duration getLeaseDuration() { return leaseDuration; } public void setLeaseDuration(Duration v) { leaseDuration = v; }
        public Duration getClaimLease() { return claimLease; } public void setClaimLease(Duration v) { claimLease = v; }
    }

    public static class Reconciliation {
        private boolean enabled = true;
        @NotBlank private String cron = "0 0 2 ? * SUN";
        @Min(1) private int lookbackDays = 30;
        @NotBlank private String repairMode = "REPORT_ONLY";
        public boolean isEnabled() { return enabled; } public void setEnabled(boolean v) { enabled = v; }
        public String getCron() { return cron; } public void setCron(String v) { cron = v; }
        public int getLookbackDays() { return lookbackDays; } public void setLookbackDays(int v) { lookbackDays = v; }
        public String getRepairMode() { return repairMode; } public void setRepairMode(String v) { repairMode = v; }
    }

    public static class Alerts {
        /** Optional https webhook; set via env only (never via job config). */
        private String webhookUrl = "";
        @NotNull private Duration cooldown = Duration.ofMinutes(60);
        public String getWebhookUrl() { return webhookUrl; } public void setWebhookUrl(String v) { webhookUrl = v; }
        public Duration getCooldown() { return cooldown; } public void setCooldown(Duration v) { cooldown = v; }
    }

    public static class Security {
        /** username -> {bcrypt hash, roles}. Provided via env/secret; none are defaulted. */
        private List<User> users = new ArrayList<>();
        public List<User> getUsers() { return users; } public void setUsers(List<User> v) { users = v; }
        public static class User {
            private String username; private String passwordHash; private List<String> roles = new ArrayList<>();
            public String getUsername() { return username; } public void setUsername(String v) { username = v; }
            public String getPasswordHash() { return passwordHash; } public void setPasswordHash(String v) { passwordHash = v; }
            public List<String> getRoles() { return roles; } public void setRoles(List<String> v) { roles = v; }
        }
    }

    public String getEnvironment() { return environment; } public void setEnvironment(String v) { environment = v; }
    public String getDefaultTimezone() { return defaultTimezone; } public void setDefaultTimezone(String v) { defaultTimezone = v; }
    public boolean isMigrateConfirmed() { return migrateConfirmed; } public void setMigrateConfirmed(boolean v) { migrateConfirmed = v; }
    /** Unique per pod/process (hostname + random suffix) so a restarted pod never inherits a dead pod's leases. */
    public synchronized String getInstanceId() {
        if (instanceId == null || instanceId.isBlank()) {
            String host; try { host = java.net.InetAddress.getLocalHost().getHostName(); } catch (Exception e) { host = "finedge"; }
            instanceId = host + "-" + java.util.UUID.randomUUID().toString().substring(0, 6);
        }
        return instanceId;
    } public void setInstanceId(String v) { instanceId = v; }
    public boolean isSchedulerEnabled() { return schedulerEnabled; } public void setSchedulerEnabled(boolean v) { schedulerEnabled = v; }
    public Api getApi() { return api; } public Batch getBatch() { return batch; } public Recovery getRecovery() { return recovery; }
    public Reconciliation getReconciliation() { return reconciliation; } public Alerts getAlerts() { return alerts; } public Security getSecurity() { return security; }
}

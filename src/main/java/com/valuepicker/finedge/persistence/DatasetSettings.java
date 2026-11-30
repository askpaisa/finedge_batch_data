package com.valuepicker.finedge.persistence;

import com.valuepicker.finedge.client.RetrySettings;

import java.time.Duration;
import java.time.LocalDate;
import java.util.List;

/** Effective per-dataset settings: finedge_dataset_config + finedge_retry_policy (database overrides environment defaults). */
public record DatasetSettings(String datasetId, boolean enabled, LocalDate historyStart, LocalDate watermark, int lookbackDays, int windowDays,
                              int chunkSize, Duration apiTimeout, int dbTimeoutSeconds, int staleAfterHours, String dqPolicy,
                              RetrySettings http, int stepRetryLimit, int recoveryMaxAttempts, List<Integer> recoveryDelaysMinutes, List<String> symbolAllowlist) {}

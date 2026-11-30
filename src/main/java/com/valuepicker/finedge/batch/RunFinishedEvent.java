package com.valuepicker.finedge.batch;

import java.util.Map;

public record RunFinishedEvent(long runId, String jobId, String datasetId, String jobType, String runKey, String status, String category,
                               boolean retryable, String message, Map<String, String> params, Long batchInstanceId, Long batchExecutionId, String stopReason) {}

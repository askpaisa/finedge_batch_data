package com.valuepicker.finedge.batch;

import com.valuepicker.finedge.dataset.Dataset;
import com.valuepicker.finedge.persistence.DatasetSettings;

import java.time.LocalDate;
import java.util.Map;

public record LaunchContext(long runId, String jobId, String jobType, String runKey, String mode, Dataset dataset, DatasetSettings settings,
                            LocalDate from, LocalDate to, Map<String, String> params) {}

package com.valuepicker.finedge.dataset;

import java.time.LocalDate;
import java.util.Map;

/**
 * Unit of fetch, checkpoint and reconciliation. {@code scope} are equality filters applied to the DB table when the
 * partition is reconciled (e.g. symbol=ITC); from/to bound the dataset's date column (null = unbounded).
 */
public record Partition(String key, Map<String, String> scope, LocalDate from, LocalDate to) {}

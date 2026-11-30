package com.valuepicker.finedge.dataset;

import java.util.Map;

/** A normalised, validated record: typed values, canonical business key and content hash. */
public record Row(Map<String, Object> values, String businessKey, String hash) {}

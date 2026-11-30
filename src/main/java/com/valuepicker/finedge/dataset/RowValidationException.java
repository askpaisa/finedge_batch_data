package com.valuepicker.finedge.dataset;

public class RowValidationException extends RuntimeException {
    private final String rule;
    public RowValidationException(String rule, String message) { super(message); this.rule = rule; }
    public String rule() { return rule; }
}

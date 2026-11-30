package com.valuepicker.finedge.api;

import com.valuepicker.finedge.exception.FinedgeExceptions.*;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.ConstraintViolationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/** Consistent error body; never exposes stack traces or internal exception text for unexpected errors. */
@RestControllerAdvice
public class ApiExceptionHandler {
    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    private ResponseEntity<Map<String, Object>> body(HttpStatus s, String code, String msg, HttpServletRequest r) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("timestamp", Instant.now().toString()); m.put("status", s.value()); m.put("error", code); m.put("message", msg);
        m.put("path", r.getRequestURI()); m.put("correlationId", MDC.get("correlationId"));
        return ResponseEntity.status(s).body(m);
    }

    @ExceptionHandler(NotFoundResourceException.class) ResponseEntity<?> nf(NotFoundResourceException e, HttpServletRequest r) { return body(HttpStatus.NOT_FOUND, "NOT_FOUND", e.getMessage(), r); }
    @ExceptionHandler(ConflictException.class) ResponseEntity<?> conflict(ConflictException e, HttpServletRequest r) { return body(HttpStatus.CONFLICT, "CONFLICT", e.getMessage(), r); }
    @ExceptionHandler(DependencyUnmetException.class) ResponseEntity<?> dep(DependencyUnmetException e, HttpServletRequest r) { return body(HttpStatus.CONFLICT, "DEPENDENCY_UNMET", e.getMessage(), r); }
    @ExceptionHandler(ConfigurationException.class) ResponseEntity<?> cfg(ConfigurationException e, HttpServletRequest r) { return body(HttpStatus.SERVICE_UNAVAILABLE, "NOT_CONFIGURED", e.getMessage(), r); }
    @ExceptionHandler(BadRequestException.class) ResponseEntity<?> br(BadRequestException e, HttpServletRequest r) { return body(HttpStatus.BAD_REQUEST, "BAD_REQUEST", e.getMessage(), r); }
    @ExceptionHandler({IllegalArgumentException.class, ConstraintViolationException.class, HttpMessageNotReadableException.class,
            MissingServletRequestParameterException.class, MethodArgumentTypeMismatchException.class})
    ResponseEntity<?> invalid(Exception e, HttpServletRequest r) { return body(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "Invalid request: " + e.getClass().getSimpleName(), r); }
    @ExceptionHandler(MethodArgumentNotValidException.class) ResponseEntity<?> valid(MethodArgumentNotValidException e, HttpServletRequest r) {
        String msg = e.getBindingResult().getFieldErrors().stream().map(f -> f.getField() + " " + f.getDefaultMessage()).reduce((a, b) -> a + "; " + b).orElse("validation failed");
        return body(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED", msg, r);
    }
    @ExceptionHandler(NoResourceFoundException.class) ResponseEntity<?> noRoute(NoResourceFoundException e, HttpServletRequest r) { return body(HttpStatus.NOT_FOUND, "NOT_FOUND", "No such endpoint", r); }
    @ExceptionHandler(HttpRequestMethodNotSupportedException.class) ResponseEntity<?> method(HttpRequestMethodNotSupportedException e, HttpServletRequest r) { return body(HttpStatus.METHOD_NOT_ALLOWED, "METHOD_NOT_ALLOWED", "Method not allowed", r); }
    @ExceptionHandler(HttpMediaTypeNotSupportedException.class) ResponseEntity<?> media(HttpMediaTypeNotSupportedException e, HttpServletRequest r) { return body(HttpStatus.UNSUPPORTED_MEDIA_TYPE, "UNSUPPORTED_MEDIA_TYPE", "Use application/json", r); }
    @ExceptionHandler(AccessDeniedException.class) ResponseEntity<?> denied(AccessDeniedException e, HttpServletRequest r) { return body(HttpStatus.FORBIDDEN, "FORBIDDEN", "Insufficient role", r); }
    @ExceptionHandler(Exception.class) ResponseEntity<?> other(Exception e, HttpServletRequest r) {
        log.error("Unhandled error on {}", r.getRequestURI(), e);
        return body(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", "Unexpected error; quote the correlationId when reporting", r);
    }
}

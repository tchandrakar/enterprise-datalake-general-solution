package com.hilabs.lakehouse.control.exception;

import com.hilabs.lakehouse.control.model.ApiError;
import lombok.extern.slf4j.Slf4j;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.support.WebExchangeBindException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ServerWebExchange;

import java.sql.SQLException;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Centralises exception -> {@link ApiError} translation for every controller.
 * Each handler keeps a stable {@code code} so the UI can render targeted
 * messaging (e.g. "TABLE_NOT_FOUND" -> "This table no longer exists").
 */
@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(NotFoundException.class)
    public ResponseEntity<ApiError> notFound(NotFoundException ex, ServerWebExchange ex2) {
        return build(HttpStatus.NOT_FOUND, "NOT_FOUND", ex.getMessage(), ex2, null);
    }

    @ExceptionHandler({ NoSuchTableException.class, NoSuchNamespaceException.class })
    public ResponseEntity<ApiError> icebergNotFound(RuntimeException ex, ServerWebExchange ex2) {
        return build(HttpStatus.NOT_FOUND, "ICEBERG_NOT_FOUND", ex.getMessage(), ex2, null);
    }

    @ExceptionHandler(AlreadyExistsException.class)
    public ResponseEntity<ApiError> alreadyExists(AlreadyExistsException ex, ServerWebExchange ex2) {
        return build(HttpStatus.CONFLICT, "ALREADY_EXISTS", ex.getMessage(), ex2, null);
    }

    @ExceptionHandler(BadRequestException.class)
    public ResponseEntity<ApiError> badRequest(BadRequestException ex, ServerWebExchange ex2) {
        return build(HttpStatus.BAD_REQUEST, "BAD_REQUEST", ex.getMessage(), ex2, null);
    }

    @ExceptionHandler(WebExchangeBindException.class)
    public ResponseEntity<ApiError> validation(WebExchangeBindException ex, ServerWebExchange ex2) {
        Map<String, Object> details = new HashMap<>();
        details.put("fieldErrors",
                ex.getFieldErrors().stream()
                        .collect(Collectors.toMap(
                                fe -> fe.getField(),
                                fe -> fe.getDefaultMessage() == null ? "invalid" : fe.getDefaultMessage(),
                                (a, b) -> a)));
        return build(HttpStatus.UNPROCESSABLE_ENTITY, "VALIDATION_FAILED",
                "Request body failed validation", ex2, details);
    }

    @ExceptionHandler(QueryException.class)
    public ResponseEntity<ApiError> query(QueryException ex, ServerWebExchange ex2) {
        return build(HttpStatus.BAD_REQUEST, "QUERY_FAILED", ex.getMessage(), ex2, null);
    }

    @ExceptionHandler(SQLException.class)
    public ResponseEntity<ApiError> sql(SQLException ex, ServerWebExchange ex2) {
        log.warn("SQLException at {}: {}", ex2.getRequest().getPath(), ex.toString());
        Map<String, Object> details = new HashMap<>();
        details.put("sqlState", ex.getSQLState());
        details.put("errorCode", ex.getErrorCode());
        return build(HttpStatus.BAD_REQUEST, "SQL_ERROR", ex.getMessage(), ex2, details);
    }

    @ExceptionHandler(UpstreamException.class)
    public ResponseEntity<ApiError> upstream(UpstreamException ex, ServerWebExchange ex2) {
        log.warn("Upstream '{}' failed: {}", ex.getUpstream(), ex.getMessage());
        Map<String, Object> details = new HashMap<>();
        details.put("upstream", ex.getUpstream());
        return build(HttpStatus.BAD_GATEWAY, "UPSTREAM_ERROR", ex.getMessage(), ex2, details);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ApiError> illegalArg(IllegalArgumentException ex, ServerWebExchange ex2) {
        return build(HttpStatus.BAD_REQUEST, "ILLEGAL_ARGUMENT", ex.getMessage(), ex2, null);
    }

    @ExceptionHandler(Throwable.class)
    public ResponseEntity<ApiError> generic(Throwable ex, ServerWebExchange ex2) {
        log.error("Unhandled error at {}: {}", ex2.getRequest().getPath(), ex.toString(), ex);
        return build(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL",
                ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage(), ex2, null);
    }

    private static ResponseEntity<ApiError> build(HttpStatus status, String code, String msg,
                                                  ServerWebExchange exchange, Map<String, Object> details) {
        ApiError body = new ApiError(
                Instant.now(),
                status.value(),
                status.getReasonPhrase(),
                code,
                msg == null ? "" : msg,
                exchange.getRequest().getPath().value(),
                details
        );
        return ResponseEntity.status(status).body(body);
    }
}

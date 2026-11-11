package com.barclays.trade.exception;

import com.barclays.trade.dto.response.ApiResponse;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.client.RestClientResponseException;
import java.util.Map;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<?> handleValidation(MethodArgumentNotValidException ex) {
        var errors = ex.getBindingResult().getFieldErrors().stream()
                .map(error -> Map.of("field", error.getField(), "message",
                        error.getDefaultMessage() == null ? "Invalid value" : error.getDefaultMessage()))
                .toList();
        return ResponseEntity.badRequest().body(Map.of(
                "success", false, "message", "Request validation failed.", "errors", errors));
    }

    @ExceptionHandler(RestClientResponseException.class)
    public ResponseEntity<?> handleCouchDb(RestClientResponseException ex) {
        HttpStatus status = ex.getStatusCode().value() == 404 ? HttpStatus.NOT_FOUND
                : ex.getStatusCode().value() == 409 ? HttpStatus.CONFLICT : HttpStatus.SERVICE_UNAVAILABLE;
        return ResponseEntity.status(status).body(Map.of(
                "success", false, "message", status == HttpStatus.NOT_FOUND ? "Record not found." : status == HttpStatus.CONFLICT ? "The record changed. Refresh and retry." : "Database unavailable.",
                "databaseStatus", ex.getStatusCode().value()));
    }

    @ExceptionHandler(org.springframework.web.server.ResponseStatusException.class)
    public ResponseEntity<?> handleStatus(org.springframework.web.server.ResponseStatusException ex) {
        return ResponseEntity.status(ex.getStatusCode()).body(Map.of("success", false, "message", ex.getReason() == null ? "Request failed." : ex.getReason()));
    }

    @ExceptionHandler(org.springframework.http.converter.HttpMessageNotReadableException.class)
    public ResponseEntity<?> handleMalformed(Exception ex) {
        return ResponseEntity.badRequest().body(Map.of("success", false, "message", "Invalid JSON request or field value."));
    }

    @ExceptionHandler(org.springframework.web.client.ResourceAccessException.class)
    public ResponseEntity<?> handleUnavailable(Exception ex) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of("success", false, "message", "CouchDB is unavailable."));
    }

    @ExceptionHandler({org.springframework.web.method.annotation.MethodArgumentTypeMismatchException.class,
            org.springframework.web.bind.MissingServletRequestParameterException.class})
    public ResponseEntity<?> handleParameter(Exception ex) {
        return ResponseEntity.badRequest().body(Map.of("success", false, "message", "Invalid or missing request parameter."));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<?> handleUnexpected(Exception ex) {
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(Map.of(
                "success", false, "message", "An unexpected server error occurred."));
    }
}

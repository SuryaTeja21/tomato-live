package com.tomato.common;

import java.util.stream.Collectors;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.*;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

@RestControllerAdvice
public class ErrorHandler extends ResponseEntityExceptionHandler {

    @Override
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException ex,
            HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        String fields = ex.getBindingResult().getFieldErrors().stream()
            .map(e -> e.getField() + ": " + (e.getDefaultMessage() == null ? "invalid" : e.getDefaultMessage()))
            .collect(Collectors.joining("; "));
        String global = ex.getBindingResult().getGlobalErrors().stream()
            .map(e -> e.getObjectName() + ": " + (e.getDefaultMessage() == null ? "invalid" : e.getDefaultMessage()))
            .collect(Collectors.joining("; "));
        String msg = !fields.isBlank() ? fields : (!global.isBlank() ? global : "Validation failed");
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
            .contentType(MediaType.APPLICATION_JSON)
            .body(ApiError.of("BAD_REQUEST", msg));
    }

    // Every built-in Spring MVC error (bad JSON, validation, 404, 405) passes through here.
    @Override
    protected ResponseEntity<Object> handleExceptionInternal(Exception ex, Object body,
            HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        HttpStatus s = HttpStatus.valueOf(status.value());
        HttpHeaders outHeaders = new HttpHeaders();
        if (headers != null) outHeaders.putAll(headers);
        outHeaders.setContentType(MediaType.APPLICATION_JSON);
        return new ResponseEntity<>(ApiError.of(s.name(), s.getReasonPhrase()), outHeaders, status);
    }

    @ExceptionHandler(ResponseStatusException.class)
    ResponseEntity<ApiError> status(ResponseStatusException ex) {
        HttpStatus s = HttpStatus.valueOf(ex.getStatusCode().value());
        return ResponseEntity.status(s).contentType(MediaType.APPLICATION_JSON)
            .body(ApiError.of(s.name(), ex.getReason()));
    }

    @ExceptionHandler(AccessDeniedException.class)
    ResponseEntity<ApiError> denied(AccessDeniedException ex) {
        return ResponseEntity.status(403).contentType(MediaType.APPLICATION_JSON)
            .body(ApiError.of("FORBIDDEN", "Not allowed"));
    }

    @ExceptionHandler(DataIntegrityViolationException.class)
    ResponseEntity<ApiError> conflict(DataIntegrityViolationException ex) {
        return ResponseEntity.status(409).contentType(MediaType.APPLICATION_JSON)
            .body(ApiError.of("CONFLICT", "Request conflicts with existing data"));
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<ApiError> unexpected(Exception ex) {
        LoggerFactory.getLogger(ErrorHandler.class).error("Unhandled error", ex);
        return ResponseEntity.status(500).contentType(MediaType.APPLICATION_JSON)
            .body(ApiError.of("INTERNAL_ERROR", "Something went wrong"));
    }
}

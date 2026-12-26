package com.example.jobforge.common;

import jakarta.validation.ConstraintViolationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import java.net.URI;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ProblemDetail handleValidation(MethodArgumentNotValidException ex) {
        ProblemDetail problem = problem(
                HttpStatus.BAD_REQUEST,
                "urn:jobforge:error:validation-failed",
                "Validation Failed",
                "Request body failed validation."
        );
        Map<String, String> fieldErrors = new LinkedHashMap<>();
        for (FieldError error : ex.getBindingResult().getFieldErrors()) {
            fieldErrors.put(error.getField(), error.getDefaultMessage());
        }
        problem.setProperty("errors", fieldErrors);
        return problem;
    }

    @ExceptionHandler(ConstraintViolationException.class)
    public ProblemDetail handleConstraintViolation(ConstraintViolationException ex) {
        ProblemDetail problem = problem(
                HttpStatus.BAD_REQUEST,
                "urn:jobforge:error:validation-failed",
                "Validation Failed",
                ex.getMessage()
        );
        Map<String, String> violations = new LinkedHashMap<>();
        ex.getConstraintViolations().forEach(v -> violations.put(v.getPropertyPath().toString(), v.getMessage()));
        problem.setProperty("errors", violations);
        return problem;
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ProblemDetail handleUnreadableMessage(HttpMessageNotReadableException ex) {
        return problem(
                HttpStatus.BAD_REQUEST,
                "urn:jobforge:error:malformed-request",
                "Malformed Request Body",
                "Request body could not be parsed."
        );
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ProblemDetail handleTypeMismatch(MethodArgumentTypeMismatchException ex) {
        String detail = "Invalid value '" + ex.getValue() + "' for parameter '" + ex.getName() + "'.";
        return problem(
                HttpStatus.BAD_REQUEST,
                "urn:jobforge:error:invalid-parameter",
                "Invalid Parameter",
                detail
        );
    }

    @ExceptionHandler(UnsupportedJobTypeException.class)
    public ProblemDetail handleUnsupportedJobType(UnsupportedJobTypeException ex) {
        ProblemDetail problem = problem(
                HttpStatus.BAD_REQUEST,
                "urn:jobforge:error:unsupported-job-type",
                "Unsupported Job Type",
                ex.getMessage()
        );
        problem.setProperty("supportedJobTypes", ex.getSupportedJobTypes());
        return problem;
    }

    @ExceptionHandler(InvalidCronExpressionException.class)
    public ProblemDetail handleInvalidCron(InvalidCronExpressionException ex) {
        return problem(
                HttpStatus.BAD_REQUEST,
                "urn:jobforge:error:invalid-cron-expression",
                "Invalid Cron Expression",
                ex.getMessage()
        );
    }

    @ExceptionHandler(DuplicateResourceException.class)
    public ProblemDetail handleDuplicateResource(DuplicateResourceException ex) {
        return problem(
                HttpStatus.CONFLICT,
                "urn:jobforge:error:duplicate-resource",
                "Duplicate Resource",
                ex.getMessage()
        );
    }

    @ExceptionHandler(ResourceNotFoundException.class)
    public ProblemDetail handleNotFound(ResourceNotFoundException ex) {
        return problem(
                HttpStatus.NOT_FOUND,
                "urn:jobforge:error:not-found",
                "Resource Not Found",
                ex.getMessage()
        );
    }

    @ExceptionHandler(InvalidJobStateException.class)
    public ProblemDetail handleInvalidState(InvalidJobStateException ex) {
        return problem(
                HttpStatus.CONFLICT,
                "urn:jobforge:error:invalid-job-state",
                "Invalid Job State Transition",
                ex.getMessage()
        );
    }

    @ExceptionHandler(DataIntegrityViolationException.class)
    public ProblemDetail handleDataIntegrity(DataIntegrityViolationException ex) {
        log.warn("Data integrity violation: {}", ex.getMostSpecificCause().getMessage());
        return problem(
                HttpStatus.CONFLICT,
                "urn:jobforge:error:conflict",
                "Data Integrity Conflict",
                "The request conflicts with existing data."
        );
    }

    @ExceptionHandler(Exception.class)
    public ProblemDetail handleUnexpected(Exception ex) {
        log.error("Unhandled exception", ex);
        return problem(
                HttpStatus.INTERNAL_SERVER_ERROR,
                "urn:jobforge:error:internal-error",
                "Internal Server Error",
                "An unexpected error occurred."
        );
    }

    private ProblemDetail problem(HttpStatus status, String type, String title, String detail) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, detail);
        pd.setType(URI.create(type));
        pd.setTitle(title);
        pd.setProperty("timestamp", Instant.now());
        return pd;
    }
}

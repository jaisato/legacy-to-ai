package com.jasato.legacy.web;

import com.jasato.legacy.domain.DomainException;
import jakarta.validation.ConstraintViolationException;
import java.util.Map;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestControllerAdvice
public class ApiErrors {
  @ExceptionHandler(DomainException.class)
  ResponseEntity<?> domain(DomainException error) {
    return ResponseEntity.status(error.status()).body(Map.of("error", error.getMessage()));
  }

  @ExceptionHandler(DataIntegrityViolationException.class)
  ResponseEntity<?> integrity(DataIntegrityViolationException error) {
    return ResponseEntity.status(409)
        .body(Map.of("error", "Operation conflicts with existing data"));
  }

  @ExceptionHandler({
    ConstraintViolationException.class,
    org.springframework.web.bind.MethodArgumentNotValidException.class,
    org.springframework.web.method.annotation.MethodArgumentTypeMismatchException.class,
    org.springframework.http.converter.HttpMessageNotReadableException.class,
    org.springframework.web.bind.MissingRequestHeaderException.class,
    org.springframework.web.bind.MissingServletRequestParameterException.class
  })
  ResponseEntity<?> validation(Exception error) {
    return ResponseEntity.badRequest().body(Map.of("error", "Invalid request"));
  }
}

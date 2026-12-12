package com.cdclab.controlplane;

import com.cdclab.observability.CorrelationId;
import com.cdclab.observability.ErrorResponse;
import com.cdclab.observability.RequestLogBuffer;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.ObjectMapper;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
@RestControllerAdvice
public final class ApiErrors extends OncePerRequestFilter {
  private static final Logger LOG = LoggerFactory.getLogger(ApiErrors.class);
  private static final String BUFFER = RequestLogBuffer.class.getName();
  private final tools.jackson.databind.ObjectWriter mapper;

  public ApiErrors(ObjectMapper mapper) {
    this.mapper = mapper.writerFor(ErrorResponse.class);
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest req, HttpServletResponse res, FilterChain chain)
      throws IOException, ServletException {
    try (var logs =
        RequestLogBuffer.open(CorrelationId.fromHeader(req.getHeader("X-Correlation-Id")))) {
      req.setAttribute(BUFFER, logs);
      res.setHeader("X-Correlation-Id", logs.correlationId().toString());
      try {
        chain.doFilter(req, res);
      } catch (Exception e) {
        if (res.isCommitted()) {
          throw e;
        }
        handle(e, req, res);
      }
    }
  }

  @ExceptionHandler(Exception.class)
  public void handle(Exception ex, HttpServletRequest req, HttpServletResponse res)
      throws IOException {
    if (ex instanceof ApiFailure f) {
      write(req, res, f.status, f.code);
    } else if (ex instanceof org.springframework.http.converter.HttpMessageNotReadableException) {
      write(req, res, 400, "VALIDATION_ERROR");
    } else if (ex instanceof org.springframework.web.ErrorResponse e
        && e.getStatusCode().is4xxClientError()) {
      write(req, res, e.getStatusCode().value(), "VALIDATION_ERROR");
    } else {
      LOG.error("Unhandled API exception", ex);
      write(req, res, 500, "INTERNAL_ERROR");
    }
  }

  public void write(HttpServletRequest req, HttpServletResponse res, int status, String code)
      throws IOException {
    LOG.warn("API request rejected");
    res.resetBuffer();
    res.setStatus(status);
    res.setContentType("application/json");
    var logs = (RequestLogBuffer) req.getAttribute(BUFFER);
    mapper.writeValue(
        res.getOutputStream(), ErrorResponse.from(code, code.replace('_', ' '), logs));
  }
}

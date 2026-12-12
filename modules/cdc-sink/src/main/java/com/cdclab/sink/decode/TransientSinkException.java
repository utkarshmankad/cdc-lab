package com.cdclab.sink.decode;

/**
 * A failure that may succeed on retry (Schema Registry, Kafka or the lakehouse unavailable). The
 * batch is not committed and is processed again; the record is never sent to the DLQ.
 */
public final class TransientSinkException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  /**
   * Creates the exception.
   *
   * @param message what failed
   * @param cause the underlying failure, may be {@code null}
   */
  public TransientSinkException(String message, Throwable cause) {
    super(message, cause);
  }
}

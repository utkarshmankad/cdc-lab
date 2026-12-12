package com.cdclab.sink.decode;

/**
 * A record that can never be processed, whatever is retried: corrupt bytes, an unknown schema, or
 * an envelope without the fields the sink needs. Such records go to {@code cdc.dlq} and their
 * offset advances (specs.md section 3, "Poison Pills").
 */
public final class PoisonPillException extends Exception {

  private static final long serialVersionUID = 1L;

  /**
   * Creates the exception.
   *
   * @param message what is wrong with the record; must not contain record data
   */
  public PoisonPillException(String message) {
    super(message);
  }

  /**
   * Creates the exception with its cause.
   *
   * @param message what is wrong with the record; must not contain record data
   * @param cause the underlying parse failure
   */
  public PoisonPillException(String message, Throwable cause) {
    super(message, cause);
  }
}

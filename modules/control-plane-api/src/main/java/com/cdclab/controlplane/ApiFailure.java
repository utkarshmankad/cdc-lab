package com.cdclab.controlplane;

final class ApiFailure extends RuntimeException {
  private static final long serialVersionUID = 1L;
  final int status;
  final String code;

  ApiFailure(int status, String code) {
    super(code);
    this.status = status;
    this.code = code;
  }
}

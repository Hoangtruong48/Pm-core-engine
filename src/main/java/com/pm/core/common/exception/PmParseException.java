package com.pm.core.common.exception;

public class PmParseException extends RuntimeException {

    public PmParseException(String message) {
        super(message);
    }

    public PmParseException(String message, Throwable cause) {
        super(message, cause);
    }
}

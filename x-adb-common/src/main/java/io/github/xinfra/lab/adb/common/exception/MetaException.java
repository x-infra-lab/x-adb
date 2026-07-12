package io.github.xinfra.lab.adb.common.exception;

public class MetaException extends Exception {
    public MetaException(String message) {
        super(message);
    }

    public MetaException(String message, Throwable cause) {
        super(message, cause);
    }
}

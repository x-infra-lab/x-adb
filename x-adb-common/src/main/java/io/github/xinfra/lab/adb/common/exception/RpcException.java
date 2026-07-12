package io.github.xinfra.lab.adb.common.exception;

public class RpcException extends RuntimeException {

    private final String host;
    private final int port;
    private final String operation;
    private final boolean retryable;

    public RpcException(String host, int port, String operation, boolean retryable,
                        String message, Throwable cause) {
        super(operation + " failed on " + host + ":" + port + " - " + message, cause);
        this.host = host;
        this.port = port;
        this.operation = operation;
        this.retryable = retryable;
    }

    public String getHost() { return host; }
    public int getPort() { return port; }
    public String getOperation() { return operation; }
    public boolean isRetryable() { return retryable; }

    public static class RpcTimeoutException extends RpcException {
        public RpcTimeoutException(String host, int port, String operation, Throwable cause) {
            super(host, port, operation, true, "timeout", cause);
        }
    }

    public static class RpcUnavailableException extends RpcException {
        public RpcUnavailableException(String host, int port, String operation, Throwable cause) {
            super(host, port, operation, true, "unavailable", cause);
        }
    }
}

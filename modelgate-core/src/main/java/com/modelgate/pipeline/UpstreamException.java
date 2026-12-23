package com.modelgate.pipeline;

/**
 * The upstream answered, but not with a success status, or the gateway could not complete the exchange with it.
 */
public class UpstreamException extends RuntimeException {

    private final int status;
    private final String body;

    public UpstreamException(int status, String body) {
        super("upstream returned " + status);
        this.status = status;
        this.body = body == null ? "" : body;
    }

    public UpstreamException(int status, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
        this.body = "";
    }

    public int status() {
        return status;
    }

    public String body() {
        return body;
    }
}

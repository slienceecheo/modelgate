package com.modelgate.pipeline;

/** The upstream answered, but not with a success status. */
public class UpstreamException extends RuntimeException {

    private final int status;
    private final String body;

    public UpstreamException(int status, String body) {
        super("upstream returned " + status);
        this.status = status;
        this.body = body == null ? "" : body;
    }

    public int status() {
        return status;
    }

    public String body() {
        return body;
    }
}

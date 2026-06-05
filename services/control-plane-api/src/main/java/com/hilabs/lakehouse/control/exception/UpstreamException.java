package com.hilabs.lakehouse.control.exception;

/**
 * Thrown when a downstream system (Spark master, Kafka, Trino, producer-svc)
 * returns an error that isn't the user's fault.
 */
public class UpstreamException extends RuntimeException {
    private final String upstream;

    public UpstreamException(String upstream, String message) {
        super(message);
        this.upstream = upstream;
    }

    public UpstreamException(String upstream, String message, Throwable cause) {
        super(message, cause);
        this.upstream = upstream;
    }

    public String getUpstream() { return upstream; }
}

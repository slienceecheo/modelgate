package com.modelgate.access;

/** The request body is not a valid chat-completions request. */
public class InvalidRequestException extends RuntimeException {

    public InvalidRequestException(String message) {
        super(message);
    }
}

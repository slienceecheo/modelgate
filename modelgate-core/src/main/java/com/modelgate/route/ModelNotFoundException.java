package com.modelgate.route;

/** The requested model alias is not configured, or the service it points at is missing or disabled. */
public class ModelNotFoundException extends RuntimeException {

    public ModelNotFoundException(String model) {
        super("unknown model: " + model);
    }
}

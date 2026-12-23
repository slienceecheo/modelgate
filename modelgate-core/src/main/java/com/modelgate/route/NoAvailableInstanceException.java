package com.modelgate.route;

/** The alias resolved, but every endpoint behind it is disabled or unhealthy. */
public class NoAvailableInstanceException extends RuntimeException {

    public NoAvailableInstanceException(String model) {
        super("no available instance for model: " + model);
    }
}

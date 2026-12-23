package com.modelgate.route;

/** The alias resolved, but every endpoint behind it is disabled, down or open-circuited. */
public class NoAvailableInstanceException extends RuntimeException {

    public NoAvailableInstanceException(String target) {
        super("no available instance for: " + target);
    }
}

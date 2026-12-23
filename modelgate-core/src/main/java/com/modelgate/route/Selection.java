package com.modelgate.route;

import com.modelgate.circuit.CircuitBreaker;
import com.modelgate.spi.InstanceView;

/**
 * The outcome of selecting an endpoint for one request.
 *
 * @param instance    the endpoint to call
 * @param adapterType the protocol that endpoint speaks; carried here so the caller does not resolve twice
 * @param breaker     that endpoint's breaker, so the caller can report the outcome back without a second lookup
 * @param probePermit true when this caller took the single HALF_OPEN probe permit; the caller must then settle
 *                    the permit with {@code onSuccess}, {@code onFailure} or {@code release}
 */
public record Selection(InstanceView instance, String adapterType, CircuitBreaker breaker, boolean probePermit) {
}

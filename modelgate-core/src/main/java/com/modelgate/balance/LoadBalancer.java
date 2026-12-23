package com.modelgate.balance;

import com.modelgate.spi.InstanceView;

import java.util.List;

/** Picks one endpoint out of the candidates that already passed health and circuit filtering. */
public interface LoadBalancer {

    /** Name this policy is configured under, e.g. {@code swrr} or {@code least-in-flight}. */
    String name();

    /**
     * @param candidates  non-empty list of eligible endpoints
     * @param affinityKey request-scoped key for sticky routing, null when the caller has none
     */
    InstanceView pick(List<InstanceView> candidates, String affinityKey);
}

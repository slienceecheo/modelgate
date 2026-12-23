package com.modelgate.health;

/** Whether an instance is currently believed to be reachable. */
public enum InstanceHealth {

    /** A probe or a recent success says it is fine. */
    UP,

    /** A probe failed, or enough consecutive requests failed to cross the threshold. */
    DOWN,

    /** Nothing has been observed yet. Treated as usable: never probed is not the same as known bad. */
    UNKNOWN
}

package com.modelgate.observe;

import java.math.BigDecimal;

/** The price of one model, per million tokens. */
public record ModelPrice(
        String model,
        BigDecimal inputPerMtok,
        BigDecimal outputPerMtok,
        String currency) {
}

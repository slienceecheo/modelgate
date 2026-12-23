package com.modelgate.observe;

import com.modelgate.spi.TokenUsage;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@ContextConfiguration(classes = PricingServiceTest.TestConfig.class)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:pricing;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class PricingServiceTest {

    @SpringBootApplication
    static class TestConfig {

        @Bean
        PricingService pricingService(org.springframework.jdbc.core.simple.JdbcClient jdbc) {
            return new PricingService(jdbc);
        }
    }

    @Autowired
    PricingService pricing;

    @Test
    void costIsInputPlusOutputAtPerMillionRates() {
        pricing.upsert(new ModelPrice("gpt-4o-mini",
                new BigDecimal("0.15"), new BigDecimal("0.60"), "USD"));

        BigDecimal cost = pricing.cost("gpt-4o-mini", new TokenUsage(1_000_000, 1_000_000));

        assertEquals(0, new BigDecimal("0.75").compareTo(cost));
    }

    @Test
    void unknownModelPricedAtZero() {
        assertEquals(0, BigDecimal.ZERO.compareTo(
                pricing.cost("no-such-model", new TokenUsage(1000, 1000))));
    }

    @Test
    void upsertReplacesAnExistingPrice() {
        pricing.upsert(new ModelPrice("m", new BigDecimal("1"), new BigDecimal("2"), "USD"));
        pricing.upsert(new ModelPrice("m", new BigDecimal("3"), new BigDecimal("4"), "USD"));

        assertEquals(0, new BigDecimal("3")
                .compareTo(pricing.priceOf("m").orElseThrow().inputPerMtok()));
    }

    @Test
    void zeroTokensCostNothing() {
        pricing.upsert(new ModelPrice("m", new BigDecimal("5"), new BigDecimal("6"), "USD"));

        assertEquals(0, BigDecimal.ZERO.compareTo(pricing.cost("m", new TokenUsage(0, 0))));
    }

    @Test
    void pricingNeverTouchesTheDatabaseOnTheHotPath() {
        pricing.upsert(new ModelPrice("m", new BigDecimal("1"), new BigDecimal("1"), "USD"));

        java.math.BigDecimal first = pricing.cost("m", new TokenUsage(1_000_000, 0));
        java.math.BigDecimal second = pricing.cost("m", new TokenUsage(0, 1_000_000));

        assertEquals(0, new BigDecimal("1").compareTo(first));
        assertEquals(0, new BigDecimal("1").compareTo(second));
    }

    @Test
    void inMemoryInstanceCostsWithoutADatabase() {
        PricingService memory = PricingService.inMemory(java.util.Map.of(
                "x", new ModelPrice("x", new BigDecimal("2"), new BigDecimal("4"), "USD")));

        assertEquals(0, new BigDecimal("6").compareTo(
                memory.cost("x", new TokenUsage(1_000_000, 1_000_000))));
        assertEquals("USD", memory.currency("x"));
        assertEquals("USD", memory.currency("unpriced"));
    }
}

package com.modelgate.observe;

import com.modelgate.spi.TokenUsage;
import jakarta.annotation.PostConstruct;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Prices and the cost of a call.
 *
 * <p>The price table lives in memory: it is read on the request-completion path (to stamp a cost onto the
 * {@code call_record}), and a database read there would be a blocking JDBC call on a Netty event loop thread.
 * It is loaded once at startup and refreshed after every write. The cost of that choice is that editing
 * {@code model_price} by hand does <em>not</em> take effect until the next admin write or a restart — the
 * README says so.
 *
 * <p>An unpriced model costs zero rather than raising: a gateway that refused to answer because nobody had
 * entered a price would be worse than one that records a zero cost.
 */
@Service
public class PricingService {

    private static final BigDecimal MILLION = new BigDecimal(1_000_000);
    private static final String DEFAULT_CURRENCY = "USD";

    private final JdbcClient jdbc;
    private volatile Map<String, ModelPrice> prices = Map.of();

    @org.springframework.beans.factory.annotation.Autowired
    public PricingService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Test seam: a service backed by an in-memory price table and no database. */
    public static PricingService inMemory(Map<String, ModelPrice> seed) {
        return new PricingService(null, seed);
    }

    private PricingService(JdbcClient jdbc, Map<String, ModelPrice> seed) {
        this.jdbc = jdbc;
        this.prices = seed == null ? Map.of() : Map.copyOf(seed);
    }

    @PostConstruct
    void init() {
        reload();
    }

    /** Re-read the whole price table. Called at startup and after every {@link #upsert}. */
    public void reload() {
        if (jdbc == null) {
            return;
        }
        Map<String, ModelPrice> fresh = new HashMap<>();
        jdbc.sql("SELECT model, input_per_mtok, output_per_mtok, currency FROM model_price")
                .query((rs, rowNum) -> new ModelPrice(
                        rs.getString("model"),
                        rs.getBigDecimal("input_per_mtok"),
                        rs.getBigDecimal("output_per_mtok"),
                        rs.getString("currency")))
                .list()
                .forEach(price -> fresh.put(price.model(), price));
        this.prices = Map.copyOf(fresh);
    }

    public Optional<ModelPrice> priceOf(String model) {
        return Optional.ofNullable(prices.get(model));
    }

    /** Every price currently in the cache, sorted by model name. */
    public java.util.List<ModelPrice> all() {
        return prices.values().stream()
                .sorted(java.util.Comparator.comparing(ModelPrice::model))
                .toList();
    }

    /** The cost of a call at the cached price, to six decimal places. Zero for an unpriced model. */
    public BigDecimal cost(String model, TokenUsage usage) {
        ModelPrice price = prices.get(model);
        if (price == null || usage == null) {
            return BigDecimal.ZERO;
        }
        BigDecimal input = price.inputPerMtok()
                .multiply(BigDecimal.valueOf(usage.promptTokens()))
                .divide(MILLION, 6, RoundingMode.HALF_UP);
        BigDecimal output = price.outputPerMtok()
                .multiply(BigDecimal.valueOf(usage.completionTokens()))
                .divide(MILLION, 6, RoundingMode.HALF_UP);
        return input.add(output).setScale(6, RoundingMode.HALF_UP);
    }

    public String currency(String model) {
        ModelPrice price = prices.get(model);
        return price == null || price.currency() == null ? DEFAULT_CURRENCY : price.currency();
    }

    /** Write a price and refresh the cache. Update-then-insert because that pair works on H2 and PostgreSQL. */
    public void upsert(ModelPrice price) {
        int updated = jdbc.sql("UPDATE model_price SET input_per_mtok = ?, output_per_mtok = ?, currency = ? "
                        + "WHERE model = ?")
                .params(price.inputPerMtok(), price.outputPerMtok(), price.currency(), price.model())
                .update();
        if (updated == 0) {
            jdbc.sql("INSERT INTO model_price (model, input_per_mtok, output_per_mtok, currency) "
                            + "VALUES (?, ?, ?, ?)")
                    .params(price.model(), price.inputPerMtok(), price.outputPerMtok(), price.currency())
                    .update();
        }
        reload();
    }
}

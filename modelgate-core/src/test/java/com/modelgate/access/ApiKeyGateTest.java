package com.modelgate.access;

import com.modelgate.control.admin.ApiKeyRepository;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The allow-list decides, and its default is "off".
 *
 * <p>Off is the documented default: the README has always said the data plane does not authenticate callers.
 * Turning it on must refuse callers whose key is not registered — by <em>identity</em>, the 16-hex truncation
 * the limiter also uses, never the raw secret.
 */
class ApiKeyGateTest {

    /** Only the two methods the gate calls are exercised; the rest of the repository is not needed here. */
    private static final class FakeRepository extends ApiKeyRepository {

        private List<ApiKeyRow> rows;

        FakeRepository(List<ApiKeyRow> rows) {
            super(null);
            this.rows = rows;
        }

        @Override
        public List<ApiKeyRow> list() {
            return rows;
        }
    }

    @Test
    void withTheGateOffEveryIdentityIsAllowed() {
        ApiKeyGate gate = new ApiKeyGate(new FakeRepository(List.of()), false);

        assertTrue(gate.allows("anything"));
        assertTrue(gate.allows(null), "off means off: a request without a key is not refused");
        assertFalse(gate.enabled());
    }

    @Test
    void withTheGateOnOnlyEnabledIdentitiesAreAllowed() {
        String id = ApiKeyIdentity.of("sk-valid-1");
        ApiKeyRepository.ApiKeyRow enabled = new ApiKeyRepository.ApiKeyRow(1, id, "ci", true);
        ApiKeyRepository.ApiKeyRow disabled = new ApiKeyRepository.ApiKeyRow(
                2, ApiKeyIdentity.of("sk-disabled-1"), "old", false);
        ApiKeyGate gate = new ApiKeyGate(new FakeRepository(List.of(enabled, disabled)), true);
        gate.refresh();

        assertTrue(gate.enabled());
        assertTrue(gate.allows(id));
        assertFalse(gate.allows(ApiKeyIdentity.of("sk-disabled-1")), "a disabled key must not authenticate");
        assertFalse(gate.allows(ApiKeyIdentity.of("sk-unknown-1")));
        assertFalse(gate.allows(null), "no key at all is not an identity");
    }

    /**
     * Before the first refresh the gate has nothing to compare against. Failing closed is the only safe
     * default: a half-initialised allow-list must not turn into "allow everyone".
     */
    @Test
    void beforeAnyRefreshTheGateFailsClosed() {
        ApiKeyGate gate = new ApiKeyGate(new FakeRepository(List.of()), true);

        assertFalse(gate.allows(ApiKeyIdentity.of("sk-anything")));
    }

    @Test
    void withoutTheGateOnTheRepositoryIsNeverRead() {
        ApiKeyRepository throwing = new ApiKeyRepository(null) {
            @Override
            public List<ApiKeyRow> list() {
                throw new AssertionError("the repository must not be touched when the gate is off");
            }
        };
        ApiKeyGate gate = new ApiKeyGate(throwing, false);

        assertTrue(gate.allows(null));
    }
}

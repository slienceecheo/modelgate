package com.modelgate.access;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ApiKeyIdentityTest {

    @Test
    void nullAndBlankMapToNull() {
        assertNull(ApiKeyIdentity.of(null));
        assertNull(ApiKeyIdentity.of(""));
        assertNull(ApiKeyIdentity.of("   "));
    }

    @Test
    void theSameKeyAlwaysHashesTheSameWay() {
        assertEquals(ApiKeyIdentity.of("sk-abc"), ApiKeyIdentity.of("sk-abc"));
    }

    @Test
    void differentKeysProduceDifferentIdentities() {
        assertNotEquals(ApiKeyIdentity.of("sk-abc"), ApiKeyIdentity.of("sk-abd"));
    }

    @Test
    void theIdentityIsSixteenHexCharactersAndNotTheSecret() {
        String id = ApiKeyIdentity.of("sk-secret-value");

        assertNotNull(id);
        assertEquals(16, id.length());
        assertTrue(id.matches("[0-9a-f]{16}"));
        assertFalse(id.contains("secret"));
    }
}

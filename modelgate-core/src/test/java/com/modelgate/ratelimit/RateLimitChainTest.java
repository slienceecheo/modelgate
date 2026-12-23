package com.modelgate.ratelimit;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RateLimitChainTest {

    private static RateLimitChain chain() {
        return new RateLimitChain(new RateLimiterRegistry(RateLimiterFactory.forTest(null, false)));
    }

    private static RateLimitRule apiKeyRule(long limit) {
        return new RateLimitRule("api_key", "*", "sliding-window", limit, 60_000, 0);
    }

    private static RateLimitRule instanceRule(String target, long limit) {
        return new RateLimitRule("instance", target, "sliding-window", limit, 1_000, 0);
    }

    @Test
    void noRulesMeansAllowed() {
        assertTrue(chain().check(List.of(), "k", "a").block().allowed());
    }

    @Test
    void apiKeyRuleIsEvaluatedBeforeInstanceRules() {
        RateLimitChain chain = chain();
        List<RateLimitRule> rules = List.of(instanceRule("a", 1), apiKeyRule(100));

        assertTrue(chain.check(rules, "k", "a").block().allowed());
        RateLimitDecision second = chain.check(rules, "k", "a").block();
        assertFalse(second.allowed());
    }

    @Test
    void apiKeyCountIsNotRolledBackWhenInstanceRuleRejects() {
        RateLimitChain chain = chain();
        List<RateLimitRule> rules = List.of(apiKeyRule(2), instanceRule("a", 1));

        assertTrue(chain.check(rules, "k", "a").block().allowed());
        assertFalse(chain.check(rules, "k", "a").block().allowed());

        assertFalse(chain.check(List.of(apiKeyRule(2)), "k", "a").block().allowed());
    }

    @Test
    void remainingReportsTheTightestRule() {
        RateLimitChain chain = chain();
        RateLimitDecision decision = chain.check(
                List.of(apiKeyRule(100), instanceRule("a", 3)), "k", "a").block();

        assertTrue(decision.allowed());
        assertEquals(2, decision.remaining(), "the instance rule has 2 left, the api key 99");
    }

    @Test
    void otherInstancesAreUnaffected() {
        RateLimitChain chain = chain();
        List<RateLimitRule> rules = List.of(instanceRule("a", 1));

        assertTrue(chain.check(rules, "k", "a").block().allowed());
        assertFalse(chain.check(rules, "k", "a").block().allowed());
        assertTrue(chain.check(rules, "k", "b").block().allowed());
    }
}

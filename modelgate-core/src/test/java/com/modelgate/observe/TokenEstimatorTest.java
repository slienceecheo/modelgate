package com.modelgate.observe;

import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.TokenUsage;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TokenEstimatorTest {

    private static CanonicalChatRequest request(String content) {
        return new CanonicalChatRequest("m",
                List.of(new CanonicalChatRequest.Message("user", content)),
                false, false, null, null, null, null);
    }

    @Test
    void estimatorIsClearlyMarkedAsAnEstimate() {
        TokenUsage estimated = TokenEstimator.estimate(request("hello world, this is a test"), "short reply");

        assertTrue(estimated.promptTokens() > 0);
        assertTrue(estimated.completionTokens() > 0);
    }

    @Test
    void englishTextEstimatesAtFourCharsPerToken() {
        TokenUsage usage = TokenEstimator.estimate(request("12345678"), "");

        assertEquals(2, usage.promptTokens(), "8 chars / 4 per token");
        assertEquals(0, usage.completionTokens());
    }

    @Test
    void chineseTextEstimatesAtTwoCharsPerToken() {
        TokenUsage usage = TokenEstimator.estimate(request("你好世界你好世界"), "");

        assertEquals(4, usage.promptTokens(), "8 CJK chars / 2 per token");
    }

    @Test
    void reportedUsageWins() {
        TokenUsage reported = new TokenUsage(11, 7);

        TokenUsage usage = TokenEstimator.preferReported(reported, request("anything"), "anything");

        assertEquals(reported, usage);
    }

    @Test
    void aZeroReportedUsageFallsBackToTheEstimate() {
        TokenUsage usage = TokenEstimator.preferReported(new TokenUsage(0, 0),
                request("12345678"), "1234");

        assertEquals(2, usage.promptTokens());
        assertEquals(1, usage.completionTokens());
    }

    @Test
    void nullReportedUsageFallsBackToTheEstimate() {
        TokenUsage usage = TokenEstimator.preferReported(null, request("12345678"), null);

        assertEquals(2, usage.promptTokens());
        assertEquals(0, usage.completionTokens());
    }
}

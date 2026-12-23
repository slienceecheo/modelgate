package com.modelgate.observe;

import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.TokenUsage;

/**
 * Counts tokens when the upstream did not report them.
 *
 * <p>The method is named {@code estimate} on purpose. Counting real tokens needs the model's tokenizer, which
 * this gateway does not ship; what it can do is a character-count heuristic. A method called {@code count}
 * would invite a caller to bill from it, and billing from a heuristic is how bills become wrong.
 *
 * <p>The heuristic: English averages about four characters per token and CJK about two. One ratio is used for
 * the whole text, chosen by which kind of character it mostly contains.
 */
public final class TokenEstimator {

    private static final double ENGLISH_CHARS_PER_TOKEN = 4.0;
    private static final double CJK_CHARS_PER_TOKEN = 2.0;

    private TokenEstimator() {
    }

    /** An estimate for a request's prompt and a response's content. Never throws, never negative. */
    public static TokenUsage estimate(CanonicalChatRequest request, String responseContent) {
        int prompt = 0;
        if (request != null && request.messages() != null) {
            for (CanonicalChatRequest.Message message : request.messages()) {
                prompt += tokensOf(message.content());
            }
        }
        return new TokenUsage(prompt, tokensOf(responseContent));
    }

    /**
     * The upstream's numbers when it gave any, the estimate otherwise. A zero usage is treated as absent: some
     * upstreams send {@code usage} with all fields zero, which is not a real count.
     */
    public static TokenUsage preferReported(TokenUsage reported, CanonicalChatRequest request, String content) {
        if (reported != null && (reported.promptTokens() > 0 || reported.completionTokens() > 0)) {
            return reported;
        }
        return estimate(request, content);
    }

    private static int tokensOf(String text) {
        if (text == null || text.isBlank()) {
            return 0;
        }
        double ratio = isMostlyCjk(text) ? CJK_CHARS_PER_TOKEN : ENGLISH_CHARS_PER_TOKEN;
        return (int) Math.ceil(text.length() / ratio);
    }

    private static boolean isMostlyCjk(String text) {
        int cjk = 0;
        int total = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (Character.isWhitespace(c)) {
                continue;
            }
            total++;
            if (Character.UnicodeScript.of(c) == Character.UnicodeScript.HAN
                    || (c >= '\u3040' && c <= '\u30FF')
                    || (c >= '\uAC00' && c <= '\uD7AF')) {
                cjk++;
            }
        }
        return total > 0 && cjk * 2 >= total;
    }
}

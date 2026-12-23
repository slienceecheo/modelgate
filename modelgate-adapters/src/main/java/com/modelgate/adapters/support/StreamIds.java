package com.modelgate.adapters.support;

import java.util.UUID;

/**
 * Synthesises completion ids for protocols that do not have one.
 *
 * <p>Anthropic sends an id, OpenAI sends an id; Gemini and Ollama do not. An OpenAI SDK expects a non-empty
 * {@code id} on every completion, so adapters that lack one generate it once per stream and reuse it for every
 * chunk — a fresh id per chunk would make one response look like several.
 */
public final class StreamIds {

    private StreamIds() {
    }

    public static String next() {
        return "chatcmpl-" + UUID.randomUUID().toString().replace("-", "").substring(0, 24);
    }
}

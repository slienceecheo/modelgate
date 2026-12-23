package com.modelgate.pipeline;

import io.netty.channel.ChannelOption;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;

import java.time.Duration;

/**
 * The shared upstream HTTP client. Connection and response timeouts are set here because a hung upstream
 * otherwise holds a request and its connection open forever.
 *
 * <p>The per-request budgets in {@code Tunables} — {@code firstTokenTimeoutMs}, {@code idleTimeoutMs} — are
 * <em>not</em> applied here or anywhere yet: only the client-wide connect and whole-response timeouts below are
 * enforced, and they cover the non-streaming path. A streaming request whose upstream stops sending frames is
 * cut off by the response timeout only if it never sent a first byte; once the stream is open there is no idle
 * budget. That gap is listed in {@code docs/next-steps.md}.
 */
@Configuration
public class HttpClientConfiguration {

    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration RESPONSE_TIMEOUT = Duration.ofSeconds(30);

    @Bean
    public WebClient webClient(WebClient.Builder builder) {
        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) CONNECT_TIMEOUT.toMillis())
                .responseTimeout(RESPONSE_TIMEOUT);

        return builder
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .build();
    }
}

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
 * <p>The response timeout covers the non-streaming path and the wait before a stream starts. Once a stream is
 * open, the per-request budgets in {@code Tunables} take over: {@code firstTokenTimeoutMs} for the first
 * chunk and {@code idleTimeoutMs} for the gaps between chunks (see {@code ChatPipeline.streamChunks}). What is
 * still missing is a retry budget — {@code retryMaxAttempts} is schema-only.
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

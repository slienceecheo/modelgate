package com.modelgate.pipeline;

import com.modelgate.spi.UpstreamRequest;
import com.modelgate.spi.UpstreamResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Talks to upstreams. Nothing here interprets a protocol — the adapter supplies the wire request and decodes
 * the answer. This class owns only what every protocol shares: the status check and the body as text.
 */
@Component
public class UpstreamClient {

    private final WebClient webClient;

    public UpstreamClient(WebClient webClient) {
        this.webClient = webClient;
    }

    public Mono<UpstreamResponse> post(UpstreamRequest request) {
        return webClient.post()
                .uri(request.url())
                .headers(headers -> headers.setAll(request.headers()))
                .bodyValue(request.jsonBody())
                .exchangeToMono(response -> response.bodyToMono(String.class)
                        .defaultIfEmpty("")
                        .map(body -> new UpstreamResponse(response.statusCode().value(), body)));
    }

    public Flux<String> postStream(UpstreamRequest request) {
        return webClient.post()
                .uri(request.url())
                .headers(headers -> headers.setAll(request.headers()))
                .bodyValue(request.jsonBody())
                .exchangeToFlux(response -> {
                    if (response.statusCode().is2xxSuccessful()) {
                        return response.bodyToFlux(String.class);
                    }
                    return response.bodyToMono(String.class).defaultIfEmpty("")
                            .flatMapMany(text -> Flux.error(
                                    new UpstreamException(response.statusCode().value(), text)));
                });
    }

    /**
     * A failure to exchange any HTTP at all: connection refused, DNS, TLS, timeout. Distinct from
     * {@link UpstreamException}, which means the upstream answered.
     */
    public static boolean isTransportFailure(Throwable throwable) {
        return throwable instanceof WebClientRequestException;
    }
}

package com.modelgate.access;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.route.RouteResolver;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
public class OpenAiModelController {

    private final ObjectMapper mapper;
    private final RouteResolver resolver;
    private final ResponseWriter writer;

    public OpenAiModelController(ObjectMapper mapper, RouteResolver resolver, ResponseWriter writer) {
        this.mapper = mapper;
        this.resolver = resolver;
        this.writer = writer;
    }

    @GetMapping("/v1/models")
    public Mono<Void> models(ServerHttpResponse response) {
        ObjectNode root = mapper.createObjectNode();
        root.put("object", "list");
        ArrayNode data = root.putArray("data");
        for (String alias : resolver.listedModels()) {
            ObjectNode model = data.addObject();
            model.put("id", alias);
            model.put("object", "model");
            model.put("owned_by", "modelgate");
        }
        return writer.json(response, 200, root);
    }
}

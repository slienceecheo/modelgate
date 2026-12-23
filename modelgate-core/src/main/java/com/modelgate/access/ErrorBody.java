package com.modelgate.access;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** The one error shape every failure uses, matching the OpenAI error envelope. */
final class ErrorBody {

    private ErrorBody() {
    }

    static ObjectNode of(ObjectMapper mapper, String type, String code, String message) {
        ObjectNode root = mapper.createObjectNode();
        ObjectNode error = root.putObject("error");
        error.put("message", message == null ? "" : message);
        error.put("type", type);
        error.put("code", code);
        return root;
    }
}

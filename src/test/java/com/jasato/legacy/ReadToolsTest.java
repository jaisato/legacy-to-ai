package com.jasato.legacy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;

import java.util.*;
import org.junit.jupiter.api.Test;

class ReadToolsTest extends CommerceTestSupport {
  Object request(String method, Object params) {
    return Map.of("jsonrpc", "2.0", "id", 1, "method", method, "params", params);
  }

  org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder endpoint() {
    return post("/api/v1/mcp")
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2025-06-18");
  }

  com.fasterxml.jackson.databind.JsonNode tool(String token, String name, Object arguments)
      throws Exception {
    return call(
        endpoint(),
        token,
        request("tools/call", Map.of("name", name, "arguments", arguments)),
        null,
        200);
  }

  @Test
  void toolsEnforceOwnershipAndReadCurrentSource() throws Exception {
    var product = product(5);
    var order =
        call(
            post("/api/v1/orders"),
            owner,
            orderBody(customer, product.path("id").asText(), 1),
            "new",
            200);
    assertThat(
            tool(owner, "get_product", Map.of("id", product.path("id").asText()))
                .path("result")
                .path("isError")
                .asBoolean())
        .isFalse();
    assertThat(
            tool(owner, "get_order", Map.of("id", order.path("id").asText()))
                .path("result")
                .path("content")
                .get(0)
                .path("text")
                .asText())
        .contains("CREATED", "version");
    for (String token : List.of(stranger, otherTenant))
      assertThat(
              tool(token, "get_order", Map.of("id", order.path("id").asText()))
                  .path("result")
                  .path("isError")
                  .asBoolean())
          .isTrue();
    assertThat(
            tool(otherTenant, "get_product", Map.of("id", product.path("id").asText()))
                .path("result")
                .path("isError")
                .asBoolean())
        .isTrue();
    assertThat(
            tool(owner, "list_my_orders", Map.of())
                .path("result")
                .path("content")
                .get(0)
                .path("text")
                .asText())
        .contains(order.path("id").asText());
    assertThat(tool(admin, "list_my_orders", Map.of()).path("result").path("isError").asBoolean())
        .isTrue();
    int before = eventCount();
    for (var entry :
        Map.of(
                "delete_product",
                Map.of("id", "x"),
                "get_order",
                Map.of("id", "bad"),
                "get_product",
                Map.of("id", "x", "tenant", "x"),
                "search_products",
                Map.of("query", ""))
            .entrySet())
      assertThat(tool(owner, entry.getKey(), entry.getValue()).path("error").path("code").asInt())
          .isEqualTo(-32602);
    assertThat(tool(owner, "get_product", List.of()).path("error").path("code").asInt())
        .isEqualTo(-32602);
    assertThat(tool(owner, "get_product", Map.of("id", 1)).path("error").path("code").asInt())
        .isEqualTo(-32602);
    assertThat(
            tool(owner, "get_product", Map.of("id", "x".repeat(201)))
                .path("error")
                .path("code")
                .asInt())
        .isEqualTo(-32602);
    assertThat(eventCount()).isEqualTo(before);
  }

  @Test
  void boundedAndMalformedMessages() throws Exception {
    call(
        post("/api/v1/mcp").header("Accept", "application/json,text/event-stream"),
        owner,
        request("ping", Map.of()),
        null,
        400);
    call(endpoint(), owner, Map.of("padding", "x".repeat(16384)), null, 413);
    for (String body : List.of("{", "", "{} {}")) {
      var response =
          mvc.perform(
                  endpoint()
                      .header("Authorization", "Bearer " + owner)
                      .contentType("application/json")
                      .content(body))
              .andReturn()
              .getResponse();
      assertThat(response.getStatus()).isEqualTo(200);
      assertThat(mapper.readTree(response.getContentAsString()).has("error")).isTrue();
    }
    call(
        post("/api/v1/mcp").header("Accept", "application/json,text/event-stream"),
        owner,
        Map.of("jsonrpc", "2.0", "id", "test", "method", "initialize"),
        null,
        200);
  }

  @Test
  void transportContractAndAuthentication() throws Exception {
    call(endpoint(), null, request("ping", Map.of()), null, 401);
    call(
        endpoint().header("Origin", "https://evil.example"),
        owner,
        request("ping", Map.of()),
        null,
        403);
    call(post("/api/v1/mcp"), owner, request("ping", Map.of()), null, 406);
    call(
        post("/api/v1/mcp").header("Accept", "application/json"),
        owner,
        request("ping", Map.of()),
        null,
        406);
    call(
        post("/api/v1/mcp")
            .header("Accept", "application/json,text/event-stream")
            .header("MCP-Protocol-Version", "bad"),
        owner,
        request("ping", Map.of()),
        null,
        400);
    assertThat(
            call(
                    endpoint(),
                    owner,
                    request(
                        "initialize",
                        Map.of(
                            "protocolVersion",
                            "2025-06-18",
                            "capabilities",
                            Map.of(),
                            "clientInfo",
                            Map.of("name", "test", "version", "1"))),
                    null,
                    200)
                .path("result")
                .path("protocolVersion")
                .asText())
        .isEqualTo("2025-06-18");
    assertThat(
            call(endpoint(), owner, request("tools/list", Map.of()), null, 200)
                .path("result")
                .path("tools")
                .size())
        .isEqualTo(4);
    call(endpoint(), owner, request("ping", Map.of()), null, 200);
    assertThat(
            call(endpoint(), owner, request("write", Map.of()), null, 200)
                .path("error")
                .path("code")
                .asInt())
        .isEqualTo(-32601);
    for (Object invalid :
        List.of(
            List.of(),
            Map.of("jsonrpc", "1.0", "method", "ping"),
            Map.of("jsonrpc", "2.0", "method", 3),
            Map.of("jsonrpc", "2.0", "method", "ping", "id", true)))
      assertThat(call(endpoint(), owner, invalid, null, 200).has("error")).isTrue();
    for (String method : List.of("notifications/initialized", "notifications/cancelled"))
      call(endpoint(), owner, Map.of("jsonrpc", "2.0", "method", method), null, 202);
    call(endpoint(), owner, Map.of("jsonrpc", "2.0", "method", "tools/call"), null, 400);
    for (var req : List.of(get("/api/v1/mcp"), delete("/api/v1/mcp")))
      call(req, owner, null, null, 405);
    call(get("/api/v1/mcp").header("Origin", "null"), owner, null, null, 403);
  }
}

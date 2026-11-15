package com.jasato.legacy.assistant;

import com.fasterxml.jackson.databind.*;
import com.jasato.legacy.domain.DomainException;
import com.jasato.legacy.security.Actor;
import java.util.*;
import org.springframework.http.*;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

/** Stateless Streamable HTTP, JSON responses, pinned MCP 2025-06-18. */
@RestController
@RequestMapping("/api/v1/mcp")
public class McpController {
  private final ReadTools tools;
  private final ObjectMapper mapper;

  public McpController(ReadTools tools, ObjectMapper mapper) {
    this.tools = tools;
    this.mapper = mapper;
  }

  @RequestMapping(method = {RequestMethod.GET, RequestMethod.DELETE})
  public ResponseEntity<Void> unsupported(
      @RequestHeader(value = "Origin", required = false) String origin) {
    return ResponseEntity.status(origin == null ? 405 : 403).build();
  }

  @PostMapping(consumes = "application/json", produces = "application/json")
  public ResponseEntity<?> post(
      @AuthenticationPrincipal Actor actor,
      jakarta.servlet.http.HttpServletRequest request,
      @RequestHeader(value = "Origin", required = false) String origin,
      @RequestHeader(value = "MCP-Protocol-Version", required = false) String version,
      @RequestHeader(value = "Accept", defaultValue = "") String accept)
      throws Exception {
    if (origin != null) return ResponseEntity.status(403).build();
    if (!accept.contains("application/json") || !accept.contains("text/event-stream"))
      return ResponseEntity.status(406).build();
    if (version != null && !version.equals("2025-06-18"))
      return ResponseEntity.badRequest().build();
    byte[] bytes = request.getInputStream().readNBytes(16385);
    if (bytes.length > 16384) return ResponseEntity.status(413).build();
    JsonNode body;
    try {
      body = mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(bytes);
    } catch (com.fasterxml.jackson.core.JsonProcessingException invalid) {
      return rpc(null, "error", Map.of("code", -32700, "message", "Parse error"));
    }
    if (body == null)
      return rpc(null, "error", Map.of("code", -32600, "message", "Invalid request"));
    JsonNode id = body.path("id");
    if (!body.isObject()
        || !body.path("jsonrpc").asText().equals("2.0")
        || !body.path("method").isTextual())
      return rpc(null, "error", Map.of("code", -32600, "message", "Invalid request"));
    String method = body.path("method").asText();
    if (version == null && !method.equals("initialize")) return ResponseEntity.badRequest().build();
    if (id.isMissingNode()) {
      if (method.equals("notifications/initialized") || method.equals("notifications/cancelled"))
        return ResponseEntity.accepted().build();
      return ResponseEntity.badRequest().build();
    }
    if (!id.isTextual() && !id.isIntegralNumber())
      return rpc(null, "error", Map.of("code", -32600, "message", "Invalid request id"));
    Object result;
    switch (method) {
      case "initialize" ->
          result =
              Map.of(
                  "protocolVersion",
                  "2025-06-18",
                  "capabilities",
                  Map.of("tools", Map.of("listChanged", false)),
                  "serverInfo",
                  Map.of("name", "legacy-to-ai", "version", "1.0"));
      case "ping" -> result = Map.of();
      case "tools/list" -> result = Map.of("tools", tools.definitions());
      case "tools/call" -> {
        try {
          Object data =
              tools.call(
                  actor,
                  body.path("params").path("name").asText(),
                  body.path("params").path("arguments"));
          result =
              Map.of(
                  "content",
                  List.of(Map.of("type", "text", "text", mapper.writeValueAsString(data))),
                  "isError",
                  false);
        } catch (IllegalArgumentException error) {
          return rpc(id, "error", Map.of("code", -32602, "message", "Invalid tool or arguments"));
        } catch (DomainException error) {
          result =
              Map.of(
                  "content",
                  List.of(Map.of("type", "text", "text", "Evidence unavailable or access denied")),
                  "isError",
                  true);
        }
      }
      default -> {
        return rpc(id, "error", Map.of("code", -32601, "message", "Method not found"));
      }
    }
    return rpc(id, "result", result);
  }

  private ResponseEntity<?> rpc(JsonNode id, String kind, Object value) {
    var envelope = new LinkedHashMap<String, Object>();
    envelope.put("jsonrpc", "2.0");
    envelope.put("id", id);
    envelope.put(kind, value);
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(envelope);
  }
}

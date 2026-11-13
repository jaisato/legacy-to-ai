package com.jasato.legacy.domain;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jasato.legacy.security.Actor;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.function.Supplier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class Idempotency {
  private final JdbcTemplate jdbc;
  private final ObjectMapper json;

  public Idempotency(JdbcTemplate jdbc, ObjectMapper json) {
    this.jdbc = jdbc;
    this.json = json;
  }

  // Called inside the business transaction. PostgreSQL serializes contenders on this unique key.
  public Map<String, Object> execute(
      Actor actor,
      String route,
      String key,
      Object request,
      Supplier<Map<String, Object>> operation) {
    if (key == null || !key.matches("[A-Za-z0-9._:-]{1,128}"))
      throw new DomainException(400, "A valid Idempotency-Key is required");
    try {
      String hash =
          HexFormat.of()
              .formatHex(
                  MessageDigest.getInstance("SHA-256").digest(json.writeValueAsBytes(request)));
      jdbc.update(
          "INSERT INTO commerce.idempotency(tenant_id,user_id,route,key,request_hash) VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING",
          actor.tenantId(),
          actor.id(),
          route,
          key,
          hash);
      var row =
          jdbc.queryForMap(
              "SELECT request_hash,response::text FROM commerce.idempotency WHERE tenant_id=? AND user_id=? AND route=? AND key=? FOR UPDATE",
              actor.tenantId(),
              actor.id(),
              route,
              key);
      if (!hash.equals(row.get("request_hash")))
        throw new DomainException(409, "Idempotency key already used for another request");
      if (row.get("response") != null)
        return json.readValue(
            (String) row.get("response"), new TypeReference<Map<String, Object>>() {});
      var result = operation.get();
      jdbc.update(
          "UPDATE commerce.idempotency SET response=?::jsonb WHERE tenant_id=? AND user_id=? AND route=? AND key=?",
          json.writeValueAsString(result),
          actor.tenantId(),
          actor.id(),
          route,
          key);
      return result;
    } catch (JsonProcessingException | NoSuchAlgorithmException e) {
      throw new IllegalStateException("Cannot process idempotency record", e);
    }
  }
}

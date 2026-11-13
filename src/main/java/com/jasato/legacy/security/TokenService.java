package com.jasato.legacy.security;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class TokenService {
  private final JdbcTemplate jdbc;
  private final SecureRandom random = new SecureRandom();

  public TokenService(JdbcTemplate jdbc) {
    this.jdbc = jdbc;
  }

  @Transactional
  public String issue(UUID userId, Duration ttl) {
    if (ttl.isNegative() || ttl.isZero() || ttl.compareTo(Duration.ofHours(24)) > 0) {
      throw new IllegalArgumentException("Token lifetime must be positive and at most 24 hours");
    }
    byte[] bytes = new byte[32];
    random.nextBytes(bytes);
    String token = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    int count =
        jdbc.update(
            "INSERT INTO commerce.api_tokens(token_hash,user_id,expires_at) SELECT ?,id,? FROM commerce.users WHERE id=? AND is_active",
            digest(token),
            Timestamp.from(Instant.now().plus(ttl)),
            userId);
    if (count != 1) throw new IllegalArgumentException("Active user required");
    return token;
  }

  public Optional<Actor> authenticate(String token) {
    if (token == null || !token.matches("[A-Za-z0-9_-]{43}")) return Optional.empty();
    return jdbc
        .query(
            "SELECT u.* FROM commerce.users u JOIN commerce.api_tokens t ON t.user_id=u.id WHERE t.token_hash=? AND NOT t.revoked AND t.expires_at>current_timestamp AND u.is_active",
            IdentityService::actor,
            digest(token))
        .stream()
        .findFirst();
  }

  public static String digest(String token) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 is required by Java", impossible);
    }
  }
}

package com.jasato.legacy.security;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.core.userdetails.UsernameNotFoundException;
import org.springframework.stereotype.Service;

@Service
public class IdentityService implements UserDetailsService {
  private final JdbcTemplate jdbc;

  public IdentityService(JdbcTemplate jdbc) {
    this.jdbc = jdbc;
  }

  @Override
  public Actor loadUserByUsername(String username) {
    return jdbc
        .query(
            "SELECT * FROM commerce.users WHERE username=? AND is_active",
            IdentityService::actor,
            username)
        .stream()
        .findFirst()
        .orElseThrow(() -> new UsernameNotFoundException("Invalid credentials"));
  }

  public Optional<Actor> findActive(UUID id) {
    return jdbc
        .query("SELECT * FROM commerce.users WHERE id=? AND is_active", IdentityService::actor, id)
        .stream()
        .findFirst();
  }

  public static Actor actor(ResultSet row, int index) throws SQLException {
    return new Actor(
        row.getObject("id", UUID.class),
        row.getObject("tenant_id", UUID.class),
        row.getString("role"),
        row.getObject("customer_id", UUID.class),
        row.getString("username"),
        row.getString("password_hash"));
  }
}

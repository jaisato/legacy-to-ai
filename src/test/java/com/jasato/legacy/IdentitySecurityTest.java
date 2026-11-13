package com.jasato.legacy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jasato.legacy.security.Actor;
import com.jasato.legacy.security.IdentityService;
import com.jasato.legacy.security.TokenService;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.security.core.userdetails.UsernameNotFoundException;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest
@AutoConfigureMockMvc
class IdentitySecurityTest extends DatabaseTestSupport {
  @Autowired MockMvc mvc;
  @Autowired JdbcTemplate jdbc;
  @Autowired TokenService tokens;
  @Autowired IdentityService identities;
  @Autowired PasswordEncoder passwords;
  @Autowired ObjectMapper mapper;
  static String fixturePasswordHash;
  UUID userId;
  UUID tenant;
  String username;
  String token;

  @BeforeEach
  void fixture() {
    if (fixturePasswordHash == null)
      fixturePasswordHash = passwords.encode("Synthetic-password-12!");
    userId = UUID.randomUUID();
    tenant = UUID.randomUUID();
    username = userId.toString();
    jdbc.update("INSERT INTO commerce.tenants(id,name) VALUES (?,?)", tenant, "Security fixture");
    jdbc.update(
        "INSERT INTO commerce.users(id,tenant_id,username,password_hash,role) VALUES (?,?,?,?,?)",
        userId,
        tenant,
        username,
        fixturePasswordHash,
        "ADMIN");
    token = tokens.issue(userId, Duration.ofHours(1));
  }

  @Test
  void apiRequiresValidOpaqueBearerAndDoesNotAcceptBasic() throws Exception {
    mvc.perform(get("/api/identity-probe")).andExpect(status().isUnauthorized());
    mvc.perform(get("/api/identity-probe").header("Authorization", "Basic dGVzdDp0ZXN0"))
        .andExpect(status().isUnauthorized());
    mvc.perform(get("/api/identity-probe").header("Authorization", "Bearer short"))
        .andExpect(status().isUnauthorized());
    mvc.perform(get("/api/identity-probe").header("Authorization", "Bearer " + "x".repeat(43)))
        .andExpect(status().isUnauthorized());
    mvc.perform(get("/api/identity-probe").header("Authorization", "Bearer " + token))
        .andExpect(status().isNotFound());
    assertThat(tokens.authenticate(null)).isEmpty();
  }

  @Test
  void tokensAreHashedUniqueBoundedAndRevocable() throws Exception {
    var second = tokens.issue(userId, Duration.ofHours(24));
    assertThat(second).hasSize(43).isNotEqualTo(token);
    assertThat(TokenService.digest(token)).hasSize(64);
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM commerce.api_tokens WHERE token_hash=?",
                Integer.class,
                token))
        .isZero();
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM commerce.api_tokens WHERE token_hash=?",
                Integer.class,
                TokenService.digest(token)))
        .isEqualTo(1);
    jdbc.update(
        "UPDATE commerce.api_tokens SET revoked=true WHERE token_hash=?",
        TokenService.digest(token));
    mvc.perform(get("/api/identity-probe").header("Authorization", "Bearer " + token))
        .andExpect(status().isUnauthorized());
    jdbc.update(
        "UPDATE commerce.api_tokens SET expires_at=current_timestamp-interval '1 second' WHERE token_hash=?",
        TokenService.digest(second));
    assertThat(tokens.authenticate(second)).isEmpty();
    for (Duration ttl :
        new Duration[] {Duration.ZERO, Duration.ofSeconds(-1), Duration.ofHours(25)}) {
      assertThatThrownBy(() -> tokens.issue(userId, ttl))
          .isInstanceOf(IllegalArgumentException.class);
    }
    assertThatThrownBy(() -> tokens.issue(UUID.randomUUID(), Duration.ofHours(1)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void disablingUserImmediatelyRevokesAllTokens() throws Exception {
    jdbc.update("UPDATE commerce.users SET is_active=false WHERE id=?", userId);
    mvc.perform(get("/api/identity-probe").header("Authorization", "Bearer " + token))
        .andExpect(status().isUnauthorized());
    assertThatThrownBy(() -> identities.loadUserByUsername(username))
        .isInstanceOf(UsernameNotFoundException.class);
    assertThat(identities.findActive(userId)).isEmpty();
    assertThatThrownBy(() -> tokens.issue(userId, Duration.ofHours(1)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> identities.loadUserByUsername("missing-identity"))
        .isInstanceOf(UsernameNotFoundException.class);
  }

  @Test
  void passwordsAndActorRepresentationsDoNotExposeHashes() throws Exception {
    var actor = identities.loadUserByUsername(username);
    assertThat(passwords.matches("Synthetic-password-12!", actor.getPassword())).isTrue();
    assertThat(passwords.matches("wrong", actor.getPassword())).isFalse();
    assertThat(actor.password()).startsWith("$2a$12$");
    assertThat(actor.toString()).doesNotContain(fixturePasswordHash, "Synthetic-password");
    assertThat(mapper.writeValueAsString(actor)).doesNotContain(fixturePasswordHash, "password");
    assertThat(actor.getAuthorities()).extracting(Object::toString).containsExactly("ROLE_ADMIN");
  }

  @Test
  void browserLoginRequiresCsrfAndSessionsCannotAuthenticateApi() throws Exception {
    mvc.perform(get("/login")).andExpect(status().isOk());
    mvc.perform(
            post("/login").param("username", username).param("password", "Synthetic-password-12!"))
        .andExpect(status().isForbidden());
    mvc.perform(post("/login").with(csrf()).param("username", username).param("password", "wrong"))
        .andExpect(status().is3xxRedirection());
    var login =
        mvc.perform(
                post("/login")
                    .with(csrf())
                    .param("username", username)
                    .param("password", "Synthetic-password-12!"))
            .andExpect(status().is3xxRedirection())
            .andReturn();
    var session = (MockHttpSession) login.getRequest().getSession(false);
    assertThat(session).isNotNull();
    mvc.perform(get("/protected-identity-probe").session(session)).andExpect(status().isNotFound());
    mvc.perform(get("/api/identity-probe").session(session)).andExpect(status().isUnauthorized());
    mvc.perform(post("/logout").session(session)).andExpect(status().isForbidden());
    mvc.perform(post("/logout").session(session).with(csrf()))
        .andExpect(status().is3xxRedirection());
    assertThat(session.isInvalid()).isTrue();
  }

  @Test
  void browserSessionCannotRetainAccessAfterUserDeactivation() throws Exception {
    var login =
        mvc.perform(
                post("/login")
                    .with(csrf())
                    .param("username", username)
                    .param("password", "Synthetic-password-12!"))
            .andReturn();
    var session = (MockHttpSession) login.getRequest().getSession(false);
    jdbc.update("UPDATE commerce.users SET is_active=false WHERE id=?", userId);
    mvc.perform(get("/protected-identity-probe").session(session))
        .andExpect(status().is3xxRedirection());
    assertThat(session.isInvalid()).isTrue();
  }

  @Test
  void tokenAuthenticationReflectsRoleChanges() {
    jdbc.update("UPDATE commerce.users SET role='CUSTOMER' WHERE id=?", userId);
    Actor changed = tokens.authenticate(token).orElseThrow();
    assertThat(changed.role()).isEqualTo("CUSTOMER");
    assertThat(changed.getAuthorities())
        .extracting(Object::toString)
        .containsExactly("ROLE_CUSTOMER");
  }
}

package com.jasato.legacy;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jasato.legacy.assistant.*;
import com.jasato.legacy.security.Actor;
import java.util.UUID;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;

class AssistantAdmissionTest {
  @Test
  void modelConcurrencyIsBoundedAndReleased() throws Exception {
    var entered = new CountDownLatch(2);
    var release = new CountDownLatch(1);
    IntentModel model =
        question -> {
          entered.countDown();
          try {
            release.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return "{\"tool\":\"abstain\",\"arguments\":{}}";
        };
    var service = new AssistantService(model, mock(ReadTools.class), new ObjectMapper());
    var actor =
        new Actor(
            UUID.randomUUID(), UUID.randomUUID(), "CUSTOMER", UUID.randomUUID(), "name", "hash");
    try (var executor = Executors.newFixedThreadPool(2)) {
      var one = executor.submit(() -> service.answer(actor, "one"));
      var two = executor.submit(() -> service.answer(actor, "two"));
      try {
        assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(service.answer(actor, "three").status()).isEqualTo("unavailable");
      } finally {
        release.countDown();
      }
      assertThat(one.get().status()).isEqualTo("abstained");
      assertThat(two.get().status()).isEqualTo("abstained");
      assertThat(service.answer(actor, "four").status()).isEqualTo("abstained");
    }
    for (String invalid : new String[] {null, "", "x".repeat(1001)})
      assertThatThrownBy(() -> service.answer(actor, invalid))
          .isInstanceOf(com.jasato.legacy.domain.DomainException.class);
  }
}

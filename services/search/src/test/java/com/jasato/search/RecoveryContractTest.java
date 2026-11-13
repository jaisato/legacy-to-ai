package com.jasato.search;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class RecoveryContractTest {
  @Test
  void adminAuthAndRequestValidation() throws Exception {
    var jobs = mock(RecoveryJobs.class);
    UUID id = UUID.randomUUID();
    String token = UUID.randomUUID().toString();
    var mvc = MockMvcBuilders.standaloneSetup(new RecoveryController(jobs, token)).build();
    String path = "/internal/v1/admin/recovery/" + id;
    mvc.perform(
            put(path).contentType(MediaType.APPLICATION_JSON).content("{\"kind\":\"backfill\"}"))
        .andExpect(status().isUnauthorized());
    mvc.perform(get(path).header("Authorization", "Bearer wrong"))
        .andExpect(status().isUnauthorized());
    verifyNoInteractions(jobs);
    when(jobs.status(id)).thenReturn(Map.of("status", "pending"));
    when(jobs.submit(eq(id), any())).thenReturn(Map.of("status", "pending"));
    mvc.perform(get(path).header("Authorization", "Bearer " + token)).andExpect(status().isOk());
    mvc.perform(
            put(path)
                .header("Authorization", "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"kind\":\"backfill\"}"))
        .andExpect(status().isOk());
    MockMvcBuilders.standaloneSetup(new RecoveryController(jobs, ""))
        .build()
        .perform(get(path))
        .andExpect(status().isUnauthorized());
    var real = new RecoveryJobs(null, null, null, null, null, false);
    var invalid = new ArrayList<RecoveryJobs.Request>();
    invalid.add(null);
    invalid.add(new RecoveryJobs.Request("other", null, null, null, null));
    invalid.add(new RecoveryJobs.Request("projection", null, "product", id, null));
    invalid.add(new RecoveryJobs.Request("projection", id, "product", null, null));
    invalid.add(new RecoveryJobs.Request("projection", id, "unknown", id, null));
    invalid.add(new RecoveryJobs.Request("projection", id, "product", id, id));
    invalid.add(new RecoveryJobs.Request("backfill", id, null, null, null));
    invalid.add(new RecoveryJobs.Request("backfill", null, null, id, null));
    invalid.add(new RecoveryJobs.Request("backfill", null, "product", null, null));
    invalid.add(new RecoveryJobs.Request("backfill", null, null, null, id));
    invalid.add(new RecoveryJobs.Request("notification", null, null, null, null));
    for (var request : invalid)
      assertThatThrownBy(() -> real.submit(id, request))
          .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
  }

  @Test
  void missingLastOffsetAndRangeRacesAreTyped() {
    var tp = new TopicPartition("legacy.events.product", 0);
    Consumer<String, String> consumer = mock(Consumer.class);
    when(consumer.beginningOffsets(anyCollection(), any(Duration.class)))
        .thenReturn(Map.of(tp, 0L));
    when(consumer.endOffsets(anyCollection(), any(Duration.class))).thenReturn(Map.of(tp, 10L));
    when(consumer.poll(any(Duration.class))).thenReturn(ConsumerRecords.empty());
    when(consumer.position(eq(tp), any(Duration.class))).thenReturn(10L);
    assertThat(new RetainedNotification(() -> consumer).read(tp.topic(), 0, 9).outcome())
        .isEqualTo("offset_unavailable");
    verify(consumer).close(Duration.ofSeconds(2));
    verify(consumer, never()).commitSync();
    when(consumer.poll(any(Duration.class)))
        .thenThrow(new OffsetOutOfRangeException(Map.of(tp, 9L)));
    when(consumer.beginningOffsets(anyCollection(), any(Duration.class)))
        .thenReturn(Map.of(tp, 0L), Map.of(tp, 10L));
    assertThat(new RetainedNotification(() -> consumer).read(tp.topic(), 0, 9).outcome())
        .isEqualTo("expired");
    when(consumer.beginningOffsets(anyCollection(), any(Duration.class)))
        .thenReturn(Map.of(tp, 0L));
    assertThat(new RetainedNotification(() -> consumer).read(tp.topic(), 0, 9).outcome())
        .isEqualTo("offset_unavailable");
  }

  @Test
  void boundedEmptyPollAndSkippedRecordRemainDistinct() throws Exception {
    var tp = new TopicPartition("legacy.events.product", 0);
    Consumer<String, String> consumer = mock(Consumer.class);
    when(consumer.beginningOffsets(anyCollection(), any(Duration.class)))
        .thenReturn(Map.of(tp, 0L));
    when(consumer.endOffsets(anyCollection(), any(Duration.class))).thenReturn(Map.of(tp, 10L));
    when(consumer.poll(any(Duration.class)))
        .thenReturn(
            new ConsumerRecords<>(
                Map.of(
                    tp,
                    List.of(
                        new ConsumerRecord<String, String>(tp.topic(), 0, 6, "key", "value")))));
    assertThat(new RetainedNotification(() -> consumer).read(tp.topic(), 0, 5).outcome())
        .isEqualTo("offset_unavailable");
    when(consumer.poll(any(Duration.class)))
        .thenAnswer(
            i -> {
              Thread.sleep(50);
              return ConsumerRecords.empty();
            });
    when(consumer.position(eq(tp), any(Duration.class))).thenReturn(5L);
    long started = System.nanoTime();
    assertThat(new RetainedNotification(() -> consumer).read(tp.topic(), 0, 5).outcome())
        .isEqualTo("dependency_retry");
    assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(5));
  }
}

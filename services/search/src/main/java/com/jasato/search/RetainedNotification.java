package com.jasato.search;

import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class RetainedNotification {
  private final String servers;
  private java.util.function.Supplier<Consumer<String, String>> factory;

  @org.springframework.beans.factory.annotation.Autowired
  public RetainedNotification(@Value("${index.kafka-servers}") String servers) {
    this.servers = servers;
  }

  RetainedNotification(java.util.function.Supplier<Consumer<String, String>> factory) {
    this.servers = "";
    this.factory = factory;
  }

  public record Result(String outcome, ConsumerRecord<String, String> record) {}

  public Result read(String topic, int partition, long offset) {
    if (!Set.of("legacy.events.product", "legacy.events.order", "legacy.events.customer")
            .contains(topic)
        || partition < 0
        || offset < 0) return new Result("invalid_location", null);
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, servers);
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    p.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 2000);
    p.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 2000);
    p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    // Kafka client 3.9: assign disables group coordination; no commits affect the live receiver.
    // https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html
    Consumer<String, String> consumer =
        factory == null ? new KafkaConsumer<String, String>(p) : factory.get();
    try {
      var tp = new TopicPartition(topic, partition);
      consumer.assign(List.of(tp));
      long begin = consumer.beginningOffsets(List.of(tp), Duration.ofSeconds(2)).get(tp);
      long end = consumer.endOffsets(List.of(tp), Duration.ofSeconds(2)).get(tp);
      if (offset < begin) return new Result("expired", null);
      if (offset >= end) return new Result("offset_unavailable", null);
      consumer.seek(tp, offset);
      long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
      while (System.nanoTime() < deadline) {
        for (var record : consumer.poll(Duration.ofMillis(250))) {
          if (record.offset() == offset) return new Result("retained", record);
          if (record.offset() > offset) return new Result("offset_unavailable", null);
        }
        if (consumer.position(tp, Duration.ofSeconds(1)) > offset)
          return new Result("offset_unavailable", null);
      }
      return new Result("dependency_retry", null);
    } catch (OffsetOutOfRangeException expiredDuringRead) {
      long currentBegin =
          consumer
              .beginningOffsets(
                  List.of(new TopicPartition(topic, partition)), Duration.ofSeconds(2))
              .get(new TopicPartition(topic, partition));
      return new Result(offset < currentBegin ? "expired" : "offset_unavailable", null);
    } finally {
      consumer.close(Duration.ofSeconds(2));
    }
  }
}

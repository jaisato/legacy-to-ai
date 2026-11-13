package com.jasato.search;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("!migrate")
@ConditionalOnProperty(name = "index.enabled", havingValue = "true", matchIfMissing = true)
public class KafkaReceiver implements SmartLifecycle {
  private final Inbox inbox;
  private final Properties config = new Properties();
  private volatile boolean running;
  private Thread thread;
  private volatile KafkaConsumer<String, String> consumer;
  private volatile boolean connected;

  public KafkaReceiver(Inbox inbox, @Value("${index.kafka-servers}") String servers) {
    this.inbox = inbox;
    config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, servers);
    config.put(ConsumerConfig.GROUP_ID_CONFIG, "legacy-vector-v1");
    config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 20);
    config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
  }

  public synchronized void start() {
    if (running) return;
    running = true;
    thread = new Thread(this::consume, "index-inbox");
    thread.start();
  }

  private void consume() {
    while (running) {
      try (var active = new KafkaConsumer<String, String>(config)) {
        consumer = active;
        active.subscribe(
            List.of("legacy.events.product", "legacy.events.order", "legacy.events.customer"));
        while (running) {
          for (var record : active.poll(Duration.ofMillis(500))) inbox.receive(record);
          active.commitSync(Duration.ofSeconds(5));
          connected = !active.assignment().isEmpty();
        }
      } catch (RuntimeException unavailable) {
        // Retain uncommitted offsets and reconnect after a bounded pause. No payload logging.
        connected = false;
        if (running) {
          try {
            Thread.sleep(1000);
          } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            break;
          }
        }
      } finally {
        consumer = null;
      }
    }
    connected = false;
  }

  public boolean isConnected() {
    return connected;
  }

  public synchronized void stop() {
    running = false;
    if (consumer != null) consumer.wakeup();
    if (thread != null)
      try {
        thread.join(10000);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
  }

  public boolean isRunning() {
    return running;
  }
}

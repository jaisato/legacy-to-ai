package com.jasato.search;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.*;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("!migrate")
public class IndexDependenciesHealthIndicator implements HealthIndicator {
  private final VectorIndex vectors;
  private final ObjectProvider<KafkaReceiver> receiver;

  public IndexDependenciesHealthIndicator(
      VectorIndex vectors, ObjectProvider<KafkaReceiver> receiver) {
    this.vectors = vectors;
    this.receiver = receiver;
  }

  public Health health() {
    try {
      vectors.probe();
      var consumer = receiver.getIfAvailable();
      if (consumer != null && !consumer.isConnected()) return Health.down().build();
      return Health.up().build();
    } catch (RuntimeException unavailable) {
      return Health.down().build();
    }
  }
}

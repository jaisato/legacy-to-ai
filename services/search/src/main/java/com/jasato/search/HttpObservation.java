package com.jasato.search;

import io.micrometer.common.KeyValues;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.server.observation.*;

@Configuration
class HttpObservation {
  @Bean
  ServerRequestObservationConvention routeOnlyObservations() {
    return new DefaultServerRequestObservationConvention() {
      @Override
      public KeyValues getHighCardinalityKeyValues(ServerRequestObservationContext context) {
        // Raw paths can contain identifiers; keep the framework's low-cardinality route template.
        return KeyValues.empty();
      }
    };
  }
}

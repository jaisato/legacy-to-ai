package com.jasato.legacy.bootstrap;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/** Flyway runs during context initialization; reaching this runner means migrations succeeded. */
@Component
@Profile("migrate")
public class MigrationApplicationRunner implements ApplicationRunner {
  private final ConfigurableApplicationContext context;

  public MigrationApplicationRunner(ConfigurableApplicationContext context) {
    this.context = context;
  }

  @Override
  public void run(ApplicationArguments args) {
    context.close();
  }
}

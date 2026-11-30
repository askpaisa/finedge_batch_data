package com.valuepicker.finedge.config;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/** Profile "migrate": Flyway has already run during startup; exit so the Kubernetes Job completes. */
@Component
@Profile("migrate")
public class MigrateOnlyRunner implements ApplicationRunner {
    private final ApplicationContext ctx;
    public MigrateOnlyRunner(ApplicationContext ctx) { this.ctx = ctx; }
    @Override public void run(ApplicationArguments args) { System.exit(SpringApplication.exit(ctx, () -> 0)); }
}

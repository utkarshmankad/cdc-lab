package com.cdclab.controlplane;

import com.cdclab.observability.ProcessMemoryMetrics;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class ControlPlaneApplication {
  public static void main(String[] args) {
    SpringApplication.run(ControlPlaneApplication.class, args);
  }

  @Bean
  ProcessMemoryMetrics processMemoryMetrics() {
    return new ProcessMemoryMetrics();
  }
}

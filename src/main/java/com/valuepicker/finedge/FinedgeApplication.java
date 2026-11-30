package com.valuepicker.finedge;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
public class FinedgeApplication {
    public static void main(String[] args) {
        SpringApplication.run(FinedgeApplication.class, args);
    }
}

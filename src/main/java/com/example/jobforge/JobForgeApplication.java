package com.example.jobforge;

import com.example.jobforge.common.JobForgeProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(JobForgeProperties.class)
public class JobForgeApplication {

    public static void main(String[] args) {
        SpringApplication.run(JobForgeApplication.class, args);
    }
}

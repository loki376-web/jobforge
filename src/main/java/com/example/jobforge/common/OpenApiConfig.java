package com.example.jobforge.common;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI jobForgeOpenApi() {
        return new OpenAPI()
                .info(new Info()
                        .title("JobForge API")
                        .version("1.0.0")
                        .description("Distributed Job Scheduler & Task Queue Engine"));
    }
}

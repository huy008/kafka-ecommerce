package com.ecommerce.gateway;

import com.ecommerce.gateway.security.RestTemplateSecurityInterceptor;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.web.client.RestTemplate;

@SpringBootApplication
public class ApiGatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(ApiGatewayApplication.class, args);
    }

    @Bean
    public RestTemplate restTemplate(RestTemplateBuilder builder, RestTemplateSecurityInterceptor securityInterceptor) {
        return builder
                .additionalInterceptors(securityInterceptor)
                .build();
    }
}


package com.user.postgre.config;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.TimeUnit;

@Configuration
public class cacheConfig {
    @Bean
    public Cache<String, Boolean> dedupeCache() {
        return Caffeine.newBuilder()
                .expireAfterWrite(1, TimeUnit.MINUTES) // 1분 지나면 삭제
                .maximumSize(100000) // 최대 10만 건 기억
                .build();
    }
}

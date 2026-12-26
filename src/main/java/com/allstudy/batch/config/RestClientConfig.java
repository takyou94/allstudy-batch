package com.allstudy.batch.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;

/**
 * [외부 무료 API 전용 RestClient 설정]
 * - Datamuse, Free Dictionary, Unsplash 각각 전용 Base URL·인증 헤더·타임아웃(연결 5초/응답 10초) 적용
 */
@Configuration
public class RestClientConfig {

    /** Datamuse API(주제별 단어 시드 조회) 전용 클라이언트 */
    @Bean("datamuseRestClient")
    public RestClient datamuseRestClient(
            RestClient.Builder builder,
            @Value("${app.external-api.datamuse-url}") String baseUrl) {
        return builder.baseUrl(baseUrl)
                .requestFactory(timeoutFactory())
                .build();
    }

    /** Free Dictionary API(뜻·발음·원어민 MP3·예문 조회) 전용 클라이언트 */
    @Bean("freeDictRestClient")
    public RestClient freeDictRestClient(
            RestClient.Builder builder,
            @Value("${app.external-api.free-dict-url}") String baseUrl) {
        return builder.baseUrl(baseUrl)
                .requestFactory(timeoutFactory())
                .build();
    }

    /** 외부 API 장애 시 배치가 무한 대기하지 않도록 연결·읽기 타임아웃 고정 */
    private SimpleClientHttpRequestFactory timeoutFactory() {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofSeconds(5));
        factory.setReadTimeout(Duration.ofSeconds(10));
        return factory;
    }
}
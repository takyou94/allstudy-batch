package com.allstudy.batch.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;

/**
 * [외부 API 전용 RestClient 설정]
 * - Datamuse, Free Dictionary(연결 5초/응답 10초) 및 Gemini(연결 5초/응답 30초·API Key 헤더) 전용 클라이언트 등록
 */
@Configuration
public class RestClientConfig {

    /** Datamuse API(주제별 단어 시드 조회) 전용 클라이언트 */
    @Bean("datamuseRestClient")
    public RestClient datamuseRestClient(
            RestClient.Builder builder,
            @Value("${app.external-api.datamuse-url}") String baseUrl) {
        return builder.baseUrl(baseUrl)
                .requestFactory(timeoutFactory(5, 10))
                .build();
    }

    /** Free Dictionary API(뜻·발음·원어민 MP3·예문 조회) 전용 클라이언트 */
    @Bean("freeDictRestClient")
    public RestClient freeDictRestClient(
            RestClient.Builder builder,
            @Value("${app.external-api.free-dict-url}") String baseUrl) {
        return builder.baseUrl(baseUrl)
                .requestFactory(timeoutFactory(5, 10))
                .build();
    }

    /** Gemini API(문맥 기반 단어·예문 번역) 전용 클라이언트 */
    @Bean("geminiRestClient")
    public RestClient geminiRestClient(
            RestClient.Builder builder,
            @Value("${app.external-api.gemini-url}") String baseUrl,
            @Value("${app.external-api.gemini-api-key:}") String apiKey) {
        RestClient.Builder configured = builder.baseUrl(baseUrl)
                .requestFactory(timeoutFactory(5, 30))
                .defaultHeader("Content-Type", MediaType.APPLICATION_JSON_VALUE);
        if (apiKey != null && !apiKey.isBlank()) {
            configured.defaultHeader("x-goog-api-key", apiKey.trim());
        }
        return configured.build();
    }

    /** 외부 API 장애 시 배치가 무한 대기하지 않도록 연결·읽기 타임아웃 고정 */
    private SimpleClientHttpRequestFactory timeoutFactory(int connectSec, int readSec) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofSeconds(connectSec));
        factory.setReadTimeout(Duration.ofSeconds(readSec));
        return factory;
    }
}
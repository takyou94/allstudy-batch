package com.allstudy.batch.client;

import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

/**
 * [Free Dictionary 외부 API 클라이언트]
 * - 무료 / API 키 불필요
 * - 영단어의 품사, 영영 뜻, IPA 발음기호, 원어민 MP3 오디오 URL, 영문 실사용 예문 JSON 원문을 조회
 */
@Slf4j
@Component
public class FreeDictionaryClient {

    private final RestClient restClient;

    public FreeDictionaryClient(@Qualifier("freeDictRestClient") RestClient restClient) {
        this.restClient = restClient;
    }

    /** 단어 사전 원본 JSON 문자열 반환 (사전에 없는 404 단어는 예외 대신 Optional.empty 반환) */
    public Optional<String> fetchRawEntry(String word) {
        try {
            String json = restClient.get()
                    .uri("/entries/en/{word}", word)
                    .retrieve()
                    .body(String.class);
            return Optional.ofNullable(json);
        } catch (HttpClientErrorException.NotFound e) {
            log.info("[FreeDict] 미등록 단어 건너뜀: {}", word);
            return Optional.empty();
        }
    }
}
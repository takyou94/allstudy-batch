package com.allstudy.batch.config;

import com.zaxxer.hikari.HikariDataSource;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
// Spring Boot 4 모듈화 패키지 (IDE 자동 임포트 경로가 다르면 해당 경로로 맞춰주세요)
import org.springframework.boot.batch.autoconfigure.BatchTransactionManager;
import org.springframework.boot.batch.jdbc.autoconfigure.BatchDataSource;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Batch DB (all_batch / schema: allbatch) 전용 설정
 * - Spring Batch 메타 테이블(BATCH_*) 및 원천 스테이징(raw_*) 관리
 */
@Configuration
public class BatchDataSourceConfig {

    @BatchDataSource
    @Bean("batchDataSource")
    public DataSource batchDataSource(
            @Value("${app.datasource.batch.url}") String url,
            @Value("${app.datasource.batch.username}") String username,
            @Value("${app.datasource.batch.password}") String password,
            @Value("${app.datasource.batch.driver-class-name}") String driverClassName) {
        HikariDataSource ds = DataSourceBuilder.create()
                .type(HikariDataSource.class)
                .url(url)
                .username(username)
                .password(password)
                .driverClassName(driverClassName)
                .build();
        ds.setPoolName("batch-hikari-pool");
        ds.setMaximumPoolSize(5);
        ds.setMinimumIdle(1);
        return ds;
    }

    @BatchTransactionManager
    @Bean("batchTransactionManager")
    public PlatformTransactionManager batchTransactionManager(
            @Qualifier("batchDataSource") DataSource batchDataSource) {
        return new DataSourceTransactionManager(batchDataSource);
    }

    @Bean("batchJdbcClient")
    public JdbcClient batchJdbcClient(
            @Qualifier("batchDataSource") DataSource batchDataSource) {
        return JdbcClient.create(batchDataSource);
    }
}
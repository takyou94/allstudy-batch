package com.allstudy.batch.config;

import com.zaxxer.hikari.HikariDataSource;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Service DB (all_study / schema: allstudy) 전용 설정
 * - 정제된 학습 데이터 적재(SELECT / INSERT / UPDATE) 전용
 */
@Configuration
public class StudyDataSourceConfig {

    @Primary
    @Bean("studyDataSource")
    public DataSource studyDataSource(
            @Value("${app.datasource.study.url}") String url,
            @Value("${app.datasource.study.username}") String username,
            @Value("${app.datasource.study.password}") String password,
            @Value("${app.datasource.study.driver-class-name}") String driverClassName) {
        HikariDataSource ds = DataSourceBuilder.create()
                .type(HikariDataSource.class)
                .url(url)
                .username(username)
                .password(password)
                .driverClassName(driverClassName)
                .build();
        ds.setPoolName("study-hikari-pool");
        ds.setMaximumPoolSize(5);
        ds.setMinimumIdle(1);
        return ds;
    }

    @Primary
    @Bean("studyTransactionManager")
    public PlatformTransactionManager studyTransactionManager(
            @Qualifier("studyDataSource") DataSource studyDataSource) {
        return new DataSourceTransactionManager(studyDataSource);
    }

    @Primary
    @Bean("studyJdbcClient")
    public JdbcClient studyJdbcClient(
            @Qualifier("studyDataSource") DataSource studyDataSource) {
        return JdbcClient.create(studyDataSource);
    }
}
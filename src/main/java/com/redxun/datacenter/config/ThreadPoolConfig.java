package com.redxun.datacenter.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 线程池配置类
 *
 * @author chenxin
 * @since 2023-06-16
 */
@Configuration
@EnableAsync
public class ThreadPoolConfig {


    @Bean(name = "dmpThreadPoolExecutor")
    public ThreadPoolExecutor threadPoolExecutor() {
        return new ThreadPoolExecutor(4, 8, 60L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(10000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "logThreadPoolExecutor")
    public ThreadPoolExecutor logThreadPoolExecutor() {
        return new ThreadPoolExecutor(10, 16, 300L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(10000), new ThreadPoolExecutor.CallerRunsPolicy());
    }

    @Bean(name = "pushDmpThreadPoolExecutor")
    public ThreadPoolExecutor pushDmpThreadPoolExecutor() {
        return new ThreadPoolExecutor(60, 120, 120L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(80000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


}
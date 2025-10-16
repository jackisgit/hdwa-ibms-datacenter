package com.redxun.datacenter.config;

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

    @Bean(name = "timeThreadPoolExecutor")
    public ThreadPoolExecutor timeThreadPoolExecutor() {
        return new ThreadPoolExecutor(2, 4, 10L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(100), new ThreadPoolExecutor.CallerRunsPolicy());
    }

    @Bean(name = "queryDataThreadPoolExecutor")
    public ThreadPoolExecutor queryDataThreadPoolExecutor() {
        return new ThreadPoolExecutor(10, 20, 10L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(80000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "dmpThreadPoolExecutor")
    public ThreadPoolExecutor threadPoolExecutor() {
        return new ThreadPoolExecutor(4, 8, 10L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(1000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "pushDmpThreadPoolExecutorKt")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorKt() {
        return new ThreadPoolExecutor(10, 20, 10L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(80000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "pushDmpThreadPoolExecutorLy")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorLy() {
        return new ThreadPoolExecutor(20, 40, 10L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(80000), new ThreadPoolExecutor.CallerRunsPolicy());
    }


    @Bean(name = "pushDmpThreadPoolExecutorZm")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorZm() {
        return new ThreadPoolExecutor(10, 20, 10L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(80000), new ThreadPoolExecutor.CallerRunsPolicy());
    }

    @Bean(name = "pushDmpThreadPoolExecutorOther")
    public ThreadPoolExecutor pushDmpThreadPoolExecutorOther() {
        return new ThreadPoolExecutor(10, 20, 10L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(80000), new ThreadPoolExecutor.CallerRunsPolicy());
    }

}
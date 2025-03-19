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

    @Value("${dmpThread.core}")
    private int dmpThreadCore;

    @Value("${dmpThread.max}")
    private int dmpThreadMax;

    @Value("${dmpThread.KeepAive}")
    private int dmpThreadKeepAive;

    @Value("${pushDmpThread.core}")
    private int pushDmpThreadCore;

    @Value("${pushDmpThread.max}")
    private int pushDmpThreadMax;

    @Value("${pushDmpThread.KeepAive}")
    private int pushDmpThreadKeepAive;

    @Bean(name = "dmpThreadPoolExecutor")
    public ThreadPoolExecutor threadPoolExecutor() {
        return new ThreadPoolExecutor(dmpThreadCore, dmpThreadMax, dmpThreadKeepAive,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(1000), new ThreadPoolExecutor.AbortPolicy());
    }


    @Bean(name = "logThreadPoolExecutor")
    public ThreadPoolExecutor logThreadPoolExecutor() {
        return new ThreadPoolExecutor(10, 16, 300L,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(1000), new ThreadPoolExecutor.AbortPolicy());
    }

    @Bean(name = "pushDmpThreadPoolExecutor")
    public ThreadPoolExecutor pushDmpThreadPoolExecutor() {
        return new ThreadPoolExecutor(pushDmpThreadCore, pushDmpThreadMax, pushDmpThreadKeepAive,
                TimeUnit.SECONDS, new ArrayBlockingQueue<>(20000), new ThreadPoolExecutor.AbortPolicy());
    }


}
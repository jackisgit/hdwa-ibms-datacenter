package com.redxun.datacenter.config;

import org.apache.iotdb.session.pool.SessionPool;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * @author Liurs
 * @title: IotdbConfig
 * @description: TODO
 * @date 2022/10/19 16:46
 */
@Configuration
@ConfigurationProperties(prefix = "iotdb")
public class IotdbConfig {

    @Value("${iotdb.userName}")
    private String username;

    @Value("${iotdb.password}")
    private String password;

    @Value("${iotdb.host}")
    private String ip;

    @Value("${iotdb.maxSize}")
    private int maxSize;

    private static SessionPool sessionPool;

    private static Map<String,String> Meter2property;


    @Bean
    public SessionPool getSessionPool() {
        if (sessionPool == null) {
            List<String> nodeUrls = Arrays.asList(ip.split(","));
            sessionPool = new SessionPool(nodeUrls, username, password, maxSize);
        }
        return sessionPool;
    }
}

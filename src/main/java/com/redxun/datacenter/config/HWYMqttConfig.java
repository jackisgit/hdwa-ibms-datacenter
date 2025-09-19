package com.redxun.datacenter.config;


import com.redxun.datacenter.service.emqx.HWYMqttAcceptClient;
import com.redxun.datacenter.service.emqx.HWYMqttSendClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * @auther liurs
 * @Description mqtt配置类-华为云
 * @Date 2022-05-20
 */
@Configuration
public class HWYMqttConfig {

    private static final Logger logger = LoggerFactory.getLogger(HWYMqttConfig.class);

    @Autowired
    private HWYMqttAcceptClient hwYmqttAcceptClient;

    @Autowired
    private HWYMqttSendClient hwymqttSendClient;

    /**
     * 订阅mqtt
     *
     * @return
     */
    @Bean
    public HWYMqttSendClient getHWYMqttSendClient() {
        hwymqttSendClient.connect();
        return hwymqttSendClient;
    }

    @Bean
    public HWYMqttAcceptClient getHWYMqttAcceptClient() {
        hwYmqttAcceptClient.connect();
        return hwYmqttAcceptClient;
    }
}

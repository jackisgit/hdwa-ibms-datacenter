package com.redxun.datacenter.service.sync;

import com.redxun.core.kafka.KafkaXinkeCloudProducer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * @author abao
 * @since 2025/1/8
 */
@RequestMapping("/datacenter/test")
@RestController
@Slf4j
public class IotDataPushCloud {

    @Value("${spring.kafka.xinke.cloud.producer.topics}")
    private String cloudTopics;

    @Autowired
    private KafkaXinkeCloudProducer kafkaXinkeCloudProducer;

    @RequestMapping("/pushDataToCloud")
    public void pushDataToCloud() {
        log.warn("发送数据开始：{}", cloudTopics);
        kafkaXinkeCloudProducer.send(cloudTopics, "testData");
        log.warn("发送数据结束");
    }
}

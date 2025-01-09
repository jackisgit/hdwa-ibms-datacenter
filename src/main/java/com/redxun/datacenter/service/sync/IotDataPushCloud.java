package com.redxun.datacenter.service.sync;

import com.redxun.core.kafka.KafkaXinkeCloudProducer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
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

    @Autowired
    private IotDataPushJobSyncKt iotDataPushJobSyncKt;

    @Autowired
    private IotDataPushJobSyncLy iotDataPushJobSyncLy;

    @Autowired
    private IotDataPushJobSyncZm iotDataPushJobSyncZm;

    @Autowired
    private IotDataPushJobSyncOther iotDataPushJobSyncOther;

    @Autowired
    private IotDataPushJobSyncXt iotDataPushJobSyncXt;

    @Autowired
    RedisTemplate<String, String> redisTemplate;

    @RequestMapping("/pushDataToCloud")
    public void pushDataToCloud() {
        log.warn("发送数据开始：{}", cloudTopics);
        kafkaXinkeCloudProducer.send(cloudTopics, "testData");
        log.warn("发送数据结束");
    }

    @RequestMapping("/pushData")
    public void pushKt() {
        try {
            iotDataPushJobSyncKt.execute();
            iotDataPushJobSyncLy.execute();
            iotDataPushJobSyncZm.execute();
            iotDataPushJobSyncOther.execute();
            iotDataPushJobSyncXt.execute();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @RequestMapping("/openPushDataLog")
    public void openPushDataLog(@RequestParam String key) {
        redisTemplate.opsForValue().set(key, "true");
    }

    @RequestMapping("/closePushDmpLog")
    public void closePushDmpLog(@RequestParam String key) {
        redisTemplate.opsForValue().set(key, "false");
    }

}

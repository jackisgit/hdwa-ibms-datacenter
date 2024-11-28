//package com.redxun.datacenter.config;
//
//import com.alibaba.fastjson.JSONObject;
//import lombok.extern.slf4j.Slf4j;
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.beans.factory.annotation.Value;
//import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
//import org.springframework.context.annotation.Configuration;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.kafka.support.SendResult;
//import org.springframework.util.concurrent.ListenableFuture;
//import org.springframework.util.concurrent.ListenableFutureCallback;
//
///**
// * kafak生产
// *
// * @author liurs
// * @version 1.0
// * @date 2023/02/09 17:33
// */
//@Configuration
//@Slf4j
//@ConditionalOnProperty(prefix = "spring.kafka", name = "enable", havingValue = "true")
//public class KafkaProducer {
//
//    @Autowired
//    private KafkaTemplate<String, Object> kafkaTemplate;
//
//    /**
//     * 云端报警发送topic
//     */
//    @Value("${spring.kafka.producer.topics}")
//    private String topicCloudAlarm;
//
//
//    public void send(JSONObject message) {
//        //发送消息
//        ListenableFuture<SendResult<String, Object>> future = kafkaTemplate.send(topicCloudAlarm, JSONObject.toJSONString(message));
//        future.addCallback(new ListenableFutureCallback<SendResult<String, Object>>() {
//            @Override
//            public void onFailure(Throwable throwable) {
//                //发送失败的处理
//                log.info(topicCloudAlarm + " - 云端报警 发送消息失败：" + throwable.getMessage());
//            }
//
//            @Override
//            public void onSuccess(SendResult<String, Object> stringObjectSendResult) {
//                //成功的处理
////                log.info(topicCloudAlarm + " - 云端报警 发送消息成功：" + stringObjectSendResult.toString());
//            }
//        });
//
//
//    }
//}
package com.redxun.datacenter.service;


import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.redxun.datacenter.entity.DeviceMessage;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.eclipse.paho.client.mqttv3.MqttMessage;

import java.util.concurrent.BlockingQueue;

/**
 * @author cgd
 * @Description: 消费MQTT消息写入队列
 * @date 2023/5/6 8:45 AM
 */
@Slf4j
public class ConsumerMqttToQueueRunnable implements Runnable {

    private BlockingQueue<DeviceMessage> blockingQueue;

    private MqttMessage mqttMessage;

    public ConsumerMqttToQueueRunnable(MqttMessage mqttMessage, BlockingQueue<DeviceMessage> blockingQueue) {
        this.blockingQueue = blockingQueue;
        this.mqttMessage = mqttMessage;
    }

    @Override
    public void run() {
        try {
            String message = new String(mqttMessage.getPayload(), "gb2312");
            if (StringUtils.isNotEmpty(message)) {
                DeviceMessage deviceMessage = JSON.toJavaObject(JSONObject.parseObject(message), DeviceMessage.class);
                blockingQueue.put(deviceMessage);
            }
        } catch (Throwable ex) {
            log.error("解析emqx数据异常:{}", ex);
            ex.printStackTrace();
        }
    }
}

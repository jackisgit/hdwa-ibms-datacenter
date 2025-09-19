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
public class HWYConsumerMqttToQueueRunnableInfluxDB implements Runnable {

    private BlockingQueue<DeviceMessage> blockingQueueInfluxDB;

    private MqttMessage mqttMessage;

    public HWYConsumerMqttToQueueRunnableInfluxDB(MqttMessage mqttMessage, BlockingQueue<DeviceMessage> blockingQueueInfluxDB) {
        this.blockingQueueInfluxDB = blockingQueueInfluxDB;
        this.mqttMessage = mqttMessage;
    }

    @Override
    public void run() {
        try {
            String message = new String(mqttMessage.getPayload(), "gb2312");
            if (StringUtils.isNotEmpty(message)) {
                DeviceMessage deviceMessage = JSON.toJavaObject(JSONObject.parseObject(message), DeviceMessage.class);
                blockingQueueInfluxDB.put(deviceMessage);
            }
        } catch (Exception ex) {
            log.error("华为云-influxDB-解析emqx数据异常", ex);
        }
    }
}

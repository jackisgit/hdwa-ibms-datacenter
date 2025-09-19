package com.redxun.datacenter.service.emqx;


import com.redxun.datacenter.constant.Constant;
import com.redxun.datacenter.service.HWYDeviceDataListenerService;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Component;

import java.io.UnsupportedEncodingException;

/**
 * @auther liurs
 * @Description mqtt接收回调类-华为云
 * @Date 2022-05-20
 */
@Component
@Slf4j
public class HWYMqttAcceptCallback implements MqttCallbackExtended {

    @Autowired
    @Lazy
    private HWYMqttAcceptClient hwymqttAcceptClient;


    @Autowired
    HWYDeviceDataListenerService hwylistenerService;


    /**
     * 客户端断开后触发
     *
     * @param throwable
     */
    @Override
    public void connectionLost(Throwable throwable) {
       // log.info("连接断开，可以做重连");
        if (HWYMqttAcceptClient.client == null || !HWYMqttAcceptClient.client.isConnected()) {
           // log.info("emqx重新连接....................................................");
            hwymqttAcceptClient.reconnection();
        }
    }

    /**
     * 客户端收到消息触发
     *
     * @param topic       主题
     * @param mqttMessage 消息
     */
    @Override
    public void messageArrived(String topic, MqttMessage mqttMessage) throws Exception {
        hwylistenerService.listen(mqttMessage);
    }

    /**
     * 发布消息成功
     *
     * @param token token
     */
    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
        String[] topics = token.getTopics();
        for (String topic : topics) {
            log.info("向主题：" + topic + "发送消息成功！");
        }
        try {
            MqttMessage message = token.getMessage();
            byte[] payload = message.getPayload();
            String s = new String(payload, "UTF-8");
        } catch (MqttException e) {
            e.printStackTrace();
        } catch (UnsupportedEncodingException e) {
            e.printStackTrace();
        }
    }

    /**
     * 连接emq服务器后触发
     *
     * @param b
     * @param s
     */
    @Override
    public void connectComplete(boolean b, String s) {
        //log.info("--------------------ClientId:" + MqttAcceptClient.client.getClientId() + "客户端连接成功！--------------------");
        // 以/#结尾表示订阅所有以test开头的主题
        // 订阅所有边端主题
        hwymqttAcceptClient.subscribe(Constant.mqtt_topic_prefix_cloud + "/#", 0);
    }
}


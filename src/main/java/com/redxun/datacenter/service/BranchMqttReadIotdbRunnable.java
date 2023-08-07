package com.redxun.datacenter.service;


import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.redxun.datacenter.entity.DeviceMessage;
import org.apache.commons.lang3.StringUtils;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/***
 * @title: BranchMqttReadIotdbRunnable
 * @description:
 * @company: 惠达万安
 * @author: Liurs
 * @Date: 2022年10月13日 16:22
 **/
public class BranchMqttReadIotdbRunnable implements Runnable {
    //定义LOG的输出
    private final static Logger logger = LoggerFactory.getLogger(BranchMqttReadIotdbRunnable.class);


    private DeviceIotdbDataService deviceDataService;
    private MqttMessage mqttMessage;

    public BranchMqttReadIotdbRunnable(MqttMessage mqttMessage, DeviceIotdbDataService deviceDataService) {
        this.deviceDataService = deviceDataService;
        this.mqttMessage = mqttMessage;
    }

    @Override
    public void run() {
        long startTime = System.currentTimeMillis();
        try {
            String message = new String(mqttMessage.getPayload(), "gb2312");
//			logger.info("从emq接收数据payload ={}",message);
            if (StringUtils.isNotEmpty(message)) {
                DeviceMessage deviceMessage = JSON.toJavaObject(JSONObject.parseObject(message), DeviceMessage.class);
                deviceDataService.saveDeviceDataToIotdb(deviceMessage);
            }

//			logger.info("数据存储耗时"+(System.currentTimeMillis()-startTime)+"毫秒");

        } catch (Throwable ex) {
            logger.error("解析emqx数据异常", ex);
            ex.printStackTrace();
        }
    }
}

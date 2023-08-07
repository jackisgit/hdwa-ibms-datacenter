package com.redxun.datacenter.service;

import com.google.common.collect.Queues;
import com.redxun.datacenter.config.IotdbConfig;
import com.redxun.datacenter.entity.DeviceMessage;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.boot.context.event.ApplicationStartedEvent;
import org.springframework.boot.context.event.ApplicationStartingEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/***
 * @title: TimeSeriesDBService
 * @description:
 *
 * @company: 惠达万安
 * @author: Liurs
 * @Date: 2022年10月13日 16:22
 **/
@Service
public class DeviceDataListenerService implements CommandLineRunner {
    //定义LOG的输出
    private final static Logger logger = LoggerFactory.getLogger(DeviceDataListenerService.class);

    @Autowired
    private DeviceIotdbDataService deviceIotdbDataService;

    @Autowired
    IotdbConfig iotdbConfig;

    /**
     * 10万条数据内存估算在40M左右
     */
    private BlockingQueue<DeviceMessage> blockingQueue = new ArrayBlockingQueue<>(1000000, true);

    private ThreadPoolExecutor pool = new ThreadPoolExecutor(8, 50, 5L,
            TimeUnit.MILLISECONDS, new ArrayBlockingQueue<Runnable>(80000), new ThreadPoolExecutor.CallerRunsPolicy());

//	public void listen(MqttMessage mqttMessage){
//		if(null!=mqttMessage.getPayload() && mqttMessage.getPayload().length>0){
//			try{
//				pool.execute(new BranchMqttReadIotdbRunnable(mqttMessage, deviceIotdbDataService));
//			}catch (Exception ex){
//				logger.error("BranchMqttReadIotdbRunnable error!!", ex);
//				ex.printStackTrace();
//			}
//		}
//	}


    public void listen(MqttMessage mqttMessage) {
        if (null != mqttMessage.getPayload() && mqttMessage.getPayload().length > 0) {
            try {
                pool.execute(new ConsumerMqttToQueueRunnable(mqttMessage, blockingQueue));
            } catch (Exception ex) {
                logger.error("ConsumerMqttToQueueRunnable error!!", ex);
                ex.printStackTrace();
            }
        }
    }

    /**
     * @param applicationStartedEvent
     * @Description:消费队列中消息批量插入到iot-db
     * @author cgd
     * @date 2023/5/6 3:57 PM
     */
//    @Override
//    public void onApplicationEvent(ApplicationStartedEvent applicationStartedEvent) {
//        while (true) {
//            List<DeviceMessage> list = new ArrayList<>();
//            try {
//                Queues.drain(blockingQueue, list, 2000, 10, TimeUnit.SECONDS);
//            } catch (InterruptedException e) {
//                logger.error("读取缓存队列消息异常：{}", e.getMessage());
//                throw new RuntimeException(e);
//            }
//
//            try {
//                if (list.size() != 0) {
//                    deviceIotdbDataService.batchSaveDeviceDataToIotdb(list);
//                    logger.info("批量从队列读取到的数据量是：{}，队列剩余数据是:{}", list.size(), blockingQueue.size());
//                }
//            } catch (Exception e) {
//                logger.error("缓存队列批量消费异常：{}", e.getMessage());
////                iotdbConfig.getSessionPool().close();
//            }
//        }
//    }

    @Override
    public void run(String... args) throws Exception {
        while (true) {
            List<DeviceMessage> list = new ArrayList<>();
            try {
                Queues.drain(blockingQueue, list, 2000, 10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                logger.error("读取缓存队列消息异常：{}", e.getMessage());
                throw new RuntimeException(e);
            }

            try {
                if (list.size() != 0) {
                    deviceIotdbDataService.batchSaveDeviceDataToIotdb(list);
                    logger.info("批量从队列读取到的数据量是：{}，队列剩余数据是:{}", list.size(), blockingQueue.size());
                }
            } catch (Exception e) {
                logger.error("缓存队列批量消费异常：{}", e);
//                iotdbConfig.getSessionPool().close();
            }
        }
    }
}

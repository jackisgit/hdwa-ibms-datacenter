package com.redxun.datacenter.service;

import com.google.common.collect.Queues;
import com.redxun.datacenter.config.IotdbConfig;
import com.redxun.datacenter.entity.DeviceMessage;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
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
@Slf4j
@EnableScheduling
public class DeviceDataListenerService implements CommandLineRunner {
    @Autowired
    private DeviceIotdbDataService deviceIotdbDataService;

    @Autowired
    IotdbConfig iotdbConfig;


    @Value("${iotdb.isUse}")
    private Boolean isUseIotDB;

    boolean mqttStatus = false;

    /**
     * 10万条数据内存估算在40M左右
     */
    private BlockingQueue<DeviceMessage> blockingQueue = new ArrayBlockingQueue<>(1000000, true);

    private ThreadPoolExecutor pool = new ThreadPoolExecutor(8, 50, 5L,
            TimeUnit.MILLISECONDS, new ArrayBlockingQueue<Runnable>(80000), new ThreadPoolExecutor.CallerRunsPolicy());

    public void listen(MqttMessage mqttMessage) {
        if (null != mqttMessage.getPayload() && mqttMessage.getPayload().length > 0) {
            try {
                pool.execute(new ConsumerMqttToQueueRunnable(mqttMessage, blockingQueue));
            } catch (Exception ex) {
                log.error("ConsumerMqttToQueueRunnable error!!", ex);
                ex.printStackTrace();
            }
        }
    }

    /**
     * @Description:消费队列中消息批量插入到iot-db
     * @author cgd
     * @date 2023/5/6 3:57 PM
     */
    @Override
    public void run(String... args) throws Exception {
        if (!isUseIotDB) {
            return;
        }

        while (true) {
            List<DeviceMessage> list = new ArrayList<>();
            try {
                Queues.drain(blockingQueue, list, 2000, 10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                log.error("读取缓存队列消息异常：{}", e.getMessage());
                throw new RuntimeException(e);
            }

            try {
                if (list.size() != 0) {
                    deviceIotdbDataService.batchSaveDeviceDataToIotdb(list);
                    log.info("批量从队列读取到的数据量是：{}，队列剩余数据是:{}", list.size(), blockingQueue.size());
                    mqttStatus = true;
                }
            } catch (Exception e) {
                log.error("缓存队列批量消费异常", e);
            }
        }
    }

    @Scheduled(cron = "0 0/5 * * * ?")
    public void sendHeartbeat() {
        if (mqttStatus) {
            log.info("消费机电mqtt数据正常");
            mqttStatus = false;
        } else {
            log.error("消费机电mqtt数据中断");
        }
    }


}

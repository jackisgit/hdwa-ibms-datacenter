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
import java.util.concurrent.*;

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
public class HWYDeviceDataListenerService implements CommandLineRunner {
    @Autowired
    private DeviceIotdbDataService deviceIotdbDataService;

    @Autowired
    private HWYDeviceDataServiceInfluxDB hwydeviceDataServiceInfluxDB;

    @Autowired
    IotdbConfig iotdbConfig;


    @Value("${iotdb.isUse}")
    private Boolean isUseIotDB;

    @Value("${influxdb.isUse}")
    private Boolean isUseInfluxDB;


    boolean mqttStatus = false;

    /**
     * 10万条数据内存估算在40M左右
     */
    private BlockingQueue<DeviceMessage> blockingQueue = new ArrayBlockingQueue<>(1000000, true);
    private BlockingQueue<DeviceMessage> blockingQueueInfluxDB = new ArrayBlockingQueue<>(1000000, true);

    private ThreadPoolExecutor pool = new ThreadPoolExecutor(8, 50, 5L,
            TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(80000), new ThreadPoolExecutor.CallerRunsPolicy());

    private ThreadPoolExecutor poolInfluxDB = new ThreadPoolExecutor(8, 50, 5L,
            TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(80000), new ThreadPoolExecutor.CallerRunsPolicy());

    public void listen(MqttMessage mqttMessage) {
        if (null != mqttMessage.getPayload() && mqttMessage.getPayload().length > 0) {
            if (isUseIotDB) {
                try {
                    pool.execute(new ConsumerMqttToQueueRunnable(mqttMessage, blockingQueue));
                } catch (Exception ex) {
                    log.error("iotDB-ConsumerMqttToQueueRunnable error!!", ex);
                }
            }

            if (isUseInfluxDB) {
                try {
                    poolInfluxDB.execute(new HWYConsumerMqttToQueueRunnableInfluxDB(mqttMessage, blockingQueueInfluxDB));
                } catch (Exception ex) {
                    log.error("华为云-pool-influxDB-ConsumerMqttToQueueRunnable error!!", ex);
                }
            }
        }
    }

    /**
     * @Description:消费队列中消息批量插入到iot-db
     * @author cgd
     * @date 2023/5/6 3:57 PM
     */
    @Override
    public void run(String... args) {
        if (isUseIotDB) {
            CompletableFuture.runAsync(() -> {
                while (true) {
                    List<DeviceMessage> list = new ArrayList<>();
                    try {
                        Queues.drain(blockingQueue, list, 2000, 10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        log.error("iotDB-读取缓存队列消息异常", e);
                    }

                    try {
                        if (list.size() != 0) {
                            deviceIotdbDataService.batchSaveDeviceDataToIotdb(list);
                            log.warn("iotDB-批量从队列读取到的数据量是：{}，队列剩余数据是:{}", list.size(), blockingQueue.size());
                            mqttStatus = true;
                        }
                    } catch (Exception e) {
                        log.error("iotDB-缓存队列批量消费异常", e);
                    }
                }
            });
        }
        if (isUseInfluxDB) {
            CompletableFuture.runAsync(() -> {
                while (true) {
                    List<DeviceMessage> listInfluxDB = new ArrayList<>();
                    try {
                        Queues.drain(blockingQueueInfluxDB, listInfluxDB, 2000, 10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        log.error("华为云-influxDB-读取缓存队列消息异常", e);
                    }

                    try {
                        if (listInfluxDB.size() != 0) {
                            hwydeviceDataServiceInfluxDB.batchSaveDeviceDataToInfluxDB(listInfluxDB);
                            log.warn("华为云-influxDB-批量从队列读取到的数据量是：{}，队列剩余数据是:{}", listInfluxDB.size(), blockingQueueInfluxDB.size());
                            mqttStatus = true;
                        }
                    } catch (Exception e) {
                        log.error("华为云-influxDB-缓存队列批量消费异常", e);
                    }
                }
            });
        }
    }


    @Scheduled(cron = "0 0/5 * * * ?")
    public void sendHeartbeat() {
        if (mqttStatus) {
            log.info("华为云消费机电mqtt数据正常");
            mqttStatus = false;
        } else {
            log.error("华为云消费机电mqtt数据中断");
        }
    }


}

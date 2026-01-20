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
public class DeviceDataListenerService implements CommandLineRunner {
    @Autowired
    private DeviceIotdbDataService deviceIotdbDataService;

    @Autowired
    private DeviceDataServiceInfluxDB deviceDataServiceInfluxDB;

    @Autowired
    private DeviceDataServiceRedis deviceDataServiceRedis;

    @Autowired
    IotdbConfig iotdbConfig;


    @Value("${iotdb.isUse}")
    private Boolean isUseIotDB;

    @Value("${influxdb.isUse}")
    private Boolean isUseInfluxDB;


    private volatile boolean mqttStatus = false;
    /**
     * 10万条数据内存估算在40M左右
     */
    private BlockingQueue<DeviceMessage> blockingQueue = new ArrayBlockingQueue<>(10, true);
    private BlockingQueue<DeviceMessage> blockingQueueInfluxDB = new ArrayBlockingQueue<>(5000000, true);

    private final ExecutorService influxDBProcessingPool =
            Executors.newFixedThreadPool(
                    8,
                    r -> new Thread(r, "influxdb-batch-processor")
            );

    private ThreadPoolExecutor pool = new ThreadPoolExecutor(1, 1, 60L,
            TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(80), new ThreadPoolExecutor.AbortPolicy());

    private ThreadPoolExecutor poolInfluxDB = new ThreadPoolExecutor(8, 10, 60L,
            TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(80000), new ThreadPoolExecutor.AbortPolicy());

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
                    poolInfluxDB.execute(new ConsumerMqttToQueueRunnableInfluxDB(mqttMessage, blockingQueueInfluxDB));
                } catch (Exception ex) {
                    log.error("poolInfluxDB-ConsumerMqttToQueueRunnable error!!", ex);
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
                            log.warn("iotDB-批量从队列读取到的数据量是：{}，队列剩余数据是:{}", list.size(), blockingQueue.size());
                            deviceIotdbDataService.batchSaveDeviceDataToIotdb(list);
                            mqttStatus = true;
                        }
                    } catch (Exception e) {
                        log.error("iotDB-缓存队列批量消费异常", e);
                    }
                }
            });
        }
        if (isUseInfluxDB) {
//            CompletableFuture.runAsync(() -> {
//                while (true) {
//                    List<DeviceMessage> listInfluxDB = new ArrayList<>();
//                    try {
//                        Queues.drain(blockingQueueInfluxDB, listInfluxDB, 2000, 10, TimeUnit.SECONDS);
//                    } catch (InterruptedException e) {
//                        log.error("influxDB-读取缓存队列消息异常", e);
//                    }
//
//                    try {
//                        if (listInfluxDB.size() != 0) {
//                            deviceDataServiceInfluxDB.batchSaveDeviceDataToInfluxDB(listInfluxDB);
//                            log.warn("influxDB-批量从队列读取到的数据量是：{}，队列剩余数据是:{}", listInfluxDB.size(), blockingQueueInfluxDB.size());
//                            mqttStatus = true;
//                        }
//                    } catch (Exception e) {
//                        log.error("influxDB-缓存队列批量消费异常", e);
//                    }
//                }
//            });
            // 启动多个消费者线程
            for (int i = 0; i < Runtime.getRuntime().availableProcessors(); i++) {
                log.info("启用消费线程数:{}", i);
                CompletableFuture.runAsync(() -> {
                    while (true) {
                        long startTime = System.currentTimeMillis();
                        List<DeviceMessage> listInfluxDB = new ArrayList<>();
                        try {
                            // 减少单次获取的数量，提高响应速度
                            Queues.drain(blockingQueueInfluxDB, listInfluxDB, 2000, 5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            log.error("influxDB-读取缓存队列消息异常", e);
                            Thread.currentThread().interrupt();
                            break;
                        }

                        try {
                            if (!listInfluxDB.isEmpty()) {
                                deviceDataServiceInfluxDB.batchSaveDeviceDataToInfluxDB(listInfluxDB);
                                long timeMillis = System.currentTimeMillis() - startTime;
                                if (timeMillis >= 1000) {
                                    log.info("influxDB-批量从队列读取到的数据量是：{},队列剩余数据是:{},耗时较长:{}",
                                            listInfluxDB.size(), blockingQueueInfluxDB.size(), timeMillis);
                                } else {
                                    log.info("influxDB-批量从队列读取到的数据量是：{},队列剩余数据是:{},耗时:{}",
                                            listInfluxDB.size(), blockingQueueInfluxDB.size(), timeMillis);
                                }

                                //CompletableFuture.runAsync(() -> {
                                //保存最新的数据到redis
                                long redisStartTime = System.currentTimeMillis();
                                deviceDataServiceRedis.saveLatestDeviceDataToRedis(listInfluxDB);
                                long redisTimeMillis = System.currentTimeMillis() - redisStartTime;
                                if (redisTimeMillis >= 1000) {
                                    log.info("redis-批量从队列读取到的数据量是：{},队列剩余数据是:{},耗时较长:{}",
                                            listInfluxDB.size(), blockingQueueInfluxDB.size(), redisTimeMillis);
                                } else {
                                    log.info("redis-批量从队列读取到的数据量是：{},队列剩余数据是:{},耗时:{}",
                                            listInfluxDB.size(), blockingQueueInfluxDB.size(), redisTimeMillis);
                                }
                                //});
                                mqttStatus = true;
                            }
                        } catch (Exception e) {
                            log.error("influxDB-缓存队列批量消费异常", e);
                        }
                    }
                }, influxDBProcessingPool); // 使用专用线程池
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

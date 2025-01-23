package com.redxun.datacenter.influx.config;

import okhttp3.ConnectionPool;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import org.influxdb.InfluxDB;
import org.influxdb.InfluxDBFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.TimeUnit;

/**
 * InfluxDB连接配置
 *
 * @author abao
 * @since 2024/10/24
 */
@Configuration
public class InfluxDBConfig {

    @Value("${influxdb.url}")
    private String influxDbUrl;

    @Value("${influxdb.username}")
    private String username;

    @Value("${influxdb.password}")
    private String password;

    @Value("${influxdb.database}")
    private String databaseName;

    @Value("${influxdb.connectTimeout}")
    private Long connectTimeout;

    @Value("${influxdb.writeTimeout}")
    private Long writeTimeout;

    @Value("${influxdb.readTimeout}")
    private Long readTimeout;

    @Value("${influxdb.isShort}")
    private boolean isShort;

    @Value("${influxdb.pool.isPool}")
    private boolean isPool;

    @Value("${influxdb.pool.maxIdleConnections}")
    private Integer maxIdleConnections;

    @Value("${influxdb.pool.keepAliveDuration}")
    private Integer keepAliveDuration;

    /**
     * 配置influxdb连接
     *
     * @return
     */
    @Bean
    public InfluxDB influxDB() {
        OkHttpClient.Builder client = new OkHttpClient.Builder()
                .connectTimeout(connectTimeout, TimeUnit.SECONDS)
                .writeTimeout(writeTimeout, TimeUnit.SECONDS)
                .readTimeout(readTimeout, TimeUnit.SECONDS)
                .retryOnConnectionFailure(true);
        //是否启用短连接,实现InfluxDB各节点负载均衡
        if (isShort) {
            client.addNetworkInterceptor(chain -> {
                Request newRequest = chain.request().newBuilder().header("Connection", "close").build();
                return chain.proceed(newRequest);
            });
        }
        //是否启用连接池
        if (isPool) {
            client.connectionPool(new ConnectionPool(maxIdleConnections, keepAliveDuration, TimeUnit.SECONDS));
        }
        InfluxDB influxdb = InfluxDBFactory.connect(influxDbUrl, username, password, client);
        influxdb.setDatabase(databaseName);
        return influxdb;
    }
}

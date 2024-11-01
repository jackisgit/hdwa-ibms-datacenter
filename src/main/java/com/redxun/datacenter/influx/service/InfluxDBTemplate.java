package com.redxun.datacenter.influx.service;

import lombok.extern.slf4j.Slf4j;
import org.influxdb.InfluxDB;
import org.influxdb.dto.Point;
import org.influxdb.dto.Query;
import org.influxdb.dto.QueryResult;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * @author abao
 * @since 2024/10/24
 */
@Slf4j
@Component
public class InfluxDBTemplate {

    @Autowired
    private InfluxDB influxDB;


    /**
     * 插入单条数据
     *
     * @param measurement 表名
     * @param timeMillis  时间戳
     * @param fields      字段名:值
     */
    public void insert(String measurement, long timeMillis, Map<String, Object> fields) {
        //构建
        Point.Builder builder = Point.measurement(measurement);
        //指定时间戳
        builder.time(timeMillis + 8 * 3600 * 1000, TimeUnit.MILLISECONDS);
        //设置field
        builder.fields(fields);
        influxDB.write(builder.build());
        influxDB.close();
    }

    /**
     * 插入单条数据，同时指定tag
     *
     * @param measurement 表名
     * @param timeMillis  时间戳
     * @param tags        索引
     * @param fields      字段名:值
     */
    public void insert(String measurement, long timeMillis, Map<String, String> tags, Map<String, Object> fields) {
        //构建
        Point.Builder builder = Point.measurement(measurement);
        //指定时间戳，需要设置时区加8小时
        builder.time(timeMillis + 8 * 3600 * 1000, TimeUnit.MILLISECONDS);
        //builder.time(timeMillis, TimeUnit.MILLISECONDS);
        //tag属性只能存储String类型
        builder.tag(tags);
        //设置field
        builder.fields(fields);
        influxDB.write(builder.build());
        influxDB.close();
    }


    /**
     * 批量插入数据,list中的数据顺序必须一致，数量必须相同
     *
     * @param measurements 表名
     * @param times        时间戳
     * @param fields       字段名
     * @param values       值
     */
    public void insertBatch(List<String> measurements, List<Long> times, List<String> fields, List<String> values) {
        try {
            List<String> lines = new ArrayList<>();
            for (int i = 0; i < measurements.size(); i++) {
                Point.Builder builder = Point.measurement(measurements.get(i));
                //指定时间戳
                builder.time(times.get(i), TimeUnit.MILLISECONDS);
                //设置field
                builder.addField(fields.get(i), values.get(i));
                lines.add(builder.build().lineProtocol());
            }
            influxDB.write(lines);
        } catch (Exception e) {
            log.error("批量插入数据失败", e);
        } finally {
            influxDB.close();
        }
    }

    /**
     * 查询数据
     *
     * @param sql 查询语句
     * @return
     */
    public List<Map<String, Object>> queryData(String sql) {
        List<Map<String, Object>> results = new ArrayList<>();
        try {
            QueryResult queryResult = influxDB.query(new Query(sql));
            if (queryResult.getResults() != null && queryResult.getResults().get(0).getSeries() != null) {
                queryResult.getResults().forEach(result -> result.getSeries().forEach(serial -> {
                    List<String> columns = serial.getColumns();
                    int fieldSize = columns.size();
                    serial.getValues().forEach(value -> {
                        Map<String, Object> obj = new HashMap<>(16);
                        for (int i = 0; i < fieldSize; i++) {
                            //time属性  需要转换时间格式位yyyy-MM-dd HH:mm:ss
                            if ("time".equalsIgnoreCase(columns.get(i))) {
                                obj.put(columns.get(i), convertDateTime(value.get(i).toString()));
                            } else {
                                obj.put(columns.get(i), value.get(i));
                            }
                        }
                        results.add(obj);
                    });
                }));
            }
        } catch (Exception e) {
            log.error("查询InfluxDb数据失败-sql:{}", sql, e);
        } finally {
            influxDB.close();
        }
        return results;
    }

    /**
     * 转换时间格式
     *
     * @param input
     * @return
     */
    public static String convertDateTime(String input) {
        // 定义输入格式，包括时区信息
        SimpleDateFormat inputFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ssX");
        // 解析时需要设置为UTC时区，因为输入字符串是带时区的
        inputFormat.setTimeZone(TimeZone.getTimeZone("UTC"));
        // 定义输出格式
        SimpleDateFormat outputFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        // 设置为期望的时区，例如GMT+8
        outputFormat.setTimeZone(TimeZone.getTimeZone("GMT+8"));
        try {
            // 解析输入字符串为Date对象
            Date date = inputFormat.parse(input);
            // 将Date对象格式化为输出字符串
            return outputFormat.format(date);
        } catch (ParseException e) {
            e.printStackTrace();
            return null;
        }
    }
}

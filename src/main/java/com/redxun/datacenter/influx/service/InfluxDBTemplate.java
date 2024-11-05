package com.redxun.datacenter.influx.service;

import lombok.extern.slf4j.Slf4j;
import org.influxdb.InfluxDB;
import org.influxdb.dto.Point;
import org.influxdb.dto.Query;
import org.influxdb.dto.QueryResult;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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
        //tag属性只能存储String类型
        if (tags != null && !tags.isEmpty()) {
            builder.tag(tags);
        }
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
     * @param dataType     数据类型 0 字符串 1 整形 2 浮点型
     */
    public void insertBatch(List<String> measurements, List<Long> times, List<String> fields, List<String> values, int dataType) {
        try {
            List<String> lines = new ArrayList<>();
            for (int i = 0; i < measurements.size(); i++) {
                Point.Builder builder = Point.measurement(measurements.get(i));
                //指定时间戳
                builder.time(times.get(i) + 8 * 3600 * 1000, TimeUnit.MILLISECONDS);
                //设置field
                if (dataType == 0) {
                    builder.addField(fields.get(i), values.get(i));
                } else if (dataType == 1) {
                    builder.addField(fields.get(i), Integer.parseInt(values.get(i)));
                } else if (dataType == 2) {
                    builder.addField(fields.get(i), Double.parseDouble(values.get(i)));
                }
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
     * 批量插入数据,list中的数据顺序必须一致，数量必须相同
     *
     * @param measurements 表名
     * @param times        时间戳
     * @param tags         索引
     * @param fields       字段名
     * @param values       值
     * @param dataType     数据类型 0 字符串 1 整形 2 浮点型
     */
    public void insertBatch(List<String> measurements, List<Long> times, List<Map<String, String>> tags, List<String> fields, List<String> values, int dataType) {
        try {
            List<String> lines = new ArrayList<>();
            for (int i = 0; i < measurements.size(); i++) {
                Point.Builder builder = Point.measurement(measurements.get(i));
                //指定时间戳
                builder.time(times.get(i) + 8 * 3600 * 1000, TimeUnit.MILLISECONDS);
                //指定索引
                builder.tag(tags.get(i));
                //设置field
                if (dataType == 0) {
                    builder.addField(fields.get(i), values.get(i));
                } else if (dataType == 1) {
                    builder.addField(fields.get(i), Integer.parseInt(values.get(i)));
                } else if (dataType == 2) {
                    builder.addField(fields.get(i), Double.parseDouble(values.get(i)));
                }
                lines.add(builder.build().lineProtocol());
            }
            influxDB.write(lines);
        } catch (Exception e) {
            log.error("批量插入数据失败（带索引）", e);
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
    public List<Map<String, String>> queryData(String sql) {
        List<Map<String, String>> results = new ArrayList<>();
        try {
            QueryResult queryResult = influxDB.query(new Query(sql));
            if (queryResult.getResults() != null && queryResult.getResults().get(0).getSeries() != null) {
                queryResult.getResults().forEach(result -> result.getSeries().forEach(serial -> {
                    List<String> columns = serial.getColumns();
                    int fieldSize = columns.size();
                    serial.getValues().forEach(value -> {
                        Map<String, String> obj = new HashMap<>(16);
                        for (int i = 0; i < fieldSize; i++) {
                            obj.put(columns.get(i), value.get(i) == null ? "" : value.get(i).toString());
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
}

package com.redxun.datacenter.influx.service;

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
@Component
public class InfluxDBTemplate {

    @Autowired
    private InfluxDB influxDB;


    /**
     * 插入单条数据
     *
     * @param measurement
     * @param timeMillis
     * @param fields
     */
    public void insert(String measurement, long timeMillis, Map<String, Object> fields) {
        //构建
        Point.Builder builder = Point.measurement(measurement);
        //指定时间戳
        builder.time(timeMillis, TimeUnit.MILLISECONDS);
        //设置field
        builder.fields(fields);
        influxDB.write(builder.build());
        influxDB.close();
    }

    /**
     * 插入单条数据，同时指定tag
     *
     * @param measurement
     * @param timeMillis
     * @param tags
     * @param fields
     */
    public void insert(String measurement, long timeMillis, Map<String, String> tags, Map<String, Object> fields) {
        //构建
        Point.Builder builder = Point.measurement(measurement);
        //指定时间戳
        builder.time(timeMillis, TimeUnit.MILLISECONDS);
        //tag属性只能存储String类型
        builder.tag(tags);
        //设置field
        builder.fields(fields);
        influxDB.write(builder.build());
        influxDB.close();
    }


    /**
     * 批量插入数据
     *
     * @param measurements
     * @param times
     * @param fields
     * @param values
     */
    public void insertBatch(List<String> measurements, List<Long> times, List<String> fields, List<String> values) {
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
        influxDB.close();
    }

    /**
     * 查询数据
     *
     * @param sql
     * @return
     */
    public List<Map<String, Object>> queryData(String sql) {
        List<Map<String, Object>> results = new ArrayList<>();
        QueryResult queryResult = influxDB.query(new Query(sql));
        queryResult.getResults().forEach(result -> result.getSeries().forEach(serial -> {
            List<String> columns = serial.getColumns();
            int fieldSize = columns.size();
            serial.getValues().forEach(value -> {
                Map<String, Object> obj = new HashMap<>();
                for (int i = 0; i < fieldSize; i++) {
                    obj.put(columns.get(i), value.get(i));
                }
                results.add(obj);
            });
        }));
        influxDB.close();
        return results;
    }
}

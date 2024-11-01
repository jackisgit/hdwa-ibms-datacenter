package com.redxun.datacenter.influx.entity;

import lombok.Data;

import java.util.Map;

/**
 * @author abao
 * @since 2024/10/29
 */
@Data
public class InfluxDBInsertParam {

    /**
     * 表名
     */
    private String measurement;

    /**
     * 项目id
     */
    private String projectId;

    /**
     * 对象id
     */
    private String objectId;



    /**
     * 点位列表
     */
    private Map<String, Object> fields;

    /**
     * 索引
     */
    private Map<String, String> tags;


    /**
     * 时间戳
     */
    private long timeMillis;


}

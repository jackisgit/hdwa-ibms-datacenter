package com.redxun.datacenter.influx.entity;

import lombok.Data;

import javax.validation.constraints.NotBlank;
import java.util.Map;

/**
 * 插入数据参数
 * @author abao
 * @since 2024/10/29
 */
@Data
public class InfluxDBInsertParam {

    /**
     * 项目id
     */
    @NotBlank(message = "项目id不能为空")
    private String projectId;

    /**
     * 对象id
     */
    @NotBlank(message = "对象id不能为空")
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

package com.redxun.datacenter.influx.entity;

import lombok.Data;
import org.springframework.validation.annotation.Validated;

import javax.validation.constraints.Pattern;
import java.util.List;

/**
 * @author abao
 * @since 2024/10/29
 */
@Data
public class InfluxDBQueryParam {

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
     * 排序 asc/desc
     */
    private String sortWay="desc";

    /**
     * 开始时间
     */
    @Pattern(regexp = "^\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}$",
            message = "输入格式错误，正确格式为：yyyy-MM-dd HH:mm")
    private String startTime;

    /**
     * 结束时间
     */
    @Pattern(regexp = "^\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}$",
            message = "输入格式错误，正确格式为：yyyy-MM-dd HH:mm")
    private String endTime;

    /**
     * 点位列表
     */
    private List<String> pointList;


}

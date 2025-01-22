package com.redxun.datacenter.influx.entity;

import lombok.Data;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.Pattern;
import java.util.List;

/**
 * 查询参数
 *
 * @author abao
 * @since 2024/10/29
 */
@Data
public class InfluxDBQueryParam {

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
     * 排序 asc/desc
     */
    private String sortWay = "asc";

    /**
     * 开始时间
     */
    @NotBlank(message = "开始时间不能为空")
    @Pattern(regexp = "^\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}$",
            message = "输入格式错误，正确格式为：yyyy-MM-dd HH:mm")
    private String startTime;

    /**
     * 结束时间
     */
    @NotBlank(message = "结束时间不能为空")
    @Pattern(regexp = "^\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}$",
            message = "输入格式错误，正确格式为：yyyy-MM-dd HH:mm")
    private String endTime;

    /**
     * 查询多个点位
     */
    private List<String> pointList;

    /**
     * 查询单个点位
     */
    private String point;

    /**
     * 时间类型 5m 10m 1h
     */
    private String avgTimeType = "5m";

    /**
     * 返回时间类型 0:时间戳（13位） 1：日期格式（yyyy-MM-dd HH:mm:ss）
     */
    private Integer resultTimeType = 0;

    /**
     * 填充类型 0:不填充，1:填充0 2:前一个值填充
     */
    private Integer fillType = 2;

    /**
     * 查询类型 0:查询有数据的行 1:补全没有数据的时间片段行，启用填充数据
     */
    private Integer queryType = 1;


}

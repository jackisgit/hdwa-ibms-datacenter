package com.redxun.datacenter.influx.entity;

import lombok.Data;

import javax.validation.constraints.Max;
import javax.validation.constraints.Min;

/**
 * 分页查询参数
 *
 * @author abao
 * @since 2024/11/04
 */
@Data
public class InfluxDBQueryPageParam extends InfluxDBQueryParam {

    /**
     * 每页显示条数
     */
    @Max(value = 1000, message = "每页显示条数不能超过500")
    @Min(value = 1, message = "每页显示条数不能小于1")
    private Integer pageSize = 10;


    /**
     * 当前页
     */
    @Min(value = 1, message = "当前页不能小于1")
    private Integer pageNumber = 1;


}

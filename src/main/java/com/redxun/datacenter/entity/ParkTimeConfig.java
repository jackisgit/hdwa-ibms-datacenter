package com.redxun.datacenter.entity;

import lombok.Data;


@Data
public class ParkTimeConfig {


    /***
     * id
     */
    private String id;

    /***
     * 名称
     */
    private String name;

    /***
     * 结束时间
     */
    private String startTime;

    /***
     * 结束时间
     */
    private String endTime;

    /***
     * 序号
     */
    private Integer sort;

    /***
     * 跨天标识 0正常 1跨天
     */
    private Integer strideDayFlag;

}




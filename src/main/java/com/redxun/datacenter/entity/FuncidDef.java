package com.redxun.datacenter.entity;

import com.alibaba.fastjson.JSONArray;
import lombok.Getter;
import lombok.Setter;

@Setter
@Getter
public class FuncidDef {

	private String id;
	private String groupCode;
	private String projectId;
	private String code;
	private String origCode;
	private String name;
	private String aliasCode;
	private String aliasName;
	private String classCode;
	private String type;
	private String firstTag;
	private String secondTag;
	private String priority;
	private String inputMode;
	private String unit;
	private String origDataType;
	private Boolean isMultiple = false;
	private Boolean isRegion = false;
	private String formater;
	private JSONArray dataSource;
	private String note;
	private Boolean subFlag;
	private Boolean weakPoint;


}

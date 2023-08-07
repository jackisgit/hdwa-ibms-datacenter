package com.redxun.datacenter.util;


import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.UnsupportedEncodingException;
import java.math.BigDecimal;
import java.text.SimpleDateFormat;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * @author liurs
 * @Description java对象转换的帮助工具类
 */
public class ConvertUtil {
    //定义LOG的输出
    private static Logger logger = LoggerFactory.getLogger(ConvertUtil.class);


    /*** =================================================================
     * 将object转换为相应字符型、整型
     *
     * ================================================================== **/
    /**
     * 将通用对象s转换为long类型，如果字符串为空或null，返回r；
     *
     * @param s
     * @param r
     * @return
     * @author liurs
     */
    public static long Obj2long(Object s, long r) {
        long i = r;
        try {
            if (null != s) {
                String str = s.toString().trim();
                ///i = Long.parseLong(str);
                BigDecimal bg = new BigDecimal(str);
                if (bg.doubleValue() == bg.longValue()) {
                    i = bg.longValue();
                }
            }
        } catch (Exception e) {
            i = r;
        }
        return i;
    }


    /**
     * 将通用对象s转换为long类型，如果字符串为空或null，返回0；
     *
     * @param s
     * @return
     * @author liurs
     */
    public static long Obj2long(Object s) {
        long i = 0;
        try {
            if (null != s) {
                String str = s.toString().trim();
                ///i = Long.parseLong(str);
                BigDecimal bg = new BigDecimal(str);
                if (bg.doubleValue() == bg.longValue()) {
                    i = bg.longValue();
                }
            }
        } catch (Exception e) {
            i = 0;
        }
        return i;
    }


    /**
     * 将通用对象s转换为long类型，如果字符串为空或null，返回r；
     *
     * @param s
     * @return
     * @author liurs
     */
    public static double Obj2Double(Object s, double r) {
        double i = r;
        try {
            if (null != s) {
                String str = s.toString().trim();
                //i = Double.parseDouble(str);
                BigDecimal bg = new BigDecimal(str);
                i = bg.doubleValue();
            }
        } catch (Exception e) {
            i = r;
        }
        return i;
    }

    /**
     * 将通用对象s转换为long类型，如果字符串为空或null，返回0；
     *
     * @param s
     * @return
     * @author liurs
     */
    public static double Obj2Double(Object s) {
        double i = 0;
        try {
            if (null != s) {
                String str = s.toString().trim();
                //i = Double.parseDouble(str);
                BigDecimal bg = new BigDecimal(str);
                i = bg.doubleValue();
            }
        } catch (Exception e) {
            i = 0;
        }
        return i;
    }


    /**
     * 将通用对象s转换为int类型，如果字符串为空或null，返回r；
     *
     * @param s
     * @param r
     * @return
     * @author liurs
     */
    public static int Obj2int(Object s, int r) {
        int i = r;
        try {
            if (null != s) {
                String str = s.toString().trim();
                //i = Integer.parseInt(str);
                BigDecimal bg = new BigDecimal(str);
                if (bg.doubleValue() == bg.intValue()) {
                    i = bg.intValue();
                }
            }
        } catch (Exception e) {
            i = r;
        }
        return i;
    }

    /**
     * 将通用对象s转换为int类型，如果字符串为空或null，返回0；
     *
     * @param s
     * @return
     * @author liurs
     */
    public static int Obj2int(Object s) {
        int i = 0;
        try {
            if (null != s) {
                String str = s.toString().trim();
                //i = Integer.parseInt(str);
                BigDecimal bg = new BigDecimal(str);
                if (bg.doubleValue() == bg.intValue()) {
                    i = bg.intValue();
                }
            }
        } catch (Exception e) {
            i = 0;
        }
        return i;
    }


    /**
     * 将通用对象s转换为float类型，如果字符串为空或null，返回r；
     *
     * @param s
     * @param r
     * @return
     * @author liurs
     */
    public static float Obj2Float(Object s, float r) {
        float i = r;
        try {
            if (null != s) {
                String str = s.toString().trim();
                //i = Float.parseFloat(str);
                BigDecimal bg = new BigDecimal(str);
                i = bg.floatValue();
            }
        } catch (Exception e) {
            i = r;
        }
        return i;
    }

    /**
     * 将通用对象s转换为float类型，如果字符串为空或null，返回0；
     *
     * @param s
     * @return
     * @author liurs
     */
    public static float Obj2Float(Object s) {
        float i = 0;
        try {
            if (null != s) {
                String str = s.toString().trim();
                //i = Float.parseFloat(str);
                BigDecimal bg = new BigDecimal(str);
                i = bg.floatValue();
            }
        } catch (Exception e) {
            i = 0;
        }
        return i;
    }

    /**
     * 将通用对象s转换为String类型，如果字符串为空或null，返回r；
     *
     * @param s
     * @param r
     * @return
     * @author liurs
     */
    public static String Obj2Str(Object s, String r) {
        String str = r;
        try {
            if (null != s) {
                str = String.valueOf(s).trim();
            }

            if (null == str || str.trim().length() == 0 || "null".equalsIgnoreCase(str.trim())) {
                str = r;
            }
        } catch (Exception e) {
            str = r;
        }
        return str;
    }


    /**
     * 将通用对象s转换为String类型，如果字符串为空或null，返回""；
     *
     * @param s
     * @return
     * @author liurs
     */
    public static String Obj2Str(Object s) {
        String str = "";
        try {
            if (null != s) {
                str = String.valueOf(s).trim();
            }

            if (null == str || str.trim().length() == 0 || "null".equalsIgnoreCase(str.trim())) {
                str = "";
            }
        } catch (Exception e) {
            str = "";
        }
        return str;
    }

    /**
     * 将字符串 转换成 boolean 类型
     *
     * @param r
     * @return
     */
    public static boolean Obj2Boolean(Object r) {
        boolean result = false;
        try {
            String str = Obj2Str(r, "");
            if (null != str && str.trim().length() > 0) {
                Boolean rBoolean = Boolean.parseBoolean(str.trim());
                if (null != rBoolean) {
                    result = rBoolean.booleanValue();
                }
            }
        } catch (Exception e) {
            result = false;
        }
        return result;
    }

    /**
     * 将字符串 转换成 boolean 类型
     *
     * @param r
     * @return
     */
    public static boolean Str2Boolean(String r) {
        boolean result = false;
        try {
            if (null != r && r.trim().length() > 0) {
                Boolean rBoolean = Boolean.parseBoolean(r.trim());
                if (null != rBoolean) {
                    result = rBoolean.booleanValue();
                }
            }
        } catch (Exception e) {
            result = false;
        }
        return result;
    }


    /**
     * 去掉字符串 中前后的空格
     *
     * @param r
     * @return
     */
    public static String StringTrim(String r) {
        String str = r;
        try {
            if (null != r) {
                str = r.trim();
            }
        } catch (Exception e) {
            str = r;
        }
        return str;
    }


    /**
     * 将long对象s转换为String类型，如果s为0，返回字符串r；
     *
     * @param s
     * @return
     */
    public static String Long2Str(long s, String r) {
        String str = r;
        try {
            if (s != 0) {
                str = String.valueOf(s);
            }
        } catch (Exception e) {
            str = r;
        }
        return str;
    }


    /***
     * 将double字符串对象d, 转换为int类型，如果d为NULL和空，返回0；
     * @param d
     * @return
     */
    public static int DoubleStr2Int(String d) {
        int i = 0;
        try {
            if (d != null && d.trim().length() > 0) {
                Double D1 = new Double(d);
                i = D1.intValue();
            }
        } catch (Exception e) {
            i = 0;
        }
        return i;
    }

    /***
     * 将double字符串对象d, 转换为long类型，如果d为NULL和空，返回0；
     * @param d
     * @return
     */
    public static long DoubleStr2Long(String d) {
        long i = 0;
        try {
            if (d != null && d.trim().length() > 0) {
                Double D1 = new Double(d);
                i = D1.longValue();
            }
        } catch (Exception e) {
            i = 0;
        }
        return i;
    }


    /*** =================================================================
     * 时间不同格式进行转换
     *
     * ================================================================== **/
    /**
     * 将毫秒数转换为yyyy-MM-dd HH:mm:ss格式的时间串
     *
     * @param millis
     * @return
     */
    public static String Millis2StrLong(long millis) {
        if (millis <= 0) {
            return "";
        }

        try {
            DateTimeFormatter df = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            Instant instant = Instant.ofEpochMilli(millis);
            LocalDateTime localDeteTime = LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
            String s = df.format(localDeteTime);
            return s;
        } catch (Exception ex) {
            logger.error("Millis2StrLong error! request millis:" + millis, ex);
        }
        return "";
    }


    /**
     * 将毫秒数转换为HH:mm:ss格式的时间串
     *
     * @param millis
     * @return
     */
    public static String Millis2HmsStrLong(long millis) {
        if (millis <= 0) {
            return "";
        }
        Calendar calendar = Calendar.getInstance();
        calendar.setTimeInMillis(millis);
        Date date = calendar.getTime();
        SimpleDateFormat datetimeFormat = new SimpleDateFormat("HH:mm:ss");
        String s = datetimeFormat.format(date);
        return s;
    }


    /**
     * 将yyyy-MM-dd HH:mm:ss类型的字符串转换为毫秒数
     *
     * @param dateStr
     * @return
     */
    public static long StrLong2Millis(String dateStr) {
        if (dateStr == null || "".equals(dateStr.trim())) {
            return 0;
        }

        try {
            DateTimeFormatter df = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            LocalDateTime localDateTime = LocalDateTime.parse(dateStr, df);
            Instant instant = localDateTime.atZone(ZoneId.systemDefault()).toInstant();
            long lTime = instant.toEpochMilli();
            return lTime;
        } catch (Exception ex) {
            logger.error("StrLong2Millis error! request dateStr:" + dateStr, ex);
        }
        return 0;
    }

    public static String StrToStr(String dateStr, String _dtFormat) {
        if (dateStr == null || "".equals(dateStr.trim())) {
            return "";
        }

        try {
            DateTimeFormatter df = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            LocalDateTime localDateTime = LocalDateTime.parse(dateStr, df);
            Instant instant = localDateTime.atZone(ZoneId.systemDefault()).toInstant();
            long lTime = instant.toEpochMilli();
            String timeStr = Millis2FormatStr(lTime, _dtFormat);
            return timeStr;
        } catch (Exception ex) {
            logger.error("StrLong2Millis error! request dateStr:" + dateStr, ex);
        }
        return "";
    }


    /**
     * 将毫秒数转换为yyyy-MM-dd格式的时间串
     *
     * @param millis
     * @return
     */
    public static String Millis2Str(long millis) {
        if (millis <= 0) {
            return "";
        }

        try {
            DateTimeFormatter df = DateTimeFormatter.ofPattern("yyyy-MM-dd");
            Instant instant = Instant.ofEpochMilli(millis);
            LocalDateTime localDeteTime = LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
            String s = df.format(localDeteTime);
            return s;
        } catch (Exception ex) {
            logger.error("Millis2Str error! request millis:" + millis, ex);
        }
        return "";
    }


    /**
     * 将yyyy-MM-dd类型的字符串转换为毫秒数
     *
     * @param dateStr
     * @return
     */
    public static long Str2Millis(String dateStr) {
        if (dateStr == null || "".equals(dateStr.trim())) {
            return 0;
        }

        try {
            DateTimeFormatter df = DateTimeFormatter.ofPattern("yyyy-MM-dd");
            LocalDate localDate = LocalDate.parse(dateStr, df);
            Instant instant = localDate.atStartOfDay().atZone(ZoneId.systemDefault()).toInstant();
            long lTime = instant.toEpochMilli();
            return lTime;
        } catch (Exception ex) {
            logger.error("Str2Millis error! request dateStr:" + dateStr, ex);
        }
        return 0;
    }


    /**
     * 将给定类型的时间字符串转换为毫秒数
     *
     * @param dateStr
     * @param _dtFormat 日期格式1  yyyy-MM-dd HH:mm:ss
     *                  日期格式2  yyyy-MM-dd
     *                  日期格式3  yyyyMMddHH
     * @return
     */
    public static long StrFormat2Millis(String dateStr, String _dtFormat) {
        if (dateStr == null || "".equals(dateStr.trim())) {
            return 0;
        }

        try {
            DateTimeFormatter df = DateTimeFormatter.ofPattern(_dtFormat);
            LocalDateTime localDateTime = LocalDateTime.parse(dateStr, df);
            Instant instant = localDateTime.atZone(ZoneId.systemDefault()).toInstant();
            long lTime = instant.toEpochMilli();
            return lTime;
        } catch (Exception ex) {
            logger.error("StrFormat2Millis error! request dateStr:" + dateStr + ", _dtFormat:" + _dtFormat, ex);
        }
        return 0;
    }


    /**
     * 将给定类型的时间字符串转换为时间
     *
     * @param dateStr
     * @param _dtFormat 日期格式1  yyyy-MM-dd HH:mm:ss
     *                  日期格式2  yyyy-MM-dd
     *                  日期格式3  yyyyMMddHH
     * @return
     */
    public static Date StrFormat2Date(String dateStr, String _dtFormat) {
        try {
            DateTimeFormatter df = DateTimeFormatter.ofPattern(_dtFormat);
            LocalDateTime ldt = LocalDateTime.parse(dateStr, df);

            ZoneId zoneId = ZoneId.systemDefault();
            ZonedDateTime zdt = ldt.atZone(zoneId);
            Date date = Date.from(zdt.toInstant());
            return date;
        } catch (Exception ex) {
            logger.error("StrFormat2Date error! request dateStr:" + dateStr + ", _dtFormat:" + _dtFormat, ex);
        }
        return null;
    }


    /**
     * 将13位时间毫秒数转换为 指定格式的时间字符串串
     *
     * @param millis
     * @param _dtFormat 日期格式1  yyyy-MM-dd HH:mm:ss
     *                  日期格式2  yyyyMMdd
     *                  日期格式3  yyyyMMddHH
     * @return
     */
    public static String Millis2FormatStr(long millis, String _dtFormat) {
        if (millis <= 0) {
            return "";
        }

        try {
            DateTimeFormatter df = DateTimeFormatter.ofPattern(_dtFormat);
            Instant instant = Instant.ofEpochMilli(millis);
            LocalDateTime localDeteTime = LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
            String s = df.format(localDeteTime);
            return s;
        } catch (Exception ex) {
            logger.error("Millis2FormatStr error! request millis:" + millis + ", _dtFormat:" + _dtFormat, ex);
        }
        return "";
    }


    /***
     * 将指定时间字符串和时间格式，延后几分钟的时间
     * @param dateStr   时间字符串
     * @param _dtFormat 时间格式  yyyy-MM-dd HH:mm:ss
     * @param mins      分钟
     * @return
     */
    public static String getDataTimeNextMins(String dateStr, String _dtFormat, int mins) {
        String plusDateTimeStr = "";
        try {
            if (mins == 0) {
                return dateStr;
            }
            DateTimeFormatter df = DateTimeFormatter.ofPattern(_dtFormat);
            LocalDateTime ldt = LocalDateTime.parse(dateStr, df);
            LocalDateTime date = ldt.plusMinutes(mins);
            plusDateTimeStr = date.format(df);
        } catch (Exception e) {
            return plusDateTimeStr;
        }
        return plusDateTimeStr;
    }

    /***
     * 将指定时间字符串和时间格式，减少几分钟的时间
     * @param dateStr   时间字符串
     * @param _dtFormat 时间格式  yyyy-MM-dd HH:mm:ss
     * @param mins      分钟
     * @return
     */
    public static String getDataTimeMinusMins(String dateStr, String _dtFormat, int mins) {
        String plusDateTimeStr = "";
        try {
            if (mins == 0) {
                return dateStr;
            }
            DateTimeFormatter df = DateTimeFormatter.ofPattern(_dtFormat);
            LocalDateTime ldt = LocalDateTime.parse(dateStr, df);
            LocalDateTime date = ldt.minusMinutes(mins);
            plusDateTimeStr = date.format(df);
        } catch (Exception e) {
            return plusDateTimeStr;
        }
        return plusDateTimeStr;
    }


    /***
     * 将指定时间字符串和时间格式，延后几小时的时间
     * @param dateStr   时间字符串
     * @param _dtFormat 时间格式 yyyy-MM-dd HH:mm:ss
     * @param hour      分钟
     * @return
     */
    public static String getDataTimeNextHour(String dateStr, String _dtFormat, int hour) {
        String plusDateTimeStr = "";
        try {
            if (hour == 0) {
                return dateStr;
            }
            DateTimeFormatter df = DateTimeFormatter.ofPattern(_dtFormat);
            LocalDateTime ldt = LocalDateTime.parse(dateStr, df);
            LocalDateTime date = ldt.plusHours(hour);
            plusDateTimeStr = date.format(df);
        } catch (Exception e) {
            return plusDateTimeStr;
        }
        return plusDateTimeStr;
    }

    /***
     * 将指定时间字符串和时间格式，前移几小时的时间
     * @param dateStr   时间字符串
     * @param _dtFormat 时间格式 yyyy-MM-dd HH:mm:ss
     * @param hour      分钟
     * @return
     */
    public static String getDataTimeMinusHour(String dateStr, String _dtFormat, int hour) {
        String plusDateTimeStr = "";
        try {
            if (hour == 0) {
                return dateStr;
            }
            DateTimeFormatter df = DateTimeFormatter.ofPattern(_dtFormat);
            LocalDateTime ldt = LocalDateTime.parse(dateStr, df);
            LocalDateTime date = ldt.minusHours(hour);
            plusDateTimeStr = date.format(df);
        } catch (Exception e) {
            return plusDateTimeStr;
        }
        return plusDateTimeStr;
    }


    /***
     * 将指定时间字符串和时间格式，延后几天的时间
     * @param dateStr   时间字符串
     * @param _dtFormat 时间格式  yyyy-MM-dd
     * @param days      天数
     * @return
     */
    public static String getDataNextDay(String dateStr, String _dtFormat, int days) {
        String plusDateTimeStr = "";
        try {
            if (days == 0) {
                return dateStr;
            }
            DateTimeFormatter df = DateTimeFormatter.ofPattern(_dtFormat);
            LocalDate ldt = LocalDate.parse(dateStr, df);
            LocalDate date = ldt.plusDays(days);
            plusDateTimeStr = date.format(df);
        } catch (Exception e) {
            return plusDateTimeStr;
        }
        return plusDateTimeStr;
    }

    /***
     * 将指定时间字符串和时间格式，前移几天的时间
     * @param dateStr   时间字符串
     * @param _dtFormat 时间格式  yyyy-MM-dd
     * @param days      天数
     * @return
     */
    public static String getDataMinusDay(String dateStr, String _dtFormat, int days) {
        String plusDateTimeStr = "";
        try {
            if (days == 0) {
                return dateStr;
            }
            DateTimeFormatter df = DateTimeFormatter.ofPattern(_dtFormat);
            LocalDate ldt = LocalDate.parse(dateStr, df);
            LocalDate date = ldt.minusDays(days);
            plusDateTimeStr = date.format(df);
        } catch (Exception e) {
            return plusDateTimeStr;
        }
        return plusDateTimeStr;
    }


    /**
     * 获取当前时间，延后几分钟的时间
     *
     * @param minutes 分钟
     * @return
     */
    public static String getNowDataTimeNextMins(int minutes) {
        String plusDateTimeStr = "";
        try {
            LocalDateTime date = LocalDateTime.now().plusMinutes(minutes);
            DateTimeFormatter f = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            plusDateTimeStr = date.format(f);
        } catch (Exception ex) {
            logger.error("getNowDataTimeNextHour error! request minutes:" + minutes, ex);
        }
        return plusDateTimeStr;
    }

    /**
     * 获取当前时间，前移几分钟的时间
     *
     * @param minutes 分钟
     * @return
     */
    public static String getNowDataTimeMinusMins(int minutes) {
        String plusDateTimeStr = "";
        try {
            LocalDateTime date = LocalDateTime.now().minusMinutes(minutes);
            DateTimeFormatter f = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            plusDateTimeStr = date.format(f);
        } catch (Exception ex) {
            logger.error("getNowDataTimeNextHour error! request minutes:" + minutes, ex);
        }
        return plusDateTimeStr;
    }


    /**
     * 获取当前时间，延后几小时的时间
     *
     * @param hours 天数
     * @return
     */
    public static String getNowDataTimeNextHour(int hours) {
        String plusDateTimeStr = "";
        try {
            LocalDateTime date = LocalDateTime.now().plusHours(hours);
            DateTimeFormatter f = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            plusDateTimeStr = date.format(f);
        } catch (Exception ex) {
            logger.error("getNowDataTimeNextHour error! request hours:" + hours, ex);
        }
        return plusDateTimeStr;
    }

    /**
     * 获取当前时间，前移几小时的时间
     *
     * @param hours 天数
     * @return
     */
    public static String getNowDataTimeMinusHour(int hours) {
        String plusDateTimeStr = "";
        try {
            LocalDateTime date = LocalDateTime.now().minusHours(hours);
            DateTimeFormatter f = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            plusDateTimeStr = date.format(f);
        } catch (Exception ex) {
            logger.error("getNowDataTimeNextHour error! request hours:" + hours, ex);
        }
        return plusDateTimeStr;
    }


    /**
     * 获取当前时间，延后几天的时间
     *
     * @param days 天数
     * @return
     */
    public static String getNowDataTimeNextDay(int days) {
        String plusDateTimeStr = "";
        try {
            LocalDateTime date = LocalDateTime.now().plusDays(days);
            DateTimeFormatter f = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            plusDateTimeStr = date.format(f);
        } catch (Exception ex) {
            logger.error("getNowDataTimeNextDay error! request days:" + days, ex);
        }
        return plusDateTimeStr;
    }

    /**
     * 获取当前时间，前移几天的时间
     *
     * @param days 天数
     * @return
     */
    public static String getNowDataTimeMinusDay(int days) {
        String plusDateTimeStr = "";
        try {
            LocalDateTime date = LocalDateTime.now().minusDays(days);
            DateTimeFormatter f = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            plusDateTimeStr = date.format(f);
        } catch (Exception ex) {
            logger.error("getNowDataTimeNextDay error! request days:" + days, ex);
        }
        return plusDateTimeStr;
    }


    /**
     * 获取当前时间，延后几个月时间
     *
     * @param month 月
     * @return
     */
    public static String getNowDataTimeNextMonth(int month) {
        String plusDateTimeStr = "";
        try {
            LocalDateTime date = LocalDateTime.now().plusMonths(month);
            DateTimeFormatter f = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            plusDateTimeStr = date.format(f);
        } catch (Exception ex) {
            logger.error("getNowDataTimeNextMonth error! request month:" + month, ex);
        }
        return plusDateTimeStr;
    }

    /**
     * 获取当前时间，前移几个月时间
     *
     * @param month 月
     * @return
     */
    public static String getNowDataTimeMinuxMonth(int month) {
        String plusDateTimeStr = "";
        try {
            LocalDateTime date = LocalDateTime.now().minusMonths(month);
            DateTimeFormatter f = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            plusDateTimeStr = date.format(f);
        } catch (Exception ex) {
            logger.error("getNowDataTimeNextMonth error! request month:" + month, ex);
        }
        return plusDateTimeStr;
    }


    /**
     * 获取当前时间，延后几个年时间
     *
     * @param years 年
     * @return
     */
    public static String getNowDataTimeNextYears(int years) {
        String plusDateTimeStr = "";
        try {
            LocalDateTime date = LocalDateTime.now().plusYears(years);
            DateTimeFormatter f = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            plusDateTimeStr = date.format(f);
        } catch (Exception ex) {
            logger.error("getNowDataTimeNextYears error! request years:" + years, ex);
        }
        return plusDateTimeStr;
    }

    /**
     * 获取当前时间，前移几个年时间
     *
     * @param years 年
     * @return
     */
    public static String getNowDataTimeMinusYears(int years) {
        String plusDateTimeStr = "";
        try {
            LocalDateTime date = LocalDateTime.now().minusYears(years);
            DateTimeFormatter f = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            plusDateTimeStr = date.format(f);
        } catch (Exception ex) {
            logger.error("getNowDataTimeNextYears error! request years:" + years, ex);
        }
        return plusDateTimeStr;
    }


    /**
     * 将时间字符串yyyy-MM-dd HH:mm:ss, 转换为yyyy-MM-dd HH:mm:00
     *
     * @param datastr
     * @return
     */
    public static String DateTimeStr2YMDHM0(String datastr) {
        if (null == datastr || datastr.trim().length() == 0) {
            return datastr;
        }

        SimpleDateFormat format = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        String mydate1 = "";
        try {
            Date date1 = format.parse(datastr);

            SimpleDateFormat datetimeFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm");
            mydate1 = datetimeFormat.format(date1);
            mydate1 += ":00";
        } catch (Exception e) {
        }
        return mydate1;
    }


    /**
     * 将短时间格式字符串转换为时间 yyyy-MM-dd
     *
     * @param strDate
     * @return
     */
    public static Date strToDate(String strDate) {
        try {
            DateTimeFormatter df = DateTimeFormatter.ofPattern("yyyy-MM-dd");
            LocalDateTime ldt = LocalDateTime.parse(strDate, df);

            ZoneId zoneId = ZoneId.systemDefault();
            ZonedDateTime zdt = ldt.atZone(zoneId);
            Date date = Date.from(zdt.toInstant());
            return date;
        } catch (Exception ex) {
            ex.printStackTrace();
        }
        return null;
    }


    /**
     * 按照日前模式和本地化转化日期为字符串
     *
     * @param pattern
     * @param locale
     * @param date
     */
    public static String getDateString(String pattern, Locale locale, Date date) {
        try {
            SimpleDateFormat df = new SimpleDateFormat(pattern, locale);

            return df.format(date);
        } catch (Exception ex) {
            ex.printStackTrace();
            return null;
        }
    }

    /**
     * 将时间秒转换为时分秒(HH时mm分ss秒)
     *
     * @param time
     * @return 1. 30秒
     * 2. 2分40秒
     * 3. 4小时50分5秒
     */
    public static String secondToHMSTime(int time) {
        String timeStr = null;
        int hour = 0;
        int minute = 0;
        int second = 0;
        if (time <= 0) {
            return "0分0秒";
        } else {
            minute = time / 60;
            if (minute < 60) {
                second = time % 60;
                timeStr = minute + "分" + unitFormat(second) + "秒";
            } else {
                hour = minute / 60;
                if (hour > 99999) {
                    return "99999时59分59秒";
                }
                minute = minute % 60;
                second = time - hour * 3600 - minute * 60;
                timeStr = hour + "时" + unitFormat(minute) + "分" + unitFormat(second) + "秒";
            }
        }
        return timeStr;
    }


    private static String unitFormat(int i) {
        String retStr = null;
        if (i >= 0 && i < 10) {
            retStr = "0" + Integer.toString(i);
        } else {
            retStr = "" + i;
        }
        return retStr;
    }


    /**
     * 将毫秒值转换为时分秒(HH时mm分ss秒)
     *
     * @param mtime
     * @return 1. 30秒
     * 2. 2分40秒
     * 3. 4小时50分5秒
     */
    public static String Millis2HMSTime(long mtime) {
        long ltime = mtime / 1000;
        int time = Integer.parseInt(ltime + "");

        String timeStr = null;
        int hour = 0;
        int minute = 0;
        int second = 0;
        if (time <= 0) {
            return "0分0秒";
        } else {
            minute = time / 60;
            if (minute < 60) {
                second = time % 60;
                if (minute == 0) {
                    timeStr = unitFormat(second) + "秒";
                } else {
                    timeStr = minute + "分" + unitFormat(second) + "秒";
                }
            } else {
                hour = minute / 60;
                if (hour > 99999) {
                    return "99999时59分59秒";
                }
                minute = minute % 60;
                second = time - hour * 3600 - minute * 60;
                timeStr = hour + "时" + unitFormat(minute) + "分" + unitFormat(second) + "秒";
            }
        }
        return timeStr;
    }

    /*
     * 将毫秒值转换为时分秒(D天HH小时mm分钟)
     * 将 毫秒转化   天  小时  分钟
     * @param ms 毫秒数
     */
    public static String Millis2DHMTime(Long ms) {
        Integer ss = 1000;
        Integer mi = ss * 60;
        Integer hh = mi * 60;
        Integer dd = hh * 24;

        Long day = ms / dd;
        Long hour = (ms - day * dd) / hh;
        Long minute = (ms - day * dd - hour * hh) / mi;
        Long second = (ms - day * dd - hour * hh - minute * mi) / ss;

        StringBuilder sb = new StringBuilder();
        if (day > 0) {
            sb.append(day + "天");
        }
        if (hour > 0) {
            sb.append(hour + "小时");
        }
        if (minute > 0) {
            sb.append(minute + "分钟");
        }
        if (second > 0) {
            sb.append(second + "秒");
        }
        return sb.toString();
    }


    /*
     * 将秒值转换为时分秒(D天HH小时mm分钟)
     * 将 毫秒转化   天  小时  分钟
     * @param ms 秒数
     */
    public static String secondMillis2DHMTime(Long s) {
        Integer ss = 1;
        Integer mi = ss * 60;
        Integer hh = mi * 60;
        Integer dd = hh * 24;

        Long day = s / dd;
        Long hour = (s - day * dd) / hh;
        Long minute = (s - day * dd - hour * hh) / mi;
        Long second = (s - day * dd - hour * hh - minute * mi) / ss;

        StringBuilder sb = new StringBuilder();
        if (day > 0) {
            sb.append(day + "天");
        }
        if (hour > 0) {
            sb.append(hour + "小时");
        }
        if (minute > 0) {
            sb.append(minute + "分钟");
        }
        if (second > 0) {
            sb.append(second + "秒");
        }
        return sb.toString();
    }


    /**
     * 把list字符串，拆分成多个批次
     *
     * @param list      集合
     * @param batchSize 批次大小
     * @return Map<Integer ,   List   <   Long>>
     */
    public static Map<Integer, List<String>> ListStrSplit2BatchList(List<String> list, int batchSize) {
        Map<Integer, List<String>> itemMap = new HashMap<>();
        itemMap.put(1, new ArrayList<String>());
        for (String e : list) {
            List<String> batchList = itemMap.get(itemMap.size());
            if (batchList.size() == batchSize) {//当list满足批次数量，新建一个list存放后面的数据
                batchList = new ArrayList<String>();
                itemMap.put(itemMap.size() + 1, batchList);
            }
            batchList.add(e);
        }
        return itemMap;
    }


    /**
     * 把list数值，拆分成多个批次
     *
     * @param list      集合
     * @param batchSize 批次大小
     * @return Map<Integer ,   List   <   String>>
     */
    public static Map<Integer, List<Long>> ListNumSplit2BatchList(List<Long> list, int batchSize) {
        Map<Integer, List<Long>> itemMap = new HashMap<>();
        itemMap.put(1, new ArrayList<Long>());
        for (Long e : list) {
            List<Long> batchList = itemMap.get(itemMap.size());
            if (batchList.size() == batchSize) {//当list满足批次数量，新建一个list存放后面的数据
                batchList = new ArrayList<Long>();
                itemMap.put(itemMap.size() + 1, batchList);
            }
            batchList.add(e);
        }
        return itemMap;
    }


    /**
     * 获得当前 [给定日期时间 格式] 的字符串
     *
     * @param _dtFormat 日期格式1  yyyy-MM-dd HH:mm:ss
     *                  日期格式2  yyyy-MM-dd
     * @return 给定日期格式的字符串
     */
    public static String getNowDateTime(String _dtFormat) {
        String currentdatetime = "";
        try {
            Date date = new Date(System.currentTimeMillis());
            SimpleDateFormat dtFormat = new SimpleDateFormat(_dtFormat);
            currentdatetime = dtFormat.format(date);
        } catch (Exception e) {
            e.printStackTrace();
        }
        return currentdatetime;
    }


    /**
     * 获得当前日期时间格式的字符串
     *
     * @param
     * @return 当前日期时间格式的字符串 yyyy-MM-dd HH:mm:ss
     */
    public static String getNewDateTime() {
        return getNowDateTime("yyyy-MM-dd HH:mm:ss");
    }

    /**
     * 将普通字符串转换为指定格式的byte数组
     *
     * @param str     普通字符串
     * @param charset 编码格式 可不传默认为Charset.defaultCharset()
     * @return
     * @throws UnsupportedEncodingException
     */
    public static byte[] str2Arr(String str, String charset) throws UnsupportedEncodingException {
        return str.getBytes(charset);
    }

    /**
     * 将byte数组转换为指定编码格式的普通字符串
     *
     * @param arr     byte数组
     * @param charset 编码格式 可不传默认为Charset.defaultCharset()
     * @return
     * @throws UnsupportedEncodingException
     */
    public static String arr2Str(byte[] arr, String charset) throws UnsupportedEncodingException {
        return new String(arr, charset);
    }


    /**
     * 将ascii转换为普通String
     *
     * @param text
     * @return
     */
    public static String asciiToString(String text) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < text.length(); i++) {
            if (text.charAt(i) == '1' && i < text.length() - 2) {
                int code = Integer.parseInt(text.substring(i, i + 3));
                builder.append((char) code);
                i += 2;
            } else if (i < text.length() - 1) {
                int code = Integer.parseInt(text.substring(i, i + 2));
                builder.append((char) code);
                i += 1;
            }
        }
        return builder.toString();
    }


    /**
     * 将16进制 转换为 byte[]
     *
     * @param hexStr
     * @return
     */
    public static byte[] parseHexStr2Byte(String hexStr) {
        if (hexStr.length() < 1) {
            return null;
        }
        byte[] result = new byte[hexStr.length() / 2];
        for (int i = 0; i < hexStr.length() / 2; i++) {
            int high = Integer.parseInt(hexStr.substring(i * 2, i * 2 + 1), 16);
            int low = Integer.parseInt(hexStr.substring(i * 2 + 1, i * 2 + 2),
                    16);
            result[i] = (byte) (high * 16 + low);
        }
        return result;
    }
    //00   [53-08)
    //15   [08-23)
    //30   [23-38)
    //45   [38-53)
//    public static void main(String[] args) {
//
//        roundFifteen("20221027160500");
//        roundFifteen("20221027155900");
//        roundFifteen("20221027160900");
//        roundFifteen("20221027161700");
//        roundFifteen("20221027162500");
//        roundFifteen("20221027163200");
//        roundFifteen("20221027164000");
//        roundFifteen("20221027165200");
//        roundFifteen("20221027165300");
//        roundFifteen("20221027000000");
//        roundFifteen("20221027150000");
//
//    }


    /**
     * 将当日yyyy-MM-dd 00:00:00类型的字符串转换为毫秒数
     *
     * @return
     */
    public static long NowDateLong2Millis() {
        return StrLong2Millis(getNowDateTime("yyyy-MM-dd HH:mm:00"));
    }

    /**
     * 当日时间加上指定天数的时间毫秒数
     *
     * @param day
     * @return
     */
    public static long DateLong2Millis(int day) {
        LocalDateTime localDateTime = LocalDateTime.of(LocalDate.now().plusDays(day), LocalTime.of(0, 0));
        DateTimeFormatter dtf = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
        System.out.println(localDateTime);
        return StrLong2Millis(dtf.format(localDateTime));
    }

    public static Long roundFifteen(String time) {
        Integer subMin = Integer.valueOf(time.substring(10, 12));
        String subHour = time.substring(8, 10);
        String min = String.valueOf(subMin);

        if ((subMin >= 53 && subMin < 60) || (subMin >= 0 && subMin < 8)) {
            if (subMin >= 53 && subMin < 60) {
                subHour = String.valueOf(Integer.valueOf(subHour) + 1);
            }
            min = "00";
        } else if (subMin >= 8 && subMin < 23) {
            min = "15";
        } else if (subMin >= 23 && subMin < 38) {
            min = "30";
        } else if (subMin >= 38 && subMin < 53) {
            min = "45";
        }
        if (subHour.length() < 2) {
            subHour = "0" + subHour;
        }
        String subTime = time.substring(0, 8);
        time = subTime + subHour + min + "00";
        long timeMillis = ConvertUtil.StrFormat2Millis(time, "yyyyMMddHHmmss");
        return timeMillis;
    }

    public static Long roundFive(String time) {
        Date date = StrFormat2Date(time, "yyyyMMddHHmmss");
        Calendar calendar = Calendar.getInstance();
        calendar.setTime(date);
        int minute = calendar.get(Calendar.MINUTE);
        if (minute < 55) {
            int add = minute % 10 < 5 ? 5 - minute % 10 : 10 - minute % 10;
            calendar.add(Calendar.MINUTE, add);
            calendar.set(Calendar.SECOND, 0);
            calendar.set(Calendar.MILLISECOND, 0);
        } else {
            // 当前时间+1小时
            calendar.set(Calendar.MINUTE, 0);
            calendar.set(Calendar.SECOND, 0);
            calendar.set(Calendar.MILLISECOND, 0);
            calendar.set(Calendar.HOUR_OF_DAY, calendar.get(Calendar.HOUR_OF_DAY) + 1);
        }
        return calendar.getTime().getTime();
    }

    public static String convertInitialUpper(String word) {
        char[] chars = word.toCharArray();
        // 首字母转大写（ASCII编码前移）
        chars[0] -= 32;
        return new String(chars);
    }

}
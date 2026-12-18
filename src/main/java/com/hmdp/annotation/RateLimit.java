package com.hmdp.annotation;

import com.hmdp.enums.LimitType;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 滑动窗口限流注解
 * <p>
 * Redis ZSet 以 UUID 为成员、Redis 时间为分数，清理并统计窗口后仅记录放行请求。
 * <pre>
 * &#064;RateLimit(time = 1, count = 10)          // 1 秒内最多 10 次，默认全局维度
 * &#064;RateLimit(time = 1, count = 10, limitType = LimitType.IP)   // 按 IP 限流
 * </pre>
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface RateLimit {

    /**
     * 限流时间窗口，单位：秒
     */
    int time() default 1;

    /**
     * 窗口内允许的最大请求数
     */
    int count() default 10;

    /**
     * 限流维度
     */
    LimitType limitType() default LimitType.DEFAULT;
}

package com.hmdp.utils;

import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.ISeckillVoucherService;
import lombok.RequiredArgsConstructor;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;

import static com.hmdp.utils.RedisConstants.*;

@Component
@RequiredArgsConstructor
public class OrderReservations {
    private static final String WINDOW = "seckill:window:";
    private static final String OWNERS = "seckill:owners:";
    private static final String PENDING = "seckill:pending";
    private static final DefaultRedisScript<Long> RESERVE = script("seckill.lua");
    private static final DefaultRedisScript<Long> RELEASE = script("restore.lua");

    private final StringRedisTemplate redis;
    private final ISeckillVoucherService vouchers;

    private static DefaultRedisScript<Long> script(String path) {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource(path));
        script.setResultType(Long.class);
        return script;
    }

    public void initialize(SeckillVoucher voucher) {
        saveWindow(voucher);
        redis.opsForValue().setIfAbsent(SECKILL_STOCK_KEY + voucher.getVoucherId(), voucher.getStock().toString());
    }

    private void saveWindow(SeckillVoucher voucher) {
        ZoneId zone = ZoneId.systemDefault();
        redis.opsForHash().putAll(WINDOW + voucher.getVoucherId(), Map.of(
                "begin", Long.toString(voucher.getBeginTime().atZone(zone).toInstant().toEpochMilli()),
                "end", Long.toString(voucher.getEndTime().atZone(zone).toInstant().toEpochMilli())));
    }

    public long reserve(VoucherOrder order) {
        Long id = order.getVoucherId();
        List<String> keys = List.of(SECKILL_STOCK_KEY + id, SECKILL_ORDER_KEY + id,
                WINDOW + id, OWNERS + id, PENDING);
        long result = executeReservation(order, keys);
        if (result == -2) {
            // 旧券只补时间，绝不覆盖在途库存。
            SeckillVoucher voucher = vouchers.getById(id);
            if (voucher == null || voucher.getBeginTime() == null || voucher.getEndTime() == null) {
                return -1;
            }
            saveWindow(voucher);
            result = executeReservation(order, keys);
        }
        return result;
    }

    private long executeReservation(VoucherOrder order, List<String> keys) {
        Long result = redis.execute(RESERVE, keys, order.getVoucherId().toString(),
                order.getUserId().toString(), order.getId().toString());
        if (result == null) {
            throw new IllegalStateException("预扣结果未知");
        }
        return result;
    }

    public void acknowledge(VoucherOrder order) {
        redis.opsForZSet().remove(PENDING, order.getId() + ":" + order.getVoucherId() + ":" + order.getUserId());
    }

    public void release(VoucherOrder order) {
        Long id = order.getVoucherId();
        Long result = redis.execute(RELEASE, List.of(SECKILL_STOCK_KEY + id, SECKILL_ORDER_KEY + id, OWNERS + id),
                order.getUserId().toString(), order.getId().toString());
        if (result == null || result < 0) {
            throw new IllegalStateException("库存缺失，保留回补任务");
        }
    }

    // 取出到期记录并推迟下次重试，避免进程中断丢单或单条失败阻塞队列。
    private static final DefaultRedisScript<List> CLAIM = new DefaultRedisScript<>("""
            local clock = redis.call('TIME')
            local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
            local events = redis.call('ZRANGEBYSCORE', KEYS[1], 0, now, 'LIMIT', 0, 100)
            for _, event in ipairs(events) do
                redis.call('ZADD', KEYS[1], now + 30000, event)
            end
            return events
            """, List.class);

    public List<String> claimOverdue() {
        return redis.execute(CLAIM, List.of(PENDING));
    }
}

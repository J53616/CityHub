package com.hmdp.job;

import com.hmdp.entity.SeckillVoucher;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/** 记录库存差异，在途订单也会导致暂时不一致。 */
@Slf4j
@Component
@RequiredArgsConstructor
public class StockReconcileTask {

    private final ISeckillVoucherService seckillVoucherService;
    private final IVoucherOrderService voucherOrderService;
    private final StringRedisTemplate stringRedisTemplate;

    /** 订单状态常量：已取消（不占用库存） */
    private static final int STATUS_CANCELED = 4;

    /**
     * 每 10 分钟执行一次
     */
    @Scheduled(fixedDelay = 600_000, initialDelay = 60_000)
    public void reconcile() {
        List<SeckillVoucher> vouchers = seckillVoucherService.list();
        if (vouchers.isEmpty()) {
            return;
        }
        for (SeckillVoucher voucher : vouchers) {
            try {
                reconcileOne(voucher);
            } catch (Exception e) {
                log.error("对账失败，voucherId: {}", voucher.getVoucherId(), e);
            }
        }
    }

    private void reconcileOne(SeckillVoucher voucher) {
        Long voucherId = voucher.getVoucherId();
        Integer dbStock = voucher.getStock();

        // 1.Redis 权威数据：库存 + 已下单用户集合
        String stockStr = stringRedisTemplate.opsForValue()
                .get(RedisConstants.SECKILL_STOCK_KEY + voucherId);
        if (stockStr == null) {
            // Redis 无此券库存（未预热 / 已过期清理），跳过
            return;
        }
        long redisStock = Long.parseLong(stockStr);
        Long redisOrderCount = stringRedisTemplate.opsForSet()
                .size(RedisConstants.SECKILL_ORDER_KEY + voucherId);
        long redisOrder = redisOrderCount == null ? 0L : redisOrderCount;

        // 2.DB 数据：有效订单数（未取消的订单才占用库存）
        long dbValidOrders = voucherOrderService.query()
                .eq("voucher_id", voucherId)
                .ne("status", STATUS_CANCELED)
                .count();

        // 3.差异判断
        boolean stockDiff = dbStock != null && dbStock != redisStock;
        boolean orderDiff = redisOrder != dbValidOrders;
        if (!stockDiff && !orderDiff) {
            return;
        }

        log.warn("库存待复核（含在途订单）voucherId={}, DB库存={}, Redis库存={}, Redis订单={}, DB订单={}",
                voucherId, dbStock, redisStock, redisOrder, dbValidOrders);
    }
}

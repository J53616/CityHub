package com.hmdp.job;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/** 独立扫描数据库，兜底延迟关单消息。 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderTimeoutTask {

    private static final int STATUS_UNPAID = 1;
    private static final int BATCH_SIZE = 100;

    private final IVoucherOrderService voucherOrderService;

    @Scheduled(fixedDelay = 30_000, initialDelay = 15_000)
    public void closeTimeoutOrders() {
        // 1.查出超时未支付订单（仅未支付状态，limit 控制批次大小）
        List<VoucherOrder> orders = voucherOrderService.query()
                .eq("status", STATUS_UNPAID)
                .apply("create_time <= CURRENT_TIMESTAMP - INTERVAL 1 MINUTE")
                .orderByAsc("create_time")
                .last("limit " + BATCH_SIZE)
                .list();
        if (orders.isEmpty()) {
            return;
        }
        log.info("定时关单兜底：扫描到 {} 笔超时未支付订单", orders.size());
        int closed = 0;
        for (VoucherOrder order : orders) {
            try {
                if (voucherOrderService.closeTimeoutOrder(order)) {
                    closed++;
                }
            } catch (Exception e) {
                log.error("关单失败，orderId: {}", order.getId(), e);
            }
        }
        log.info("定时关单兜底完成：成功关闭 {} / {} 笔", closed, orders.size());
    }
}

package com.hmdp.job;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.OrderReservations;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderRecoveryTask {
    private final OrderReservations reservations;
    private final IVoucherOrderService orders;
    private final VoucherOrderMapper mapper;

    @Scheduled(fixedDelay = 5000)
    public void recoverOrders() {
        for (String event : reservations.claimOverdue()) {
            try {
                String[] fields = event.split(":");
                orders.persistOrder(new VoucherOrder().setId(Long.valueOf(fields[0]))
                        .setVoucherId(Long.valueOf(fields[1])).setUserId(Long.valueOf(fields[2])));
            } catch (RuntimeException ex) {
                log.error("补单失败，保留记录 {}", event, ex);
            }
        }
    }

    private long releaseCursor;

    @Scheduled(fixedDelay = 5000)
    public void recoverReleases() {
        // 每轮向后翻页，避免异常券长期占据首批名额。
        var batch = mapper.pendingReleases(releaseCursor);
        if (batch.isEmpty()) {
            releaseCursor = 0;
            return;
        }
        for (VoucherOrder order : batch) {
            releaseCursor = order.getId();
            try {
                reservations.release(order);
                mapper.markReleased(order.getId());
            } catch (RuntimeException ex) {
                log.error("回补待重试，orderId={}", order.getId(), ex);
            }
        }
    }
}

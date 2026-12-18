package com.hmdp.service.impl;

import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.PayCallbackDTO;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Service
@RequiredArgsConstructor
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {
    private static final int STATUS_UNPAID = 1;
    private static final int STATUS_PAID = 2;
    private static final int STATUS_CANCELED = 4;
    private final ISeckillVoucherService seckillVoucherService;
    private final RocketMQTemplate rocketMQTemplate;
    private final RedisIdWorker redisIdWorker;
    private final OrderReservations reservations;

    @Override
    public Result seckillVoucher(Long voucherId) {
        VoucherOrder order = new VoucherOrder().setId(redisIdWorker.nextId("order"))
                .setUserId(UserHolder.getUser().getId()).setVoucherId(voucherId);
        long result = reservations.reserve(order);
        if (result != 0) {
            return Result.fail(switch ((int) result) {
                case 1 -> "库存不足";
                case 2 -> "不能重复下单";
                case 3 -> "秒杀尚未开始";
                case 4 -> "秒杀已结束";
                default -> "秒杀不存在或未就绪";
            });
        }
        // Redis 已原子记录订单。发送结果不确定时由恢复任务按原订单号补写。
        send("seckill-order-topic:seckill", JSONUtil.toJsonStr(order), 0, order.getId());
        send("seckill-order-close-topic:close", order.getId().toString(), 5, order.getId());
        return Result.ok(order.getId());
    }

    private void send(String topic, String payload, int delay, Long orderId) {
        try {
            var result = rocketMQTemplate.syncSend(topic, MessageBuilder.withPayload(payload).build(), 3000, delay);
            if (result == null || result.getSendStatus() != SendStatus.SEND_OK) {
                log.warn("消息待确认，topic={}, orderId={}, result={}", topic, orderId, result);
            }
        } catch (Exception e) {
            log.warn("发送异常，后台任务将兜底，topic={}, orderId={}", topic, orderId, e);
        }
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void persistOrder(VoucherOrder order) {
        try {
            if (!save(order)) {
                throw new IllegalStateException("订单插入失败");
            }
        } catch (DuplicateKeyException duplicate) {
            VoucherOrder existing = getById(order.getId());
            if (existing == null || !existing.getUserId().equals(order.getUserId())
                    || !existing.getVoucherId().equals(order.getVoucherId())) {
                throw duplicate;
            }
            AfterCommit.run(() -> reservations.acknowledge(order));
            return;
        }

        boolean deducted = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", order.getVoucherId())
                .gt("stock", 0)
                .update();
        if (!deducted) {
            throw new IllegalStateException("数据库库存扣减失败，订单号 " + order.getId());
        }
        AfterCommit.run(() -> reservations.acknowledge(order));
    }

    @Override
    @Transactional
    public Result payCallback(PayCallbackDTO dto) {
        Long orderId = dto.getOrderId();
        // 1.乐观锁：只有状态为"未支付"才流转为"已支付"
        boolean updated = update()
                .set("status", STATUS_PAID)
                .set("pay_type", 1)
                .setSql("pay_time = CURRENT_TIMESTAMP")
                .eq("id", orderId)
                .eq("status", STATUS_UNPAID)
                .update();
        if (updated) {
            log.info("支付回调成功，orderId: {}", orderId);
            return Result.ok("支付成功");
        }
        // 2.影响 0 行：订单可能已被关单，或本就不存在
        VoucherOrder order = getById(orderId);
        if (order == null) {
            return Result.fail("订单不存在");
        }
        if (order.getStatus() == STATUS_CANCELED) {
            log.warn("已取消订单收到模拟支付回调，orderId={}", orderId);
            return Result.fail("订单已取消");
        }
        // 2.2 已是已支付等终态，重复回调
        return Result.fail("订单状态已变更，忽略重复回调");
    }

    @Override
    @Transactional
    public boolean closeTimeoutOrder(Long orderId) {
        VoucherOrder order = getById(orderId);
        return order != null && closeTimeoutOrder(order);
    }

    @Override
    @Transactional
    public boolean closeTimeoutOrder(VoucherOrder order) {
        boolean closed = update().set("status", STATUS_CANCELED)
                .set("release_pending", 1)
                .eq("id", order.getId()).eq("status", STATUS_UNPAID)
                .apply("create_time <= CURRENT_TIMESTAMP - INTERVAL 1 MINUTE")
                .update();
        if (!closed) {
            return false;
        }
        if (!seckillVoucherService.update().setSql("stock = stock + 1")
                .eq("voucher_id", order.getVoucherId()).update()) {
            throw new IllegalStateException("库存回补失败");
        }
        // DB 已持久化回补标记。提交后立即尝试，后台再次幂等确认并清理标记。
        AfterCommit.run(() -> {
            try {
                reservations.release(order);
            } catch (RuntimeException ex) {
                log.warn("等待重试库存回补，orderId={}", order.getId(), ex);
            }
        });
        return true;
    }
}

package com.hmdp;

import com.hmdp.aspect.RateLimitAspect;
import com.hmdp.dto.Result;
import com.hmdp.dto.PayCallbackDTO;
import com.hmdp.dto.UserDTO;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;
import com.hmdp.config.MvcConfig;
import com.hmdp.config.WebExceptionAdvice;
import com.hmdp.controller.ShopController;
import com.hmdp.controller.UserController;
import com.hmdp.controller.VoucherOrderController;
import com.hmdp.controller.VoucherController;
import com.hmdp.service.impl.VoucherServiceImpl;
import com.hmdp.service.IShopService;
import com.hmdp.service.IUserService;
import com.hmdp.service.IUserInfoService;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.Shop;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.job.OrderRecoveryTask;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.impl.SeckillVoucherServiceImpl;
import com.hmdp.service.impl.VoucherOrderServiceImpl;
import com.hmdp.utils.*;
import org.apache.rocketmq.spring.autoconfigure.RocketMQAutoConfiguration;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

// Run only against disposable MySQL (hmdp.sql) and Redis instances.
@EnabledIfSystemProperty(named = "cityhub.isolated", matches = "true")
@AutoConfigureMockMvc
@SpringBootTest(classes = OrderConsistencyTest.Config.class,
        properties = {"cityhub.admin-ids=100","spring.datasource.url=jdbc:mysql://127.0.0.1:33369/cityhub_test?useSSL=false&allowPublicKeyRetrieval=true",
                "spring.datasource.username=root", "spring.datasource.password=",
                "spring.data.redis.host=127.0.0.1", "spring.data.redis.port=36389", "spring.data.redis.password="})
class OrderConsistencyTest {
    @Configuration
    @EnableAutoConfiguration(exclude = RocketMQAutoConfiguration.class)
    @MapperScan("com.hmdp.mapper")
    @Import({MvcConfig.class, ShopController.class, VoucherOrderController.class, UserController.class,
            WebExceptionAdvice.class, RateLimitAspect.class, VoucherOrderServiceImpl.class, SeckillVoucherServiceImpl.class, OrderReservations.class,
            VoucherController.class, VoucherServiceImpl.class,
            RedisIdWorker.class, CacheClient.class, OrderRecoveryTask.class})
    static class Config {}

    @MockBean IShopService shops;
    @MockBean IUserService users;
    @MockBean IUserInfoService profiles;
    @Autowired MockMvc mvc;
    @MockBean RocketMQTemplate mq;
    @Autowired JdbcTemplate db;
    @Autowired StringRedisTemplate redis;
    @Autowired OrderReservations reservations;
    @Autowired IVoucherOrderService orders;
    @Autowired OrderRecoveryTask recovery;
    @Autowired CacheClient cache;

    @Test
    void stockEndpointReadsCurrentRedisValue() throws Exception {
        long id = System.nanoTime();
        String key = RedisConstants.SECKILL_STOCK_KEY + id;
        String url = "/voucher/seckill/stock/" + id;
        try {
            mvc.perform(get(url)).andExpect(status().isOk()).andExpect(jsonPath("$.data").value(-1));
            redis.opsForValue().set(key, "1");
            mvc.perform(get(url)).andExpect(jsonPath("$.data").value(1));
            redis.opsForValue().set(key, "0");
            mvc.perform(get(url)).andExpect(jsonPath("$.data").value(0));
        } finally {
            redis.delete(key);
        }
    }

    @Test
    void missingMessageDuplicateRollbackAndLateRelease() {
        long id = System.currentTimeMillis();
        long orderId = id * 100000;
        VoucherOrder first = new VoucherOrder().setId(orderId).setVoucherId(id).setUserId(42L);
        VoucherOrder second = new VoucherOrder().setId(orderId + 1).setVoucherId(id).setUserId(42L);
        String stock = "seckill:stock:" + id;
        String event = orderId + ":" + id + ":42";
        db.update("INSERT INTO tb_seckill_voucher(voucher_id,stock,begin_time,end_time) VALUES (?,0,NOW(),NOW()+INTERVAL 1 HOUR)", id);
        SeckillVoucher voucher = new SeckillVoucher().setVoucherId(id).setStock(2)
                .setBeginTime(LocalDateTime.now().plusMinutes(1)).setEndTime(LocalDateTime.now().plusHours(1));
        reservations.initialize(voucher);
        assertEquals(3, reservations.reserve(first));
        voucher.setBeginTime(LocalDateTime.now().minusHours(1)).setEndTime(LocalDateTime.now().minusMinutes(1));
        reservations.initialize(voucher);
        assertEquals(4, reservations.reserve(first));
        reservations.initialize(voucher.setEndTime(LocalDateTime.now().plusHours(1)));
        assertEquals(0, reservations.reserve(first));
        assertEquals(2, reservations.reserve(second));
        assertThrows(IllegalStateException.class, () -> orders.persistOrder(first));
        assertNull(orders.getById(orderId));
        db.update("UPDATE tb_seckill_voucher SET stock=2 WHERE voucher_id=?", id);
        redis.opsForZSet().add("seckill:pending", event, 0);
        recovery.recoverOrders();
        assertNotNull(orders.getById(orderId));
        assertNull(redis.opsForZSet().score("seckill:pending", event));
        orders.persistOrder(first);
        assertThrows(DuplicateKeyException.class, () -> orders.persistOrder(second));
        assertEquals(1, db.queryForObject("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?", Integer.class, id));
        assertFalse(orders.closeTimeoutOrder(orderId));
        db.update("UPDATE tb_voucher_order SET create_time=NOW()-INTERVAL 2 MINUTE WHERE id=?", orderId);
        assertTrue(orders.closeTimeoutOrder(orderId));
        assertFalse(orders.closeTimeoutOrder(orderId));
        assertEquals("2", redis.opsForValue().get(stock));
        assertEquals(0, reservations.reserve(second));
        orders.persistOrder(second);
        recovery.recoverReleases();
        assertEquals("1", redis.opsForValue().get(stock));
        assertEquals(0, db.queryForObject("SELECT release_pending FROM tb_voucher_order WHERE id=?", Integer.class, orderId));
    }

    @Test
    void uncertainSendKeepsOriginalReservation() {
        long id = System.currentTimeMillis();
        db.update("INSERT INTO tb_seckill_voucher(voucher_id,stock,begin_time,end_time) VALUES (?,1,NOW(),NOW()+INTERVAL 1 HOUR)", id);
        reservations.initialize(new SeckillVoucher().setVoucherId(id).setStock(1)
                .setBeginTime(LocalDateTime.now().minusMinutes(1)).setEndTime(LocalDateTime.now().plusHours(1)));
        UserDTO user = new UserDTO();
        user.setId(45L);
        UserHolder.saveUser(user);
        when(mq.syncSend(anyString(), any(org.springframework.messaging.Message.class), anyLong(), anyInt()))
                .thenThrow(new IllegalStateException("Simulated missing ACK"));
        try {
            Result accepted = orders.seckillVoucher(id);
            assertTrue(accepted.getSuccess());
            Long orderId = (Long) accepted.getData();
            String event = orderId + ":" + id + ":45";
            assertNotNull(redis.opsForZSet().score("seckill:pending", event));
            assertEquals("0", redis.opsForValue().get("seckill:stock:" + id));
            redis.opsForZSet().add("seckill:pending", event, 0);
            recovery.recoverOrders();
            assertEquals(id, orders.getById(orderId).getVoucherId());
            assertNull(redis.opsForZSet().score("seckill:pending", event));
        } finally {
            UserHolder.removeUser();
        }
    }

    @Test
    void paymentAndCloseHaveOneWinner() throws Exception {
        long id = System.currentTimeMillis();
        long orderId = id * 100000;
        db.update("INSERT INTO tb_seckill_voucher(voucher_id,stock,begin_time,end_time) VALUES (?,1,NOW(),NOW()+INTERVAL 1 HOUR)", id);
        reservations.initialize(new SeckillVoucher().setVoucherId(id).setStock(1)
                .setBeginTime(LocalDateTime.now().minusMinutes(1)).setEndTime(LocalDateTime.now().plusHours(1)));
        VoucherOrder order = new VoucherOrder().setId(orderId).setUserId(47L).setVoucherId(id);
        assertEquals(0, reservations.reserve(order));
        orders.persistOrder(order);
        db.update("UPDATE tb_voucher_order SET create_time=NOW()-INTERVAL 2 MINUTE WHERE id=?", orderId);
        PayCallbackDTO payment = new PayCallbackDTO();
        payment.setOrderId(orderId);
        CyclicBarrier start = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> paid = pool.submit(() -> {
                start.await();
                return orders.payCallback(payment).getSuccess();
            });
            Future<Boolean> closed = pool.submit(() -> {
                start.await();
                return orders.closeTimeoutOrder(orderId);
            });
            boolean canceled = closed.get(10, TimeUnit.SECONDS);
            assertNotEquals(canceled, paid.get(10, TimeUnit.SECONDS));
            assertEquals(canceled ? 4 : 2, orders.getById(orderId).getStatus());
            assertEquals(canceled ? "1" : "0", redis.opsForValue().get("seckill:stock:" + id));
            assertEquals(canceled ? 1 : 0, db.queryForObject(
                    "SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?", Integer.class, id));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void securityAndLimits() throws Exception {
        String token = "test-" + System.nanoTime();
        String key = RedisConstants.LOGIN_USER_KEY + token;
        redis.opsForHash().put(key, "id", "41");
        mvc.perform(get("/shop/1")).andExpect(status().isOk());
        mvc.perform(put("/shop")).andExpect(status().isUnauthorized());
        mvc.perform(put("/shop").header("authorization", token)).andExpect(status().isForbidden());
        mvc.perform(get("/user/me").header("authorization", token)).andExpect(status().isOk());
        assertNull(UserHolder.getUser());
        mvc.perform(get("/user/me")).andExpect(status().isUnauthorized());
        String address = "test-" + System.nanoTime();
        for (int i = 0; i < 6; i++) {
            mvc.perform(post("/voucher-order/seckill/999999")
                            .header("authorization", token)
                            .header("X-Forwarded-For", "10.0.0." + i)
                            .with(request -> { request.setRemoteAddr(address); return request; }))
                    .andExpect(i < 5 ? status().isOk() : status().isTooManyRequests());
        }
        mvc.perform(post("/user/logout").header("authorization", token)).andExpect(status().isOk());
        assertFalse(redis.hasKey(key));
    }

    @Test
    void concurrentColdMissLoadsOnce() throws Exception {
        long id = System.nanoTime();
        AtomicInteger loads = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(12);
        try {
            var futures = new ArrayList<Future<Shop>>();
            for (int i = 0; i < 12; i++) {
                futures.add(executor.submit(() -> cache.queryWithLogicalExpireAndPassThrough(
                        RedisConstants.CACHE_SHOP_KEY, id, Shop.class, key -> {
                            loads.incrementAndGet();
                            Shop shop = new Shop();
                            shop.setId(key);
                            return shop;
                        }, 30L, TimeUnit.MINUTES)));
            }
            for (Future<Shop> future : futures) {
                assertEquals(id, future.get(15, TimeUnit.SECONDS).getId());
            }
            assertEquals(1, loads.get());
        } finally {
            executor.shutdownNow();
        }
    }
}

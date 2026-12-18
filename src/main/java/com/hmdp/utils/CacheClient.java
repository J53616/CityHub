package com.hmdp.utils;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import jakarta.annotation.PreDestroy;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import java.util.List;
import java.util.UUID;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.concurrent.*;
import java.util.function.Function;

@Slf4j
@Component
public class CacheClient {
    private final StringRedisTemplate stringRedisTemplate;


    public CacheClient(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }


    public void set(String key, Object value, Long time, TimeUnit unit){
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(value),time,unit);
    }

    /**
     * 逻辑过期缓存：不依赖 Redis 物理 TTL，而是把过期时间存进 value（{@link RedisData}）。
     * 为避免"更新 DB 后删缓存失败、缓存又无物理 TTL"导致旧数据永久驻留，
     * 这里同时设置一个比逻辑过期略长的物理 TTL 作为最终兜底（Cache Aside 兜底）。
     */
    public void setWithLogicalExpire(String key,Object value,Long time,TimeUnit unit){
        //设置逻辑过期
        RedisData redisData = new RedisData();
        redisData.setData(value);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(unit.toSeconds(time)));
        //物理 TTL = 逻辑过期时间 + 60s 余量，保证物理 TTL 永远最后兜底
        stringRedisTemplate.opsForValue().set(
                key,
                JSONUtil.toJsonStr(redisData),
                unit.toSeconds(time) + PHYSICAL_TTL_REMAIN,
                TimeUnit.SECONDS);
    }

    /** 逻辑过期之外追加的物理 TTL 余量（秒），作为删缓存失败的最终兜底 */
    private static final long PHYSICAL_TTL_REMAIN = 60L;

    public <R,ID> R queryWithPassThrough(
            String keyPrefix, ID id, Class<R> type, Function<ID,R> dbFallback,Long time,TimeUnit unit){
        String key=keyPrefix+id;
        //1.尝试从Redis查询商铺缓存
        String json = stringRedisTemplate.opsForValue().get(key);
        //2.判断缓存是否存在
        if(StrUtil.isNotBlank(json)) { //判断字符串既不为null，也不是空字符串(""),且也不是空白字符
            //3.存在，返回商铺信息
            return JSONUtil.toBean(json, type);

        }
        //判断是否为空值
        if(json!=null){
            return null;
        }
        //4.不存在，根据id查询数据库
        R r = dbFallback.apply(id);
        //5.判断数据库中是否存在
        if(r==null){
            //6.不存在，返回错误状态码
            stringRedisTemplate.opsForValue().set(key,"",RedisConstants.CACHE_NULL_TTL,TimeUnit.MINUTES);
            return null;
        }
        //7.存在，写入redis，返回商铺信息
       this.set(key,r,time,unit);

        return r;

    }


    private final ThreadPoolExecutor rebuilds = new ThreadPoolExecutor(
            10, 10, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(100));

    @PreDestroy
    public void shutdown() {
        rebuilds.shutdown();
    }

    private static final DefaultRedisScript<Long> UNLOCK = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                return redis.call('DEL', KEYS[1])
            end
            return 0
            """, Long.class);

    // 更新店铺时同时删除锁与缓存；旧查询即使随后完成也不能覆盖新值。
    private static final DefaultRedisScript<Long> PUBLISH = new DefaultRedisScript<>("""
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
            redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3])
            return 1
            """, Long.class);

    public void invalidateShop(String key) {
        if (!key.startsWith(RedisConstants.CACHE_SHOP_KEY)) {
            throw new IllegalArgumentException("无效店铺缓存键");
        }
        stringRedisTemplate.delete(List.of(key, lockKey(key)));
    }

    private String lockKey(String key) {
        return RedisConstants.LOCK_SHOP_KEY + key;
    }

    public <R, ID> R queryWithLogicalExpire(String prefix, ID id, Class<R> type,
            Function<ID, R> loader, Long time, TimeUnit unit) {
        return query(prefix + id, type, () -> loader.apply(id), unit.toSeconds(time), false);
    }

    public <R, ID> R queryWithLogicalExpireAndPassThrough(String prefix, ID id, Class<R> type,
            Function<ID, R> loader, Long time, TimeUnit unit) {
        return query(prefix + id, type, () -> loader.apply(id), unit.toSeconds(time), true);
    }

    private <R> R query(String key, Class<R> type, java.util.function.Supplier<R> loader,
                        long seconds, boolean loadMissing) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RedisConstants.LOCK_SHOP_TTL);
        String lock = lockKey(key);
        String owner = UUID.randomUUID().toString();
        while (true) {
            String json = stringRedisTemplate.opsForValue().get(key);
            if (json != null && json.isEmpty()) {
                return null;
            }
            if (json != null) {
                RedisData cached = JSONUtil.toBean(json, RedisData.class);
                R data = JSONUtil.toBean((JSONObject) cached.getData(), type);
                if (!cached.getExpireTime().isAfter(LocalDateTime.now()) && acquire(lock, owner)) {
                    try {
                        rebuilds.execute(() -> {
                            try {
                                if (json.equals(stringRedisTemplate.opsForValue().get(key))) {
                                    refresh(key, owner, loader, seconds);
                                }
                            } catch (RuntimeException ex) {
                                log.error("缓存重建失败，key={}", key, ex);
                            } finally {
                                unlock(lock, owner);
                            }
                        });
                    } catch (RejectedExecutionException busy) {
                        unlock(lock, owner);
                    }
                }
                return data;
            }
            if (!loadMissing) {
                return null;
            }
            if (acquire(lock, owner)) {
                try {
                    if (stringRedisTemplate.opsForValue().get(key) == null) {
                        return refresh(key, owner, loader, seconds);
                    }
                } finally {
                    unlock(lock, owner);
                }
                continue;
            }
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("缓存重建超时");
            }
            try {
                Thread.sleep(25);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("等待缓存时被中断", interrupted);
            }
        }
    }

    private boolean acquire(String lock, String owner) {
        return Boolean.TRUE.equals(stringRedisTemplate.opsForValue()
                .setIfAbsent(lock, owner, RedisConstants.LOCK_SHOP_TTL, TimeUnit.SECONDS));
    }

    private void unlock(String lock, String owner) {
        stringRedisTemplate.execute(UNLOCK, List.of(lock), owner);
    }

    private <R> R refresh(String key, String owner, java.util.function.Supplier<R> loader, long seconds) {
        R value = loader.get();
        String json = "";
        long ttl = TimeUnit.MINUTES.toSeconds(RedisConstants.CACHE_NULL_TTL);
        if (value != null) {
            RedisData data = new RedisData();
            data.setData(value);
            data.setExpireTime(LocalDateTime.now().plusSeconds(seconds));
            json = JSONUtil.toJsonStr(data);
            ttl = seconds + PHYSICAL_TTL_REMAIN;
        }
        stringRedisTemplate.execute(PUBLISH, List.of(lockKey(key), key), owner, json, Long.toString(ttl));
        return value;
    }
}

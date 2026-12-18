package com.hmdp.mapper;

import com.hmdp.entity.VoucherOrder;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;
import java.util.List;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;

/**
 * <p>
 *  Mapper 接口
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
public interface VoucherOrderMapper extends BaseMapper<VoucherOrder> {
    @Select("SELECT id, user_id, voucher_id FROM tb_voucher_order WHERE release_pending = 1 AND id > #{afterId} ORDER BY id LIMIT 100")
    List<VoucherOrder> pendingReleases(long afterId);

    @Update("UPDATE tb_voucher_order SET release_pending = 0 WHERE id = #{id} AND status = 4")
    void markReleased(Long id);
}

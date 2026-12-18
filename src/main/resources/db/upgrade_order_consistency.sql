-- Existing databases only. Resolve any rows returned below before applying the ALTER.
SELECT voucher_id, user_id, COUNT(*) AS active_orders
FROM tb_voucher_order WHERE status <> 4
GROUP BY voucher_id, user_id HAVING COUNT(*) > 1;

ALTER TABLE tb_voucher_order
  ADD `active_user_id` bigint unsigned GENERATED ALWAYS AS (IF(`status` = 4, NULL, `user_id`)) STORED,
  ADD `release_pending` tinyint NOT NULL DEFAULT 0,
  ADD UNIQUE INDEX `uk_voucher_active_user` (`voucher_id`, `active_user_id`),
  ADD INDEX `idx_release_pending` (`release_pending`, `id`);

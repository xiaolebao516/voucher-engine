package com.engine.voucher.service;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;

/**
 * 重复下单异常的分类逻辑。
 *
 * 为什么要单独测：主键冲突极难在集成测试里稳定复现（订单 ID 是雪花算法），
 * 但分类错了的后果很实在——把 PRIMARY 冲突也当成「重复下单」返回业务文案，
 * 真正的系统异常就被静默吞掉，线上再也看不到。这里用 MySQL 8 的真实错误文本锁定分类。
 */
class DuplicateOrderClassifierTest {

    @Test
    @DisplayName("业务唯一键 uk_user_voucher 冲突识别为重复下单")
    void businessUniqueKeyIsDuplicateOrder() {
        DuplicateKeyException e = new DuplicateKeyException(
                "### Error updating database.",
                new java.sql.SQLIntegrityConstraintViolationException(
                        "Duplicate entry '999999-1' for key 'tb_voucher_order.uk_user_voucher'"));
        Assertions.assertTrue(VoucherOrderServiceImpl.isDuplicateOrder(e));
    }

    @Test
    @DisplayName("主键冲突不能被当成重复下单，必须原样抛出")
    void primaryKeyConflictIsNotDuplicateOrder() {
        DuplicateKeyException e = new DuplicateKeyException(
                "### Error updating database.",
                new java.sql.SQLIntegrityConstraintViolationException(
                        "Duplicate entry '1' for key 'tb_voucher_order.PRIMARY'"));
        Assertions.assertFalse(VoucherOrderServiceImpl.isDuplicateOrder(e),
                "主键冲突说明订单 ID 或数据异常，不能返回「每人限领一张」把问题掩盖掉");
    }

    @Test
    @DisplayName("其它表或未知唯一键冲突同样不当作重复下单")
    void otherUniqueKeyIsNotDuplicateOrder() {
        DuplicateKeyException e = new DuplicateKeyException(
                "Duplicate entry 'x' for key 'tb_local_message.uk_biz'");
        Assertions.assertFalse(VoucherOrderServiceImpl.isDuplicateOrder(e));
    }

    @Test
    @DisplayName("没有底层错误信息时不误判")
    void nullCauseMessageIsNotDuplicateOrder() {
        DuplicateKeyException e = new DuplicateKeyException("Duplicate key");
        Assertions.assertFalse(VoucherOrderServiceImpl.isDuplicateOrder(e));
    }
}

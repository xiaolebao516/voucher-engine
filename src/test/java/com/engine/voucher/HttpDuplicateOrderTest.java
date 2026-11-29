package com.engine.voucher;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 走真实 HTTP 栈验证「重复下单不再是 500」。
 *
 * 为什么必须测 HTTP 而不是只测 service：修复前的症状是 RuntimeException 穿过
 * TransactionTemplate 后没有任何 @ExceptionHandler 接住，Spring 默认返回 500。
 * service 层断言只能证明不抛异常，只有经过 DispatcherServlet 才能确认状态码。
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "seckill.rate-limit.enabled=false")
class HttpDuplicateOrderTest {

    private static final long VOUCHER = 8600000001L;

    @Autowired TestRestTemplate rest;
    @Autowired JdbcTemplate jdbc;

    @BeforeEach
    void init() {
        jdbc.update("DELETE FROM tb_voucher_order WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher_stock_bucket WHERE voucher_id=?", VOUCHER);
        jdbc.update("DELETE FROM tb_voucher WHERE id=?", VOUCHER);
        jdbc.update("INSERT INTO tb_voucher(id,title,stock,stock_bucket_count,status,begin_time,end_time) "
                + "VALUES (?, 'http-dup-test',100,0,1,'2020-01-01','2099-12-31')", VOUCHER);
    }

    @Test
    @DisplayName("同一用户第二次同步下单：HTTP 200 + 业务文案，不能是 500")
    void duplicateSyncOrderIs200() {
        String url = "/api/voucher/" + VOUCHER + "/seckill-db?userId=8701";

        ResponseEntity<String> first = rest.exchange(url, HttpMethod.POST,
                HttpEntity.EMPTY, String.class);
        Assertions.assertEquals(HttpStatus.OK, first.getStatusCode());
        Assertions.assertTrue(first.getBody().contains("抢券成功"), first.getBody());

        ResponseEntity<String> second = rest.exchange(url, HttpMethod.POST,
                HttpEntity.EMPTY, String.class);
        Assertions.assertEquals(HttpStatus.OK, second.getStatusCode(),
                "重复下单必须是业务响应，不能是 HTTP 500");
        Assertions.assertTrue(second.getBody().contains("每人限领一张"), second.getBody());

        Integer orders = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=? AND user_id=?",
                Integer.class, VOUCHER, 8701L);
        Assertions.assertEquals(1, orders);
        Integer stock = jdbc.queryForObject("SELECT stock FROM tb_voucher WHERE id=?",
                Integer.class, VOUCHER);
        Assertions.assertEquals(99, stock, "重复下单不能重复扣库存");
    }

    @Test
    @DisplayName("库存售罄后同步下单：HTTP 200 + 抢光文案，不能是 500")
    void soldOutSyncOrderIs200() {
        jdbc.update("UPDATE tb_voucher SET stock=0 WHERE id=?", VOUCHER);

        ResponseEntity<String> res = rest.exchange(
                "/api/voucher/" + VOUCHER + "/seckill-db?userId=8702", HttpMethod.POST,
                HttpEntity.EMPTY, String.class);

        Assertions.assertEquals(HttpStatus.OK, res.getStatusCode());
        Assertions.assertTrue(res.getBody().contains("抢光"), res.getBody());
    }
}

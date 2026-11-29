package com.engine.voucher.config;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.script.DefaultRedisScript;

/**
 * Lua 脚本加载方式：必须走 setScriptText，不能走 setLocation。
 *
 * 为什么要锁这一条：两种写法在功能上完全等价，跑任何业务测试都发现不了区别。
 * 差别只在性能——setLocation 的底层是 ResourceScriptSource，每次执行
 * DefaultScriptExecutor.eval 都会在 DefaultRedisScript 的全局 ReentrantLock 里
 * 调一次 isModified() → Resource.lastModified()；fat jar 里资源是 jar:nested: URL，
 * 解析不出 File，只能重新打开嵌套 jar。600 并发下实测该锁 park 4240 次、
 * 累计 105s、单次最长 212ms。
 *
 * 所以这里断言的是「脚本源是可 stat 的静态文本」，而不是「脚本能跑」——
 * 后者由集成测试覆盖，拦不住这个回归。
 */
class LuaScriptsTest {

    @Test
    @DisplayName("加载出来的脚本底层是静态文本，重复取 SHA1 不触发资源 stat")
    void scriptIsBackedByStaticText() throws Exception {
        DefaultRedisScript<Long> script = LuaScripts.loadLong("lua/seckill.lua");

        Assertions.assertEquals(Long.class, script.getResultType());
        String text = script.getScriptAsString();
        Assertions.assertNotNull(text);
        Assertions.assertTrue(text.contains("KEYS[1]"), "脚本正文应已读入内存");

        // 关键断言：底层 ScriptSource 必须是 StaticScriptSource。
        // 换成 setLocation 会变成 ResourceScriptSource，功能测试全绿，只有这里能拦住。
        java.lang.reflect.Field f = DefaultRedisScript.class.getDeclaredField("scriptSource");
        f.setAccessible(true);
        Object source = f.get(script);
        Assertions.assertEquals("org.springframework.scripting.support.StaticScriptSource",
                source.getClass().getName(),
                "脚本必须用 setScriptText 加载，否则每次执行都会在全局锁里 stat 嵌套 jar");

        String sha1 = script.getSha1();
        Assertions.assertTrue(sha1.matches("[0-9a-f]{40}"), "SHA1 应是 40 位十六进制");
        Assertions.assertEquals(sha1, script.getSha1());
    }

    @Test
    @DisplayName("脚本不存在时在启动阶段就失败，而不是拖到第一个请求")
    void missingScriptFailsFast() {
        IllegalStateException e = Assertions.assertThrows(IllegalStateException.class,
                () -> LuaScripts.loadLong("lua/not-exists.lua"));
        Assertions.assertTrue(e.getMessage().contains("lua/not-exists.lua"));
    }
}

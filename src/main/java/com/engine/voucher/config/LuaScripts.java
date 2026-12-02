package com.engine.voucher.config;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Lua 脚本加载器：在类初始化时把脚本文本读进内存，只读一次。
 *
 * <p>为什么不能用 {@code setLocation(new ClassPathResource(...))}：
 * spring-data-redis 的 {@code DefaultScriptExecutor.eval} 每次执行都先调
 * {@code DefaultRedisScript.getSha1()}，而它第一步就是抢一把全局 ReentrantLock，
 * 然后在锁内问 {@code scriptSource.isModified()}。{@code ResourceScriptSource}
 * 的 isModified() 会去 stat 资源；本应用打成 fat jar 后该资源是
 * {@code jar:nested:...} URL，Spring 解析不出 File（抛 FileNotFoundException），
 * 只能退化成 {@code url.openConnection()} 重新打开嵌套 jar。
 *
 * <p>结果是：每个秒杀请求（限流 Lua + 预扣 Lua 两条）都在同一把全局锁里
 * 做一次 jar 打开，Tomcat 工作线程被串行化。实测 600 并发 15.9s 窗口内该锁
 * 阻塞 4987 次、累计 582s、单次最长 332ms；开环 180/s 时为 0 次。
 *
 * <p>改成 {@code setScriptText} 后底层是 {@code StaticScriptSource}，
 * {@code isModified()} 只是一个布尔字段，锁内不再有 I/O，争用随之消失。
 * 脚本内容仍在启动时校验：读不到或为空会立即失败，不会拖到第一个请求。
 */
public final class LuaScripts {

    private LuaScripts() {
    }

    public static DefaultRedisScript<Long> loadLong(String classpathLocation) {
        return new DefaultRedisScript<>(readText(classpathLocation), Long.class);
    }

    @SuppressWarnings("rawtypes")
    public static DefaultRedisScript<List> loadList(String classpathLocation) {
        return new DefaultRedisScript<>(readText(classpathLocation), List.class);
    }

    static String readText(String classpathLocation) {
        try {
            String text = new ClassPathResource(classpathLocation)
                    .getContentAsString(StandardCharsets.UTF_8);
            if (text.isBlank()) {
                throw new IllegalStateException("Lua 脚本内容为空: " + classpathLocation);
            }
            return text;
        } catch (IOException e) {
            throw new IllegalStateException("读取 Lua 脚本失败: " + classpathLocation, e);
        }
    }
}

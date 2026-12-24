package com.stitch80.notification.telegram

import java.time.Duration

private val MIN_INTERVAL_NANOS = Duration.ofSeconds(1).toNanos()

/**
 * Allows one command per user per second, so that repeated commands cannot drive the bot into
 * Telegram's flood control. Remembers the [capacity] most recently seen users.
 */
internal class ReplyThrottle(private val nanoTime: () -> Long, private val capacity: Int = 5_000) {

    private val lastReply = object : LinkedHashMap<Long, Long>(16, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Long, Long>) = size > capacity
    }

    /** Called from the bot library's threads. */
    @Synchronized
    fun allow(userId: Long): Boolean {
        val now = nanoTime()
        val previous = lastReply[userId]
        if (previous != null && now - previous < MIN_INTERVAL_NANOS) return false
        lastReply[userId] = now
        return true
    }
}

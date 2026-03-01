package com.stitch80.notification.user

/**
 * Lifecycle states for notification users.
 *
 * State transitions:
 *   (new)         → PENDING      → APPROVED / REJECTED
 *   APPROVED      → UNSUBSCRIBED (user /stop)
 *   UNSUBSCRIBED  → APPROVED     (user /start, no re-approval needed)
 *   REJECTED      → PENDING      (user /start, requires re-approval)
 *   APPROVED      → REVOKED      (admin /revoke)
 *   REVOKED       → PENDING      (user /start, requires re-approval)
 */
enum class UserStatus {
    PENDING,
    APPROVED,
    REJECTED,
    UNSUBSCRIBED,
    REVOKED
}

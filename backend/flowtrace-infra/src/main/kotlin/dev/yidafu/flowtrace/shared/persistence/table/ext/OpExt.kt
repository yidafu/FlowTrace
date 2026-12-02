package dev.yidafu.flowtrace.shared.persistence.table.ext

import org.jetbrains.exposed.v1.core.Op
import org.jetbrains.exposed.v1.core.and

fun Op<Boolean>.andIf(
    condition: Boolean,
    other: () -> Op<Boolean>,
): Op<Boolean> = if (condition) this and other() else this

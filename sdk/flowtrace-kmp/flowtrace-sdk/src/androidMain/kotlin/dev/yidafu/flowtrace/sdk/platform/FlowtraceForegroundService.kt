package dev.yidafu.flowtrace.sdk.platform

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.Service
import android.content.Context
import android.content.Intent
import android.os.Build
import android.os.IBinder

/**
 * 前台服务（05 §5.3/§8.4）：`foregroundServiceType=location`，常驻通知，core 独占持有。
 * 所有定位引擎适配器（vendor）必须运行在本 FGS 内，禁用 vendor 自带 service/通知。
 */
class FlowtraceForegroundService : Service() {
    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(
        intent: Intent?,
        flags: Int,
        startId: Int,
    ): Int {
        startForeground(NOTIFICATION_ID, buildNotification())
        return START_STICKY
    }

    private fun buildNotification(): Notification {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            nm.createNotificationChannel(
                NotificationChannel(CHANNEL_ID, "FlowTrace 轨迹采集", NotificationManager.IMPORTANCE_LOW),
            )
            return Notification
                .Builder(this, CHANNEL_ID)
                .setContentTitle("轨迹采集中")
                .setContentText("FlowTrace 正在后台采集定位轨迹")
                .setSmallIcon(android.R.drawable.ic_menu_mylocation)
                .setOngoing(true)
                .build()
        }
        @Suppress("DEPRECATION")
        return Notification
            .Builder(this)
            .setContentTitle("轨迹采集中")
            .setContentText("FlowTrace 正在后台采集定位轨迹")
            .setSmallIcon(android.R.drawable.ic_menu_mylocation)
            .setOngoing(true)
            .build()
    }

    companion object {
        const val CHANNEL_ID = "flowtrace"
        const val NOTIFICATION_ID = 1

        fun start(context: Context) {
            val intent = Intent(context, FlowtraceForegroundService::class.java)
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                context.startForegroundService(intent)
            } else {
                context.startService(intent)
            }
        }

        fun stop(context: Context) {
            context.stopService(Intent(context, FlowtraceForegroundService::class.java))
        }
    }
}

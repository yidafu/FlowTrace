package dev.yidafu.flowtrace.sdk.system

import android.Manifest
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.PackageManager
import android.os.BatteryManager
import android.os.Build
import android.os.PowerManager
import androidx.core.content.ContextCompat
import androidx.lifecycle.DefaultLifecycleObserver
import androidx.lifecycle.LifecycleOwner
import androidx.lifecycle.ProcessLifecycleOwner
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow

/**
 * Android 系统探针 actual（05 §5.3）：ConnectivityManager / BatteryManager / Build /
 * ProcessLifecycleOwner / 权限查询。授权撤回在 Android 无运行时广播，由 [refresh] 按需刷新。
 */
class AndroidNetworkMonitor(
    private val context: Context,
) : NetworkMonitor {
    private val connectivityManager =
        context.getSystemService(Context.CONNECTIVITY_SERVICE) as android.net.ConnectivityManager

    override suspend fun isOnline(): Boolean {
        val network = connectivityManager.activeNetwork ?: return false
        val caps = connectivityManager.getNetworkCapabilities(network) ?: return false
        return caps.hasCapability(android.net.NetworkCapabilities.NET_CAPABILITY_INTERNET)
    }

    override suspend fun isUnmetered(): Boolean {
        val network = connectivityManager.activeNetwork ?: return false
        val caps = connectivityManager.getNetworkCapabilities(network) ?: return false
        return caps.hasCapability(android.net.NetworkCapabilities.NET_CAPABILITY_NOT_METERED)
    }
}

class AndroidPowerMonitor(
    private val context: Context,
) : PowerMonitor {
    private val batteryManager = context.getSystemService(Context.BATTERY_SERVICE) as BatteryManager
    private val powerManager = context.getSystemService(Context.POWER_SERVICE) as PowerManager

    override suspend fun isCharging(): Boolean {
        val sticky = context.registerReceiver(null, IntentFilter(Intent.ACTION_BATTERY_CHANGED)) ?: return false
        val status = sticky.getIntExtra(BatteryManager.EXTRA_STATUS, -1)
        val plugged = sticky.getIntExtra(BatteryManager.EXTRA_PLUGGED, 0)
        return status == BatteryManager.BATTERY_STATUS_CHARGING ||
            status == BatteryManager.BATTERY_STATUS_FULL ||
            plugged != 0
    }

    override suspend fun batteryPct(): Int? = batteryManager.getIntProperty(BatteryManager.BATTERY_PROPERTY_CAPACITY).takeIf { it > 0 }

    override suspend fun isLowPowerMode(): Boolean = powerManager.isPowerSaveMode
}

class AndroidDeviceEnv(
    private val context: Context,
) : DeviceEnv {
    override val platform: String = "android"
    override val osVersion: String = Build.VERSION.RELEASE ?: ""
    override val model: String = Build.MODEL ?: ""
    override val appVersion: String =
        try {
            context.packageManager
                .getPackageInfo(context.packageName, 0)
                .versionName
                .orEmpty()
        } catch (_: Exception) {
            ""
        }
}

class AndroidAppLifecycle : AppLifecycle {
    private val _state = MutableStateFlow(AppState.FOREGROUND)
    override val state: StateFlow<AppState> = _state

    private val observer =
        object : DefaultLifecycleObserver {
            override fun onStart(owner: LifecycleOwner) {
                _state.value = AppState.FOREGROUND
            }

            override fun onStop(owner: LifecycleOwner) {
                _state.value = AppState.BACKGROUND
            }
        }

    fun attach() {
        ProcessLifecycleOwner.get().lifecycle.addObserver(observer)
    }
}

/** Android 无 Always/WhenInUse 区分：已授 FINE_LOCATION 即 GRANTED_WHEN_IN_USE。 */
class AndroidPermissionMonitor(
    private val context: Context,
) : PermissionMonitor {
    private val _authorization = MutableStateFlow(compute())
    override val authorization: StateFlow<AuthorizationState> = _authorization

    /** 启动/resume 时调用：Android 撤回授权无系统广播，按需重查。 */
    fun refresh() {
        _authorization.value = compute()
    }

    private fun compute(): AuthorizationState {
        val granted =
            ContextCompat.checkSelfPermission(context, Manifest.permission.ACCESS_FINE_LOCATION) ==
                PackageManager.PERMISSION_GRANTED
        return if (granted) AuthorizationState.GRANTED_WHEN_IN_USE else AuthorizationState.DENIED
    }
}

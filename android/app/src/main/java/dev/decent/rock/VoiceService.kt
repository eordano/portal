package dev.decent.rock

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.media.AudioAttributes
import android.media.AudioDeviceCallback
import android.media.AudioDeviceInfo
import android.media.AudioFocusRequest
import android.media.AudioManager
import android.os.IBinder
import android.os.PowerManager
import android.util.Log

// What a browser tab cannot do: keep the page's voice session alive with the
// screen off and the phone in a pocket. A foreground microphone service
// holds the mic grant, a partial wake lock keeps the socket and audio
// running, and the communication route is pinned to a Bluetooth headset
// when one is there -- the same routing the native app used.
class VoiceService : Service() {
    private lateinit var audio: AudioManager
    private var wakeLock: PowerManager.WakeLock? = null
    private var focus: AudioFocusRequest? = null
    private var routed = false
    private var savedMode = AudioManager.MODE_NORMAL
    private val devices = object : AudioDeviceCallback() {
        override fun onAudioDevicesAdded(added: Array<AudioDeviceInfo>) { route() }
        override fun onAudioDevicesRemoved(removed: Array<AudioDeviceInfo>) {
            if (removed.any { it.type == AudioDeviceInfo.TYPE_BLE_HEADSET || it.type == AudioDeviceInfo.TYPE_BLUETOOTH_SCO }) {
                clearRoute(); route()
            }
        }
    }

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        audio = getSystemService(Context.AUDIO_SERVICE) as AudioManager
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        if (nm.getNotificationChannel(CHANNEL) == null) {
            nm.createNotificationChannel(NotificationChannel(CHANNEL, "Voice", NotificationManager.IMPORTANCE_LOW).apply {
                description = "Shown while Rock keeps the microphone open in the background"
            })
        }
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == ACTION_STOP) { stopSelf(); return START_NOT_STICKY }
        startForeground(NOTIFICATION_ID, notification(), ServiceInfo.FOREGROUND_SERVICE_TYPE_MICROPHONE)
        if (wakeLock == null) {
            wakeLock = (getSystemService(Context.POWER_SERVICE) as PowerManager)
                .newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "rock:voice").also { it.acquire() }
        }
        if (focus == null) {
            focus = AudioFocusRequest.Builder(AudioManager.AUDIOFOCUS_GAIN)
                .setAudioAttributes(AudioAttributes.Builder()
                    .setUsage(AudioAttributes.USAGE_VOICE_COMMUNICATION)
                    .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH).build())
                .build().also { audio.requestAudioFocus(it) }
            audio.registerAudioDeviceCallback(devices, null)
        }
        route()
        return START_STICKY
    }

    private fun notification(): Notification {
        val open = PendingIntent.getActivity(this, 0, Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_IMMUTABLE)
        val stop = PendingIntent.getService(this, 1,
            Intent(this, VoiceService::class.java).setAction(ACTION_STOP), PendingIntent.FLAG_IMMUTABLE)
        return Notification.Builder(this, CHANNEL)
            .setSmallIcon(R.drawable.ic_stat_voice)
            .setContentTitle("Rock is listening")
            .setContentText("Voice stays on in the background")
            .setContentIntent(open)
            .setOngoing(true)
            .addAction(Notification.Action.Builder(null, "Stop", stop).build())
            .build()
    }

    private fun route() {
        if (routed) return
        val candidates = try { audio.availableCommunicationDevices } catch (e: SecurityException) { return }
        val pick = candidates.firstOrNull { it.type == AudioDeviceInfo.TYPE_BLE_HEADSET }
            ?: candidates.firstOrNull { it.type == AudioDeviceInfo.TYPE_BLUETOOTH_SCO }
            ?: return
        savedMode = audio.mode
        try {
            audio.mode = AudioManager.MODE_IN_COMMUNICATION
            routed = audio.setCommunicationDevice(pick)
            if (!routed) audio.mode = savedMode
            Log.i(TAG, "route -> ${pick.productName} ok=$routed")
        } catch (e: Exception) {
            Log.w(TAG, "route failed", e)
            try { audio.mode = savedMode } catch (_: Exception) {}
        }
    }

    private fun clearRoute() {
        if (!routed) return
        try { audio.clearCommunicationDevice() } catch (_: Exception) {}
        try { audio.mode = savedMode } catch (_: Exception) {}
        routed = false
    }

    override fun onDestroy() {
        clearRoute()
        try { audio.unregisterAudioDeviceCallback(devices) } catch (_: Exception) {}
        focus?.let { audio.abandonAudioFocusRequest(it) }
        focus = null
        wakeLock?.takeIf { it.isHeld }?.release()
        wakeLock = null
        super.onDestroy()
    }

    companion object {
        const val TAG = "RockVoice"
        const val CHANNEL = "voice"
        const val NOTIFICATION_ID = 1
        const val ACTION_STOP = "dev.decent.rock.STOP_VOICE"

        fun start(ctx: Context) = ctx.startForegroundService(Intent(ctx, VoiceService::class.java))
        fun stop(ctx: Context) = ctx.stopService(Intent(ctx, VoiceService::class.java))
    }
}

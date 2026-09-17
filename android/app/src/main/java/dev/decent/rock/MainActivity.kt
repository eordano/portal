package dev.decent.rock

import android.Manifest
import android.app.Activity
import android.content.Intent
import android.content.pm.PackageManager
import android.graphics.Color
import android.net.Uri
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.webkit.PermissionRequest
import android.webkit.ValueCallback
import android.webkit.WebChromeClient
import android.webkit.WebResourceError
import android.webkit.WebResourceRequest
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.widget.FrameLayout
import android.widget.ProgressBar
import android.widget.Toast

// Rock is the Portal page, nothing else: one WebView on the same URL the
// browser would open, with the microphone and camera grants the page asks
// for and a file picker for its attach button. Everything the page needs
// -- room, voice lane, settings -- lives in the page and its storage.
class MainActivity : Activity() {
    private lateinit var web: WebView
    private lateinit var loading: ProgressBar
    private var pendingPermission: PermissionRequest? = null
    private var fileCallback: ValueCallback<Array<Uri>>? = null
    private val handler = Handler(Looper.getMainLooper())
    private var voiceOn = false
    // The page owns the voice state; this asks it every few seconds whether
    // the mic or the speaker is live and keeps the foreground service (and
    // the WebView itself) running for exactly that long.
    private val watchVoice = object : Runnable {
        override fun run() {
            web.evaluateJavascript(VOICE_PROBE) { value ->
                val live = value == "true"
                if (live != voiceOn) {
                    voiceOn = live
                    if (live) VoiceService.start(this@MainActivity) else VoiceService.stop(this@MainActivity)
                }
            }
            handler.postDelayed(this, 3000)
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        window.statusBarColor = BACKGROUND
        window.navigationBarColor = BACKGROUND
        web = WebView(this)
        web.setBackgroundColor(BACKGROUND)
        web.settings.apply {
            javaScriptEnabled = true
            domStorageEnabled = true
            mediaPlaybackRequiresUserGesture = false
            allowFileAccess = false
            allowContentAccess = false
            setSupportZoom(false)
            builtInZoomControls = false
            cacheMode = WebSettings.LOAD_DEFAULT
            userAgentString = "$userAgentString Rock/${BuildConfig.VERSION_NAME}"
        }
        web.webViewClient = object : WebViewClient() {
            override fun shouldOverrideUrlLoading(view: WebView, request: WebResourceRequest): Boolean {
                val url = request.url
                if (url.host == PORTAL.host) return false
                startActivity(Intent(Intent.ACTION_VIEW, url))
                return true
            }

            override fun onReceivedError(view: WebView, request: WebResourceRequest, error: WebResourceError) {
                if (request.isForMainFrame) showOffline(error.description?.toString() ?: "unreachable")
            }

            override fun onPageFinished(view: WebView, url: String?) { loading.hidden() }
        }
        web.webChromeClient = object : WebChromeClient() {
            override fun onPermissionRequest(request: PermissionRequest) {
                if (request.origin.host != PORTAL.host) { request.deny(); return }
                val missing = needed(request).filter {
                    checkSelfPermission(it) != PackageManager.PERMISSION_GRANTED
                }
                if (missing.isEmpty()) request.grant(request.resources)
                else {
                    pendingPermission = request
                    // The background grants ride along with the mic: the
                    // notification the service shows, and the headset route.
                    requestPermissions((missing + listOf(Manifest.permission.POST_NOTIFICATIONS,
                        Manifest.permission.BLUETOOTH_CONNECT)).distinct().toTypedArray(), REQ_PERMISSION)
                }
            }

            override fun onShowFileChooser(view: WebView, callback: ValueCallback<Array<Uri>>,
                                           params: FileChooserParams): Boolean {
                fileCallback?.onReceiveValue(null)
                fileCallback = callback
                return try { startActivityForResult(params.createIntent(), REQ_FILE); true }
                catch (e: Exception) { fileCallback = null; false }
            }
        }
        val frame = PullToRefresh(this, web) { reload() }
        loading = ProgressBar(this, null, android.R.attr.progressBarStyleHorizontal).apply {
            isIndeterminate = true
            hidden()
        }
        frame.addView(loading, FrameLayout.LayoutParams(FrameLayout.LayoutParams.MATCH_PARENT,
            (4 * resources.displayMetrics.density).toInt()))
        setContentView(frame)
        if (savedInstanceState == null) web.loadUrl(PORTAL.toString()) else web.restoreState(savedInstanceState)
        handler.post(watchVoice)
    }

    private fun needed(request: PermissionRequest): List<String> = request.resources.mapNotNull {
        when (it) {
            PermissionRequest.RESOURCE_AUDIO_CAPTURE -> Manifest.permission.RECORD_AUDIO
            PermissionRequest.RESOURCE_VIDEO_CAPTURE -> Manifest.permission.CAMERA
            else -> null
        }
    }.distinct()

    override fun onRequestPermissionsResult(code: Int, permissions: Array<String>, results: IntArray) {
        super.onRequestPermissionsResult(code, permissions, results)
        if (code != REQ_PERMISSION) return
        val request = pendingPermission ?: return
        pendingPermission = null
        val granted = request.resources.filter { resource ->
            val perm = needed(request).firstOrNull { p ->
                (resource == PermissionRequest.RESOURCE_AUDIO_CAPTURE && p == Manifest.permission.RECORD_AUDIO)
                    || (resource == PermissionRequest.RESOURCE_VIDEO_CAPTURE && p == Manifest.permission.CAMERA)
            } ?: return@filter false
            checkSelfPermission(perm) == PackageManager.PERMISSION_GRANTED
        }
        if (granted.isEmpty()) request.deny() else request.grant(granted.toTypedArray())
    }

    override fun onActivityResult(code: Int, result: Int, data: Intent?) {
        super.onActivityResult(code, result, data)
        if (code != REQ_FILE) return
        fileCallback?.onReceiveValue(WebChromeClient.FileChooserParams.parseResult(result, data))
        fileCallback = null
    }

    // A fresh copy of the page from the server; the page keeps its own
    // room and settings in storage, so nothing is lost.
    private fun reload() {
        loading.visibility = android.view.View.VISIBLE
        Toast.makeText(this, "Reloading Portal", Toast.LENGTH_SHORT).show()
        web.loadUrl(PORTAL.toString())
    }

    private fun ProgressBar.hidden() { visibility = android.view.View.GONE }

    private fun showOffline(why: String) {
        val page = """<!doctype html><meta name=viewport content="width=device-width,initial-scale=1">
            <body style="margin:0;height:100vh;display:grid;place-items:center;background:#0b0f14;color:#c9d1d9;
            font:16px system-ui;text-align:center"><div><p>Portal is unreachable.<br><small>$why</small></p>
            <p><a href="${PORTAL}" style="color:#6ea8fe">Try again</a></p></div></body>"""
        web.loadDataWithBaseURL(PORTAL.toString(), page, "text/html", "utf-8", null)
    }

    @Deprecated("Deprecated in Java")
    override fun onBackPressed() {
        if (web.canGoBack()) web.goBack() else super.onBackPressed()
    }

    override fun onResume() { super.onResume(); web.onResume() }
    // A live voice session keeps the page running in the background; only
    // an idle page is paused, which is what saves the battery otherwise.
    override fun onPause() { if (!voiceOn) web.onPause(); super.onPause() }
    override fun onSaveInstanceState(out: Bundle) { super.onSaveInstanceState(out); web.saveState(out) }
    override fun onDestroy() {
        handler.removeCallbacks(watchVoice)
        VoiceService.stop(this)
        web.destroy()
        super.onDestroy()
    }

    companion object {
        val PORTAL: Uri = Uri.parse(BuildConfig.PORTAL_URL)
        const val BACKGROUND = 0xFF0B0F14.toInt()
        const val REQ_PERMISSION = 1
        const val REQ_FILE = 2
        // Portal's script is a module, so its state is read off the DOM: the
        // mic button's tone is on/live/warn while the mic is open, and the
        // speaker's is live while a reply is being read aloud.
        const val VOICE_PROBE = "(function(){var m=document.getElementById('mic'),s=document.getElementById('speaker');" +
            "var mt=m&&m.getAttribute('data-tone'),st=s&&s.getAttribute('data-tone');" +
            "return ['on','live','warn'].indexOf(mt)>=0||st==='live'})()"
    }
}

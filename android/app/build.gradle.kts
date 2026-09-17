plugins {
    id("com.android.application")
}

kotlin {
    compilerOptions {
        jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17)
    }
}

android {
    namespace = "dev.decent.rock"
    compileSdk = 36

    defaultConfig {
        applicationId = "dev.decent.rock"
        minSdk = 34
        targetSdk = 36
        versionCode = 3
        versionName = "0.2.1"
        // The one thing the app knows: where Portal is.
        buildConfigField("String", "PORTAL_URL", "\"https://portal.decent.dev\"")
    }

    signingConfigs {
        // Pinned debug key so every build installs over the previous one.
        getByName("debug") {
            storeFile = file("../debug.keystore")
            storePassword = "android"
            keyAlias = "androiddebugkey"
            keyPassword = "android"
        }
    }

    buildTypes {
        debug {
            signingConfig = signingConfigs.getByName("debug")
        }
        release {
            isMinifyEnabled = true
            isShrinkResources = true
            proguardFiles(
                getDefaultProguardFile("proguard-android-optimize.txt"),
                "proguard-rules.pro"
            )
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    buildFeatures {
        buildConfig = true
    }
}

dependencies {
}

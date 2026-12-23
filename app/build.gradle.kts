plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
    id("com.chaquo.python")
}

android {
    namespace = "com.quantlens.app"
    compileSdk = 34
    defaultConfig {
        applicationId = "com.quantlens.app"
        minSdk = 26
        targetSdk = 34
        // GitHub Actions passes -Pvc=<run number>; every build is newer than the last, so Android accepts it as an update
        val vc = (project.findProperty("vc") as String?)?.toIntOrNull() ?: 1
        versionCode = vc
        versionName = "1.0.$vc"
        ndk { abiFilters += listOf("arm64-v8a") }
    }
    // Fixed signing key (committed with the project) so every GitHub build is signed the same way
    // and a new APK installs OVER the old app, keeping its data. Without this each build gets a random key.
    signingConfigs {
        getByName("debug") {
            storeFile = file("quantlens-debug.keystore")
            storePassword = "android"
            keyAlias = "androiddebugkey"
            keyPassword = "android"
        }
    }
    buildTypes {
        release { isMinifyEnabled = false }
    }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    kotlinOptions { jvmTarget = "17" }
}

chaquopy {
    defaultConfig {
        version = "3.12"
        pip { install("requests") }      // the only third-party package the engine needs
    }
}

// Top-level build file where you can add configuration options common to all sub-projects/modules.
plugins {
    alias(libs.plugins.android.application) apply false
    alias(libs.plugins.android.library) apply false
    alias(libs.plugins.detekt) apply false
    alias(libs.plugins.coveralls) apply false
}

buildscript {
    dependencies {
        // AGP 9 bundles KGP 2.2.10 for built-in Kotlin: pin a newer Kotlin Gradle plugin here.
        classpath(libs.kotlin.gradle.plugin)
    }
}

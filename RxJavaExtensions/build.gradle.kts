plugins {
    alias(libs.plugins.android.library)
    alias(libs.plugins.detekt)
    alias(libs.plugins.coveralls)
    `maven-publish`
}

group = "it.sephiroth.android.library"
version = "3.2.0"

android {
    namespace = "it.sephiroth.android.rxjava3.extensions"
    compileSdk = libs.versions.compileSdk.get().toInt()

    defaultConfig {
        minSdk = libs.versions.minSdk.get().toInt()

        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
        consumerProguardFiles("consumer-rules.pro")
    }

    buildTypes {
        release {
            isMinifyEnabled = false
            proguardFiles(getDefaultProguardFile("proguard-android-optimize.txt"), "proguard-rules.pro")
        }

        debug {
            enableUnitTestCoverage = true
            enableAndroidTestCoverage = true
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    testCoverage {
        jacocoVersion = libs.versions.jacoco.get()
    }

    testOptions {
        animationsDisabled = true

        unitTests {
            isReturnDefaultValues = true
            isIncludeAndroidResources = true
        }
    }

    lint {
        abortOnError = false
    }

    publishing {
        singleVariant("release") {
            withSourcesJar()
        }
    }
}

dependencies {
    api(libs.rxjava)
    api(libs.rxandroid)
    api(libs.rxkotlin)

    implementation(libs.timber)
    implementation(libs.androidx.annotation)

    detektPlugins(libs.detekt.formatting)

    testImplementation(libs.junit)
    androidTestImplementation(libs.androidx.test.runner)
    androidTestImplementation(libs.androidx.test.ext.junit)
    androidTestImplementation(libs.androidx.test.espresso.core)
}

detekt {
    parallel = false
    config.setFrom(rootProject.file("config/rules/detekt/rules-detekt.yml"))
    autoCorrect = true
}

tasks.withType<io.gitlab.arturbosch.detekt.Detekt>().configureEach {
    exclude("**/*Test.kt")
    reports {
        html.required = true
        html.outputLocation = layout.buildDirectory.file("reports/detekt.html")
        txt.required = true
        txt.outputLocation = layout.buildDirectory.file("reports/detekt.txt")
        sarif.required = false
        md.required = false
        xml.required = false
    }
}

coveralls {
    // Produced by AGP's `createDebugAndroidTestCoverageReport` (run via `connectedCheck`/`createDebugCoverageReport`).
    jacocoReportPath = layout.buildDirectory
        .file("reports/coverage/androidTest/debug/connected/report.xml")
        .get().asFile.path
}

publishing {
    publications {
        register<MavenPublication>("release") {
            groupId = project.group.toString()
            version = project.version.toString()

            afterEvaluate {
                from(components["release"])
            }
        }
    }
}

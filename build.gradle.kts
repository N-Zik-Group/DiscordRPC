buildscript {
    if (project == rootProject) {
        dependencies {
            constraints {
                add("classpath", libs.tooling.bcprov)
                add("classpath", libs.tooling.bcpkix)
                add("classpath", libs.tooling.bcutil)
                add("classpath", libs.tooling.guava)
                add("classpath", libs.tooling.jose4j)
                add("classpath", libs.tooling.jdom)
                add("classpath", libs.commons.lang3)
            }
        }
    }
}

plugins {
    id("com.android.library")
    kotlin("android")
    alias(libs.plugins.kotlin.serialization)
}

configure<com.android.build.api.dsl.LibraryExtension> {
    namespace = "app.n_zik.android.discordrpc"
    compileSdk = 37

    defaultConfig {
        minSdk = 24
    }

    buildTypes {
        release {
            consumerProguardFiles("consumer-rules.pro")
        }
    }

    compileOptions {
        isCoreLibraryDesugaringEnabled = true
        sourceCompatibility = JavaVersion.VERSION_21
        targetCompatibility = JavaVersion.VERSION_21
    }
}

tasks.withType<org.jetbrains.kotlin.gradle.tasks.KotlinCompile>().configureEach {
    compilerOptions.jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_21)
}

dependencies {
    implementation(libs.ktor.core)
    implementation(libs.ktor.okhttp)
    implementation(libs.ktor.content.negotiation)
    implementation(libs.ktor.serialization.json)
    implementation(libs.ktor.encoding)
    implementation(libs.kotlinx.serialization.json)
    implementation(libs.timber)

    // Fallback for org.json (if android.jar doesn't provide it during tests)
    compileOnly(libs.android.json)

    coreLibraryDesugaring(libs.desugaring.nio)

    testImplementation(libs.bundles.junit5)
    testImplementation(libs.kotlinx.coroutines.test)
    testRuntimeOnly(libs.junit.platform)
}

tasks.withType<Test> {
    useJUnitPlatform()
}

plugins {
    alias(libs.plugins.kotlinMultiplatform)
    alias(libs.plugins.androidLibrary)
    alias(libs.plugins.mavenPublish)
}

mavenPublishing {
    publishToMavenCentral(com.vanniktech.maven.publish.SonatypeHost.CENTRAL_PORTAL)
    // Sign only when a key is configured (CI); local publishToMavenLocal has no signatory.
    if (providers.gradleProperty("signingInMemoryKey").isPresent) {
        signAllPublications()
    }
    coordinates(artifactId = "lockers-connector")
    pom {
        name.set("lockers-connector")
        description.set("Kotlin Multiplatform client connector for the lockers sync service.")
    }
}

kotlin {
    jvmToolchain(17)

    jvm()
    androidTarget { publishLibraryVariants("release") }
    iosArm64()
    iosX64()
    iosSimulatorArm64()
    js(IR) {
        browser { testTask { useKarma { useChromeHeadless() } } }
        nodejs { testTask { filter.excludeTestsMatching("*BrowserStorageContractTest*") } }
        binaries.library()
    }

    sourceSets {
        val commonMain by getting {
            dependencies {
                // Exposed: public connector signatures use types from these modules (api models and
                // P256Signatures, RpcClient, Database/KeyValueStore, key sources, Clock, Flow).
                api(projects.api)
                api(projects.observabilityApi)
                implementation(libs.kotlin.stdlib)
                api(libs.ktbuf.library)
                api(libs.ktbuf.rpc)
                api(libs.ktstore.library)
                api(libs.ktcrypto.library)
                api(libs.kotlinx.datetime)
                api(libs.coroutines.core)
                api(libs.kmLogger)
            }
        }
        commonTest.dependencies {
            implementation(kotlin("test"))
            implementation(libs.coroutines.test)
        }
        val androidInstrumentedTest by getting {
            kotlin.srcDir("src/commonTest/kotlin")
            dependencies {
                implementation(kotlin("test-junit"))
                implementation("androidx.test:runner:1.6.2")
                implementation(libs.coroutines.test)
            }
        }
        val jvmTest by getting {
            dependencies {
                implementation("org.xerial:sqlite-jdbc:3.45.3.0")
                implementation(kotlin("test"))
                implementation(libs.coroutines.test)
                implementation(libs.assertk)
                implementation(libs.ktbuf.server)
                implementation(libs.ktbuf.test)
                implementation(libs.ktstore.library)
                implementation(libs.ktor.server.core)
                implementation(libs.ktor.server.cio)
                implementation(libs.ktor.server.websockets)
                implementation(projects.server)
                implementation(projects.server.test)
            }
        }
    }
}

android {
    namespace = "com.latenighthack.lockers.connector"
    compileSdk = 35
    defaultConfig {
        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
        // ktcrypto 0.0.8 requires API 26; publish the actual transitive platform floor.
        minSdk = 26
    }
}

// Optionally run the JVM integration tests against an external Go server (see docs/go/CONNECTOR-SUITE.md).
// LOCKERS_TEST_SERVER=kotlin (default) | go; go mode also reads LOCKERS_GO_BIN, LOCKERS_GO_STORAGE,
// LOCKERS_GO_ARGS and LOCKERS_GO_LOG_DIR. Env vars and -D system properties of the same dotted name both work.
tasks.named<Test>("jvmTest") {
    val passthrough = listOf("LOCKERS_TEST_SERVER", "LOCKERS_GO_BIN", "LOCKERS_GO_STORAGE", "LOCKERS_GO_ARGS", "LOCKERS_GO_LOG_DIR")
    passthrough.forEach { name ->
        val value = providers.systemProperty(name.lowercase().replace('_', '.')).orElse(providers.environmentVariable(name))
        inputs.property(name, value.orElse(""))
        value.orNull?.let { environment(name, it) }
    }
    environment("LOCKERS_REPO_ROOT", rootDir.absolutePath)
    // The Go binary is not a tracked input, so never treat a go-mode run as up to date.
    outputs.upToDateWhen { (System.getenv("LOCKERS_TEST_SERVER") ?: System.getProperty("lockers.test.server") ?: "kotlin") != "go" }
}

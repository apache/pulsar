/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.io.File
import org.gradle.api.provider.ValueSource
import org.gradle.api.provider.ValueSourceParameters

plugins {
    id("pulsar.java-conventions")
    id("pulsar.nar-conventions")
}

abstract class IsMuslLinuxValueSource : ValueSource<Boolean, ValueSourceParameters.None> {
    override fun obtain(): Boolean {
        if (File("/etc/alpine-release").exists()) {
            return true
        }
        return File("/lib").listFiles()?.any { it.name.startsWith("ld-musl-") } == true
    }
}

val osNameProvider = providers.systemProperty("os.name").orElse("").map { it.lowercase() }
val osArchProvider = providers.systemProperty("os.arch").orElse("").map { it.lowercase() }
val isMuslProvider = providers.of(IsMuslLinuxValueSource::class.java) {}

val hostTestClassifierProvider = osNameProvider.zip(osArchProvider) { osName, archName ->
    osName to when (archName) {
        "amd64", "x86_64" -> "x86_64"
        "aarch64", "arm64" -> "aarch_64"
        else -> archName
    }
}.zip(isMuslProvider) { (osName, arch), isMusl ->
    when {
        osName.contains("mac") || osName.contains("darwin") -> "osx-$arch"
        osName.contains("win") -> "windows-$arch"
        osName.contains("linux") -> if (isMusl) "linux-$arch-musl" else "linux-$arch"
        else -> "all"
    }
}

val opendalVersion = libs.versions.opendal.get()
// Native library classifier to bundle into the NAR.
// Defaults to "none" to keep the platform-independent NAR slim; pass
// -PopendalNativeClassifier=linux-x86_64-musl (or linux-aarch_64-musl, linux-x86_64, etc.)
// for platform-targeted NAR or Docker image builds.
val opendalNativeClassifier = providers.gradleProperty("opendalNativeClassifier").orElse("none")

dependencies {
    implementation(libs.slog)
    compileOnly(project(":managed-ledger"))
    compileOnly(libs.bookkeeper.server)
    compileOnly(libs.netty.buffer)

    implementation(libs.opendal)
    val narClassifier = opendalNativeClassifier.get()
    if (narClassifier != "none") {
        runtimeOnly("org.apache.opendal:opendal:$opendalVersion:$narClassifier")
    }

    testImplementation(project(":managed-ledger"))
    testImplementation(project(":testmocks"))
    testImplementation(libs.guava)
    testImplementation(libs.netty.buffer)
    testImplementation(libs.prometheus.metrics.core)
    testRuntimeOnly("org.apache.opendal:opendal:$opendalVersion:${hostTestClassifierProvider.get()}")
}

tasks.named("nar") {
    inputs.property("opendalNativeClassifier", opendalNativeClassifier)
}

tasks.named<Test>("test") {
    inputs.property("opendalHostTestClassifier", hostTestClassifierProvider)
}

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

plugins {
    id("pulsar.java-conventions")
    application
}

dependencies {
    implementation(project(":tests:performance:common"))
    implementation(project(":pulsar-client-original"))
    // The client of the scalable topics
    implementation(project(":pulsar-client-v5"))
    implementation(project(":pulsar-tls-factory-api"))
    implementation(libs.hdrHistogram)
    implementation(libs.picocli)
    // The Pulsar client's warnings, such as its reconnections, into a file in the workload's output directory
    runtimeOnly(libs.log4j.core)
    runtimeOnly(libs.log4j.slf4j2.impl)

    testImplementation(libs.assertj.core)
    testImplementation(libs.testng)
}

application {
    applicationName = "pulsar-performance-tools"
    mainClass.set("org.apache.pulsar.tests.performance.tools.PerformanceTool")
}

// The installed tools, which the launcher mounts into the workload containers: see SharedBuildArtifacts.kt
val installDist = tasks.named<Sync>("installDist")
shareBuildArtifact("performance-tools-install", installDist.map { it.destinationDir }, installDist)

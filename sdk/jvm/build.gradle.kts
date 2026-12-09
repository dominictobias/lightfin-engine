import org.jetbrains.kotlin.gradle.dsl.JvmTarget

plugins {
    `java-library`
    `maven-publish`
    kotlin("jvm") version "2.4.21"
}

group = "io.lightfin"
version = "0.1.0-SNAPSHOT"

repositories { mavenCentral() }

val sbeGenerator = configurations.create("sbeGenerator")
val schema = layout.projectDirectory.file("../../lightfin_engine/schema/lightfin.xml")
val generatedCodecs = layout.buildDirectory.dir("generated/sources/sbe/java")

dependencies {
    add(sbeGenerator.name, "uk.co.real-logic:sbe-tool:1.42.1")
    api("org.agrona:agrona:2.7.2")
    runtimeOnly("org.xerial:sqlite-jdbc:3.55.0.0")
    testImplementation(platform("org.junit:junit-bom:6.1.0"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

val generateSbe = tasks.register<JavaExec>("generateSbe") {
    group = "build"
    description = "Generates Java codecs from the engine's FIX SBE schema."
    mainClass.set("uk.co.real_logic.sbe.SbeTool")
    classpath = sbeGenerator
    inputs.file(schema)
    outputs.dir(generatedCodecs)
    args(schema.asFile.absolutePath)
    systemProperty("sbe.output.dir", generatedCodecs.get().asFile.absolutePath)
    systemProperty("sbe.target.language", "Java")
    systemProperty("sbe.java.generate.interfaces", "true")
    doFirst { generatedCodecs.get().asFile.deleteRecursively() }
}

java {
    sourceCompatibility = JavaVersion.VERSION_17
    targetCompatibility = JavaVersion.VERSION_17
    withSourcesJar()
}

kotlin.compilerOptions {
    jvmTarget.set(JvmTarget.JVM_17)
    freeCompilerArgs.add("-Xjdk-release=17")
}

sourceSets.main { java.srcDir(generateSbe) }
tasks.named("compileKotlin") { dependsOn(generateSbe) }
tasks.withType<JavaCompile>().configureEach { options.release.set(17) }

tasks.processTestResources {
    from(layout.projectDirectory.file("../../lightfin_engine/schema/vectors.txt"))
}

tasks.test {
    useJUnitPlatform()
    jvmArgs("--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED", "--enable-native-access=ALL-UNNAMED")
}

publishing {
    publications {
        create<MavenPublication>("sdk") { from(components["java"]) }
    }
}

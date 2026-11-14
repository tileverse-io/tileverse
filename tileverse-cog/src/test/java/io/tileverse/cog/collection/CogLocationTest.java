/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog.collection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.nio.file.Path;
import java.util.Properties;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Holds {@link CogLocation#parse} to the URL grammar: glob, then directory, then bucket root, then object, then probe.
 * An HTTP(S) URL is a glob or a directory only when the storage parameters name a storage provider with listing.
 */
class CogLocationTest {

    /** Storage parameters naming no provider. */
    private static final Properties NO_PROVIDER = new Properties();

    static Stream<String> singleObjects() {
        return Stream.of(
                "s3://bucket/prefix/scene.tif",
                "s3://bucket/prefix/scene.TIFF",
                "gs://bucket/scene.tiff",
                "/data/cogs/scene.tif",
                "file:///data/cogs/scene.tif",
                "https://host/cogs/scene.tif?X-Amz-Signature=abc",
                "https://host/api/cog?id=7",
                "https://host/scene.tif?policy=*",
                "http://host/cogs/scene",
                "file:coverages/scene.tif");
    }

    @ParameterizedTest
    @MethodSource("singleObjects")
    void aTiffExtensionOrAnHttpUrlNamesOneObject(String url) {
        assertThat(parse(url)).isEqualTo(new CogLocation.SingleObject(url));
    }

    static Stream<Arguments> collections() {
        return Stream.of(
                Arguments.of("s3://bucket/prefix/", "s3://bucket/prefix/", ""),
                Arguments.of("s3://bucket/prefix/**/*.tif", "s3://bucket/prefix/", "**/*.tif"),
                Arguments.of("s3://bucket/*.tif", "s3://bucket/", "*.tif"),
                Arguments.of("s3://bucket/2024-*/*.tif", "s3://bucket/", "2024-*/*.tif"),
                Arguments.of("s3://bucket/2024-*/", "s3://bucket/", "2024-*/"),
                Arguments.of("s3://bucket/prefix/**", "s3://bucket/prefix/", "**"),
                Arguments.of("s3://bucket/prefix/*.tif#overviews", "s3://bucket/prefix/", "*.tif"),
                Arguments.of("s3://bucket/prefix/*.tif#overviews?x=1", "s3://bucket/prefix/", "*.tif"),
                Arguments.of("s3://bucket/scene.tif/", "s3://bucket/scene.tif/", ""),
                Arguments.of("gs://bucket/data/", "gs://bucket/data/", ""),
                Arguments.of("file:///data/cogs/**/*.tif", "file:///data/cogs/", "**/*.tif"));
    }

    @ParameterizedTest
    @MethodSource("collections")
    void aGlobOrATrailingSlashNamesAContainer(String url, String container, String pattern) {
        assertThat(parse(url)).isEqualTo(new CogLocation.Collection(url, URI.create(container), pattern));
    }

    static Stream<Arguments> bucketRoots() {
        return Stream.of(
                Arguments.of("s3://bucket", "s3://bucket/"),
                Arguments.of("gs://bucket", "gs://bucket/"),
                Arguments.of("s3://bucket?versionId=1", "s3://bucket/"));
    }

    @ParameterizedTest
    @MethodSource("bucketRoots")
    void aBareBucketNamesItsRootAsADirectory(String url, String container) {
        assertThat(parse(url)).isEqualTo(new CogLocation.Collection(url, URI.create(container), ""));
    }

    static Stream<Arguments> barePathCollections() {
        return Stream.of(
                Arguments.of("/data/cogs/*.tif", "/data/cogs", "*.tif"),
                Arguments.of("/data/cogs/", "/data/cogs", ""),
                Arguments.of("/data/[archive]/*.tif", "/data/[archive]", "*.tif"),
                Arguments.of("/data/run#3/*.tif", "/data/run#3", "*.tif"));
    }

    // A brace, a bracket or a hash is a file name character in the container of a bare path.
    @ParameterizedTest
    @MethodSource("barePathCollections")
    void barePathIsALocalContainer(String url, String container, String pattern) {
        CogLocation.Collection location = (CogLocation.Collection) parse(url);

        assertThat(Path.of(location.container())).isEqualTo(localPath(container));
        assertThat(location.pattern()).isEqualTo(pattern);
    }

    @Test
    void aBackslashSplitsAGlobLikeASlash() {
        CogLocation.Collection location = (CogLocation.Collection) parse("C:\\data\\cogs\\**\\*.tif");

        assertThat(location.pattern()).isEqualTo("**/*.tif");
    }

    static Stream<String> barePathsWithHashes() {
        return Stream.of("/data/scene#1.tif", "/data/run#3/scene.tif");
    }

    @ParameterizedTest
    @MethodSource("barePathsWithHashes")
    void barePathKeepsHashes(String url) {
        assertThat(parse(url)).isEqualTo(new CogLocation.SingleObject(url));
    }

    @Test
    @DisabledOnOs(value = OS.WINDOWS, disabledReason = "a Windows file name cannot hold a question mark")
    void barePathKeepsQuestionMarks() {
        String url = "/data/scene?v=1.tif";

        assertThat(parse(url)).isEqualTo(new CogLocation.SingleObject(url));
    }

    @Test
    void probedBarePathKeepsHash() {
        CogLocation.Probed probed = (CogLocation.Probed) parse("/data/run#3");

        assertThat(probed.name()).isEqualTo("run#3");
        assertThat(Path.of(probed.parent())).isEqualTo(localPath("/data"));
        assertThat(Path.of(probed.asCollection().container())).isEqualTo(localPath("/data/run#3"));
    }

    static Stream<String> probedUrls() {
        return Stream.of(
                "s3://bucket/my-cog", "s3://bucket/prefix", "gs://bucket/a/b", "/data/cogs", "file:///data/cogs");
    }

    @ParameterizedTest
    @MethodSource("probedUrls")
    void anExtensionLessUrlWithoutATrailingSlashIsProbed(String url) {
        assertThat(parse(url)).isEqualTo(new CogLocation.Probed(url));
    }

    @Test
    void aProbedLocationKnowsItsParentItsNameAndItsDirectoryReading() {
        CogLocation.Probed probed = new CogLocation.Probed("s3://bucket/prefix/my-cog?versionId=3");

        assertThat(probed.parent()).isEqualTo(URI.create("s3://bucket/prefix/"));
        assertThat(probed.name()).isEqualTo("my-cog");
        assertThat(probed.asCollection())
                .isEqualTo(new CogLocation.Collection(
                        "s3://bucket/prefix/my-cog?versionId=3", URI.create("s3://bucket/prefix/my-cog/"), ""));
    }

    static Stream<String> httpContainers() {
        return Stream.of("https://host/cogs/", "https://host/cogs/*.tif", "http://host/**/*.tif", "https://host");
    }

    @ParameterizedTest
    @MethodSource("httpContainers")
    void anHttpGlobOrDirectoryWithoutANamedProviderIsRejectedWithTheRemedies(String url) {
        assertThatThrownBy(() -> parse(url))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(url + " cannot be listed over plain HTTP(S): select the storage provider of its bucket"
                        + " (storage.provider: s3, azure, azure-datalake or gcs), or list through s3://, az://, gs://"
                        + " or a local path");
    }

    static Stream<String> namesOfTheHttpProvider() {
        return Stream.of("http", "HTTP", " http ", "");
    }

    @ParameterizedTest
    @MethodSource("namesOfTheHttpProvider")
    void anHttpDirectoryOfAStoreNamingTheHttpProviderIsRejectedAlike(String provider) {
        Properties params = naming(provider);

        assertThatThrownBy(() -> CogLocation.parse("https://host/cogs/", params))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("https://host/cogs/ cannot be listed over plain HTTP(S): ");
    }

    static Stream<String> providersWithListing() {
        return Stream.of("s3", "azure", "azure-datalake", "gcs", "S3");
    }

    @ParameterizedTest
    @MethodSource("providersWithListing")
    void anHttpDirectoryOfAStoreNamingAnotherProviderIsACollection(String provider) {
        CogLocation location = CogLocation.parse("https://host/bucket/cogs/", naming(provider));

        assertThat(location)
                .isEqualTo(new CogLocation.Collection(
                        "https://host/bucket/cogs/", URI.create("https://host/bucket/cogs/"), ""));
    }

    static Stream<Arguments> httpCollections() {
        return Stream.of(
                Arguments.of("https://host/bucket/cogs/", "https://host/bucket/cogs/", ""),
                Arguments.of("https://host/bucket/cogs/*.tif", "https://host/bucket/cogs/", "*.tif"),
                Arguments.of("http://host:9000/bucket/**/*.tif", "http://host:9000/bucket/", "**/*.tif"),
                Arguments.of("https://host/bucket/2024-*/b.tif?versionId=3", "https://host/bucket/", "2024-*/b.tif"),
                Arguments.of("https://host", "https://host/", ""));
    }

    @ParameterizedTest
    @MethodSource("httpCollections")
    void anHttpGlobDirectoryOrRootOfAStoreNamingS3IsACollection(String url, String container, String pattern) {
        CogLocation location = CogLocation.parse(url, naming("s3"));

        assertThat(location).isEqualTo(new CogLocation.Collection(url, URI.create(container), pattern));
    }

    static Stream<String> httpObjects() {
        return Stream.of(
                "https://host/bucket/cogs/scene.tif",
                "https://host/bucket/cogs/scene",
                "https://host/api/cog?id=7",
                "https://host/scene.tif?policy=*");
    }

    @ParameterizedTest
    @MethodSource("httpObjects")
    void anHttpUrlWithoutAGlobOrATrailingSlashIsOneObjectForAStoreNamingS3Too(String url) {
        CogLocation location = CogLocation.parse(url, naming("s3"));

        assertThat(location).isEqualTo(new CogLocation.SingleObject(url));
    }

    @Test
    void aListableSchemeReadsTheSameWithTheHttpProviderNamed() {
        CogLocation location = CogLocation.parse("s3://bucket/prefix/", naming("http"));

        assertThat(location)
                .isEqualTo(new CogLocation.Collection("s3://bucket/prefix/", URI.create("s3://bucket/prefix/"), ""));
    }

    static Stream<String> httpUrlsMissingTheirSlashes() {
        return Stream.of("https:/host/cog", "HTTPS:/host/cog", "https:/host/cogs/", "http:host/cogs/*.tif");
    }

    @ParameterizedTest
    @MethodSource("httpUrlsMissingTheirSlashes")
    void anHttpUrlMissingItsSlashesIsRejected(String url) {
        assertThatThrownBy(() -> parse(url))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(url + " is not a valid URL: an HTTP location starts with http:// or https://");
    }

    static Stream<Arguments> unsupportedGlobCharacters() {
        return Stream.of(
                Arguments.of("s3://bucket/{a,b}.tif", '{'),
                Arguments.of("s3://bucket/[ab].tif", '['),
                Arguments.of("s3://bucket/scene[1].tif", '['),
                Arguments.of("/data/cogs/*.{tif,tiff}", '{'));
    }

    @ParameterizedTest
    @MethodSource("unsupportedGlobCharacters")
    void bracesAndBracketsAreRejected(String url, char offending) {
        assertThatThrownBy(() -> parse(url))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(url + " uses " + offending + ", which a COG URL does not support; a glob uses * and **");
    }

    static Stream<String> barePathsWithBracesOrBrackets() {
        return Stream.of("/data/scene[1].tif", "/data/{a}/scene.tif");
    }

    @ParameterizedTest
    @MethodSource("barePathsWithBracesOrBrackets")
    void aBarePathKeepsBracesAndBracketsAsFileNameCharacters(String url) {
        assertThat(parse(url)).isEqualTo(new CogLocation.SingleObject(url));
    }

    static Stream<String> invalidUris() {
        return Stream.of("https://host/my dir/*.tif", "s3://bucket/a|b.tif");
    }

    @ParameterizedTest
    @MethodSource("invalidUris")
    void aUrlRejectedByJavaNetUriIsNeverReadAsALocalPath(String url) {
        assertThatThrownBy(() -> parse(url))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith(url + " is not a valid URI: ");
    }

    @Test
    void aGlobInPlaceOfTheBucketIsRejected() {
        assertThatThrownBy(() -> parse("s3://*.tif"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("s3://*.tif is not a valid URI: Expected authority");
    }

    @Test
    void aLocationThatIsNoUriAndNoPathIsRejected() {
        assertThatThrownBy(() -> parse("not a location")).isInstanceOf(IllegalArgumentException.class);
    }

    // a bare name is no path for the storage either: the working directory is ./
    @ParameterizedTest
    @ValueSource(strings = {"*.tif", "**/*.tif"})
    void aGlobWithoutADirectoryIsRejected(String url) {
        assertThatThrownBy(() -> parse(url))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("write ./" + url);
    }

    static Stream<Arguments> tiffExtensions() {
        return Stream.of(
                Arguments.of("s3://bucket/scene.tif", true),
                Arguments.of("s3://bucket/scene.TIFF", true),
                Arguments.of("https://host/scene.tif?X-Amz-Signature=abc", true),
                Arguments.of("https://host/scene.tif#page", true),
                Arguments.of("https://host/scene.tif#page?x=1", true),
                Arguments.of("s3://bucket/scene.tif.aux.xml", false),
                Arguments.of("s3://bucket/scene", false),
                Arguments.of("s3://bucket/scene.tif/", false));
    }

    @ParameterizedTest
    @MethodSource("tiffExtensions")
    void hasTiffExtensionIgnoresCaseQueryAndFragment(String location, boolean expected) {
        assertThat(CogLocation.hasTiffExtension(location)).isEqualTo(expected);
    }

    private static CogLocation parse(String url) {
        return CogLocation.parse(url, NO_PROVIDER);
    }

    private static Properties naming(String provider) {
        Properties params = new Properties();
        params.setProperty("storage.provider", provider);
        return params;
    }

    /** The absolute form of a path written without a drive, as Windows resolves it against the current drive. */
    private static Path localPath(String path) {
        return Path.of(path).toAbsolutePath();
    }
}

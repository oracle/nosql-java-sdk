/*-
 * Copyright (c) 2011, 2026 Oracle and/or its affiliates. All rights reserved.
 *
 * Licensed under the Universal Permissive License v 1.0 as shown at
 *  https://oss.oracle.com/licenses/upl/
 */

package oracle.nosql.driver.iam;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;
import static oracle.nosql.driver.iam.OCIConfigFileReader.*;

import java.io.File;
import java.io.PrintWriter;
import java.util.Scanner;

import oracle.nosql.driver.DriverTestBase;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class UserProfileProviderTest extends DriverTestBase {

    @BeforeEach
    public void setUp() {
        clearTestDirectory();
    }

    @AfterEach
    public void tearDown() {
        clearTestDirectory();
    }

    @Test
    public void testSimpleProfileProvider() {
        SimpleProfileProvider provider = SimpleProfileProvider.builder()
            .tenantId("ocid1.tenancy.oc1..tenancy")
            .userId("ocid1.user.oc1..user")
            .fingerprint("fingerprint")
            .privateKeySupplier(new PrivateKeyStringSupplier("pseudo"))
            .build();

        assertEquals(provider.getFingerprint(), "fingerprint");
        assertEquals(provider.getKeyId(),
                     Utils.createKeyId("ocid1.tenancy.oc1..tenancy",
                                       "ocid1.user.oc1..user",
                                       "fingerprint"));
        try (Scanner scanner = new Scanner(provider.getPrivateKey())) {
            String key = scanner.next();
            assertEquals(key, "pseudo");
        }

        /* malformatted tenant id*/
        provider = SimpleProfileProvider.builder()
            .tenantId("malformatted")
            .userId("userid")
            .build();
        try {
            provider.getKeyId();
            fail("expected");
        } catch (IllegalArgumentException iae) {
            assertThat(iae.getMessage(), "does not match");
        }

        /* no tenant id */
        provider = SimpleProfileProvider.builder()
            .userId("malformatted")
            .build();
        try {
            provider.getKeyId();
            fail("expected");
        } catch (IllegalArgumentException iae) {
            assertThat(iae.getMessage(), "is missing tenantId");
        }

        /* malformatted user id */
        provider = SimpleProfileProvider.builder()
            .tenantId("ocid1.tenancy.oc1..tenancy")
            .userId("malformatted")
            .build();
        try {
            provider.getKeyId();
            fail("expected");
        } catch (IllegalArgumentException iae) {
            assertThat(iae.getMessage(), "does not match");
        }

        /* no user id */
        provider = SimpleProfileProvider.builder()
            .tenantId("ocid1.tenancy.oc1..tenancy")
            .build();
        try {
            provider.getKeyId();
            fail("expected");
        } catch (IllegalArgumentException iae) {
            assertThat(iae.getMessage(), "is missing userId");
        }
    }

    @Test
    public void testFileProfileProvider()
        throws Exception {

        File key = new File(getTestDir(), "key");
        try (PrintWriter writer = new PrintWriter(key)) {
            writer.println("pseudo");
        }

        File config = new File(getTestDir(), "normalconfig");
        try (PrintWriter writer = new PrintWriter(config)) {
            writer.println("[DEFAULT]");
            writer.println(TENANCY_PROP + "=ocid1.tenancy.oc1..tenancy");
            writer.println(USER_PROP + "=ocid1.user.oc1..user");
            writer.println(FINGERPRINT_PROP + "=fingerprint");
            writer.println(KEY_FILE_PROP + "=" + key.getAbsolutePath());
        }

        OCIConfigFileProvider provider =
            new OCIConfigFileProvider(config.getPath(), DEFAULT_PROFILE_NAME);
        assertEquals(provider.getFingerprint(), "fingerprint");
        assertEquals(provider.getKeyId(),
                     Utils.createKeyId("ocid1.tenancy.oc1..tenancy",
                                       "ocid1.user.oc1..user",
                                       "fingerprint"));
        try (Scanner scanner = new Scanner(provider.getPrivateKey())) {
            String value = scanner.next();
            assertEquals(value, "pseudo");
        }

        /* non-existent key in config */
        config = new File(getTestDir(), "nokeyconfig");
        try (PrintWriter writer = new PrintWriter(config)) {
            writer.println("[DEFAULT]");
            writer.println(TENANCY_PROP + "=ocid1.tenancy.oc1..tenancy");
            writer.println(USER_PROP + "=ocid1.user.oc1..user");
            writer.println(FINGERPRINT_PROP + "=fingerprint");
            writer.println(KEY_FILE_PROP + "=nonexistennt");
        }

        try {
            provider = new OCIConfigFileProvider(config.getPath(),
                                                 DEFAULT_PROFILE_NAME);
            provider.getPrivateKey();
            fail("expected");
        } catch (IllegalArgumentException iae) {
            assertThat(iae.getMessage(), "not find private key");
        }

        /* non tenant id in config */
        config = new File(getTestDir(), "notenantconfig");
        try (PrintWriter writer = new PrintWriter(config)) {
            writer.println("[DEFAULT]");
            writer.println(USER_PROP + "=ocid1.user.oc1..user");
            writer.println(FINGERPRINT_PROP + "=fingerprint");
            writer.println(KEY_FILE_PROP + "=" + key.getAbsolutePath());
        }

        try {
            provider = new OCIConfigFileProvider(config.getPath(),
                                                 DEFAULT_PROFILE_NAME);
            fail("expected");
        } catch (IllegalArgumentException iae) {
            assertThat(iae.getMessage(), TENANCY_PROP + " is missing");
        }

        /* non user id in config */
        config = new File(getTestDir(), "nouserconfig");
        try (PrintWriter writer = new PrintWriter(config)) {
            writer.println("[DEFAULT]");
            writer.println(TENANCY_PROP + "=ocid1.tenancy.oc1..tenancy");
            writer.println(FINGERPRINT_PROP + "=fingerprint");
            writer.println(KEY_FILE_PROP + "=" + key.getAbsolutePath());
        }

        try {
            provider = new OCIConfigFileProvider(config.getPath(),
                                                 DEFAULT_PROFILE_NAME);
            fail("expected");
        } catch (IllegalArgumentException iae) {
            assertThat(iae.getMessage(), USER_PROP + " is missing");
        }

        /* non fingerprint in config */
        config = new File(getTestDir(), "nofgconfig");
        try (PrintWriter writer = new PrintWriter(config)) {
            writer.println("[DEFAULT]");
            writer.println(TENANCY_PROP + "=ocid1.tenancy.oc1..tenancy");
            writer.println(USER_PROP + "=ocid1.user.oc1..user");
            writer.println(KEY_FILE_PROP + "=" + key.getAbsolutePath());
        }

        try {
            provider = new OCIConfigFileProvider(config.getPath(),
                                                 DEFAULT_PROFILE_NAME);
            fail("expected");
        } catch (IllegalArgumentException iae) {
            assertThat(iae.getMessage(), FINGERPRINT_PROP + " is missing");
        }
    }
}
